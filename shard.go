package bigcache

import (
	"errors"
	"sync"

	"github.com/allegro/bigcache/v3/queue"
)

type onRemoveCallback func(wrappedEntry []byte, reason RemoveReason)

// Metadata contains information of a specific entry
type Metadata struct {
	RequestCount uint32
}

type cacheShard struct {
	hashmap     map[uint64]uint64
	entries     queue.BytesQueue
	lock        sync.RWMutex
	entryBuffer []byte
	onRemove    onRemoveCallback

	isVerbose    bool
	statsEnabled bool
	logger       Logger
	clock        clock
	lifeWindow   uint64

	hashmapStats map[uint64]uint32
	stats        shardStats
	cleanEnabled bool
}

func (s *cacheShard) getWithInfo(key string, hashedKey uint64) (entry []byte, resp Response, err error) {
	if len(key) > maxKeyLength {
		return nil, resp, ErrEntryNotFound
	}
	currentTime := uint64(s.clock.Epoch())
	s.lock.RLock()
	wrappedEntry, _, err := s.getWrappedEntry(hashedKey)
	if err != nil {
		s.lock.RUnlock()
		return nil, resp, err
	}
	parsed, perr := parseEntry(wrappedEntry)
	if perr != nil {
		s.lock.RUnlock()
		s.quarantine(hashedKey)
		s.logCorruptEntry(hashedKey, perr)
		s.miss()
		return nil, resp, ErrEntryNotFound
	}
	if key != parsed.key {
		s.lock.RUnlock()
		s.collision()
		if s.isVerbose {
			s.logger.Printf("Collision detected. Both %q and %q have the same hash %x", key, parsed.key, hashedKey)
		}
		return nil, resp, ErrEntryNotFound
	}

	if s.isExpired(parsed.timestamp, currentTime) {
		resp.EntryStatus = Expired
	}
	s.lock.RUnlock()
	s.hit(hashedKey)
	return parsed.value, resp, nil
}

func (s *cacheShard) get(key string, hashedKey uint64) ([]byte, error) {
	if len(key) > maxKeyLength {
		return nil, ErrEntryNotFound
	}
	s.lock.RLock()
	wrappedEntry, _, err := s.getWrappedEntry(hashedKey)
	if err != nil {
		s.lock.RUnlock()
		return nil, err
	}
	parsed, perr := parseEntry(wrappedEntry)
	if perr != nil {
		s.lock.RUnlock()
		s.quarantine(hashedKey)
		s.logCorruptEntry(hashedKey, perr)
		s.miss()
		return nil, ErrEntryNotFound
	}
	if key != parsed.key {
		s.lock.RUnlock()
		s.collision()
		if s.isVerbose {
			s.logger.Printf("Collision detected. Both %q and %q have the same hash %x", key, parsed.key, hashedKey)
		}
		return nil, ErrEntryNotFound
	}
	s.lock.RUnlock()
	s.hit(hashedKey)

	return parsed.value, nil
}

// getWrappedEntry returns the raw stored entry and its queue index for the key.
func (s *cacheShard) getWrappedEntry(hashedKey uint64) ([]byte, int, error) {
	itemIndex := s.hashmap[hashedKey]

	if itemIndex == 0 {
		s.miss()
		return nil, 0, ErrEntryNotFound
	}

	wrappedEntry, err := s.entries.Get(int(itemIndex))
	if err != nil {
		s.miss()
		return nil, 0, err
	}

	return wrappedEntry, int(itemIndex), err
}

func (s *cacheShard) getValidWrapEntry(key string, hashedKey uint64) ([]byte, error) {
	wrappedEntry, _, err := s.getWrappedEntry(hashedKey)
	if err != nil {
		return nil, err
	}

	if !compareKeyFromEntry(wrappedEntry, key) {
		s.collision()
		if s.isVerbose {
			if parsed, perr := parseEntry(wrappedEntry); perr == nil {
				s.logger.Printf("Collision detected. Both %q and %q have the same hash %x", key, parsed.key, hashedKey)
			}
		}

		return nil, ErrEntryNotFound
	}
	s.hitWithoutLock(hashedKey)

	return wrappedEntry, nil
}

// quarantine removes an entry that can no longer be decoded from the accessible
// hashmap view. The raw bytes stay in the FIFO queue until they age out
// naturally; no OnRemove callback is fired because there is no valid key or
// value to hand to it. The re-check under the write lock makes the operation
// safe against a concurrent Set that may have replaced the entry.
func (s *cacheShard) quarantine(hashedKey uint64) {
	s.lock.Lock()
	defer s.lock.Unlock()
	s.quarantineWithoutLock(hashedKey)
}

func (s *cacheShard) quarantineWithoutLock(hashedKey uint64) {
	itemIndex := s.hashmap[hashedKey]
	if itemIndex == 0 {
		return
	}
	wrappedEntry, err := s.entries.Get(int(itemIndex))
	if err != nil {
		return
	}
	if _, perr := parseEntry(wrappedEntry); perr == nil {
		// A concurrent writer already replaced the corrupt entry; leave it alone.
		return
	}
	delete(s.hashmap, hashedKey)
	if s.statsEnabled {
		delete(s.hashmapStats, hashedKey)
	}
}

func (s *cacheShard) logCorruptEntry(hashedKey uint64, cause error) {
	if s.isVerbose {
		s.logger.Printf("Quarantined corrupt entry for hash %x: %s", hashedKey, cause)
	}
}

func (s *cacheShard) set(key string, hashedKey uint64, entry []byte) error {
	if len(key) > maxKeyLength {
		return ErrKeyTooLong
	}
	currentTimestamp := uint64(s.clock.Epoch())

	s.lock.Lock()

	if previousIndex := s.hashmap[hashedKey]; previousIndex != 0 {
		if previousEntry, err := s.entries.Get(int(previousIndex)); err == nil {
			resetHashFromEntry(previousEntry)
			//remove hashkey
			delete(s.hashmap, hashedKey)
		}
	}

	if !s.cleanEnabled {
		if oldestEntry, err := s.entries.Peek(); err == nil {
			s.onEvict(oldestEntry, currentTimestamp, s.removeOldestEntry)
		}
	}

	w := wrapEntry(currentTimestamp, hashedKey, key, entry, &s.entryBuffer)

	for {
		if index, err := s.entries.Push(w); err == nil {
			s.hashmap[hashedKey] = uint64(index)
			s.lock.Unlock()
			return nil
		}
		if s.removeOldestEntry(NoSpace) != nil {
			s.lock.Unlock()
			return errors.New("entry is bigger than max shard size")
		}
	}
}

func (s *cacheShard) addNewWithoutLock(key string, hashedKey uint64, entry []byte) error {
	currentTimestamp := uint64(s.clock.Epoch())

	if !s.cleanEnabled {
		if oldestEntry, err := s.entries.Peek(); err == nil {
			s.onEvict(oldestEntry, currentTimestamp, s.removeOldestEntry)
		}
	}

	w := wrapEntry(currentTimestamp, hashedKey, key, entry, &s.entryBuffer)

	for {
		if index, err := s.entries.Push(w); err == nil {
			s.hashmap[hashedKey] = uint64(index)
			return nil
		}
		if s.removeOldestEntry(NoSpace) != nil {
			return errors.New("entry is bigger than max shard size")
		}
	}
}

func (s *cacheShard) setWrappedEntryWithoutLock(currentTimestamp uint64, w []byte, hashedKey uint64) error {
	if previousIndex := s.hashmap[hashedKey]; previousIndex != 0 {
		if previousEntry, err := s.entries.Get(int(previousIndex)); err == nil {
			resetHashFromEntry(previousEntry)
		}
	}

	if !s.cleanEnabled {
		if oldestEntry, err := s.entries.Peek(); err == nil {
			s.onEvict(oldestEntry, currentTimestamp, s.removeOldestEntry)
		}
	}

	for {
		if index, err := s.entries.Push(w); err == nil {
			s.hashmap[hashedKey] = uint64(index)
			return nil
		}
		if s.removeOldestEntry(NoSpace) != nil {
			return errors.New("entry is bigger than max shard size")
		}
	}
}

func (s *cacheShard) append(key string, hashedKey uint64, entry []byte) error {
	if len(key) > maxKeyLength {
		return ErrKeyTooLong
	}
	s.lock.Lock()
	wrappedEntry, err := s.getValidWrapEntry(key, hashedKey)

	if err == ErrEntryNotFound {
		err = s.addNewWithoutLock(key, hashedKey, entry)
		s.lock.Unlock()
		return err
	}
	if err != nil {
		s.lock.Unlock()
		return err
	}

	// The entry matched the key, so it decoded successfully (compareKeyFromEntry
	// parses it); re-decode to read the value for concatenation. It may use the
	// legacy format, and re-encoding writes the merged result in the current
	// format. Parsed values are independent copies, so concatenation never
	// aliases queue memory.
	parsed, perr := parseEntry(wrappedEntry)
	if perr != nil {
		// Defensive: getValidWrapEntry already validated the payload, so this
		// branch should be unreachable; quarantine instead of panicking.
		s.quarantineWithoutLock(hashedKey)
		s.logCorruptEntry(hashedKey, perr)
		err = s.addNewWithoutLock(key, hashedKey, entry)
		s.lock.Unlock()
		return err
	}

	merged := make([]byte, 0, len(parsed.value)+len(entry))
	merged = append(merged, parsed.value...)
	merged = append(merged, entry...)

	currentTimestamp := uint64(s.clock.Epoch())
	w := wrapEntry(currentTimestamp, hashedKey, key, merged, &s.entryBuffer)

	err = s.setWrappedEntryWithoutLock(currentTimestamp, w, hashedKey)
	s.lock.Unlock()

	return err
}

func (s *cacheShard) del(hashedKey uint64) error {
	// Optimistic pre-check using only readlock
	s.lock.RLock()
	{
		itemIndex := s.hashmap[hashedKey]

		if itemIndex == 0 {
			s.lock.RUnlock()
			s.delmiss()
			return ErrEntryNotFound
		}

		if err := s.entries.CheckGet(int(itemIndex)); err != nil {
			s.lock.RUnlock()
			s.delmiss()
			return err
		}
	}
	s.lock.RUnlock()

	s.lock.Lock()
	{
		// After obtaining the writelock, we need to read the same again,
		// since the data delivered earlier may be stale now
		itemIndex := s.hashmap[hashedKey]

		if itemIndex == 0 {
			s.lock.Unlock()
			s.delmiss()
			return ErrEntryNotFound
		}

		wrappedEntry, err := s.entries.Get(int(itemIndex))
		if err != nil {
			s.lock.Unlock()
			s.delmiss()
			return err
		}

		delete(s.hashmap, hashedKey)
		s.onRemove(wrappedEntry, Deleted)
		if s.statsEnabled {
			delete(s.hashmapStats, hashedKey)
		}
		resetHashFromEntry(wrappedEntry)
	}
	s.lock.Unlock()

	s.delhit()
	return nil
}

func (s *cacheShard) onEvict(oldestEntry []byte, currentTimestamp uint64, evict func(reason RemoveReason) error) bool {
	entryTimestamp, ok := readTimestampFromEntry(oldestEntry)
	if !ok {
		// Corrupt payload: leave it in place; quarantine handles indexed
		// entries on read and the queue eventually reclaims the bytes.
		return false
	}
	if s.isExpired(entryTimestamp, currentTimestamp) {
		evict(Expired)
		return true
	}
	return false
}

func (s *cacheShard) isExpired(entryTimestamp uint64, currentTimestamp uint64) bool {
	if currentTimestamp <= entryTimestamp { // if currentTimestamp < oldestTimestamp, the result will out of uint64 limits;
		return false
	}
	return currentTimestamp-entryTimestamp >= s.lifeWindow
}

func (s *cacheShard) cleanUp(currentTimestamp uint64) {
	s.lock.Lock()
	for {
		if oldestEntry, err := s.entries.Peek(); err != nil {
			break
		} else if evicted := s.onEvict(oldestEntry, currentTimestamp, s.removeOldestEntry); !evicted {
			break
		}
	}
	s.lock.Unlock()
}

func (s *cacheShard) getEntry(hashedKey uint64) ([]byte, error) {
	s.lock.RLock()

	entry, _, err := s.getWrappedEntry(hashedKey)
	// copy entry
	var newEntry []byte
	if err == nil {
		newEntry = make([]byte, len(entry))
		copy(newEntry, entry)
	}

	s.lock.RUnlock()

	return newEntry, err
}

func (s *cacheShard) copyHashedKeys() (keys []uint64, next int) {
	s.lock.RLock()
	keys = make([]uint64, len(s.hashmap))

	for key := range s.hashmap {
		keys[next] = key
		next++
	}

	s.lock.RUnlock()
	return keys, next
}

func (s *cacheShard) removeOldestEntry(reason RemoveReason) error {
	oldest, err := s.entries.Pop()
	if err == nil {
		hash := readHashFromEntry(oldest)
		if hash == 0 {
			// entry has been explicitly deleted with resetHashFromEntry,
			// or its header is corrupt and cannot identify an index: ignore
			return nil
		}
		delete(s.hashmap, hash)
		s.onRemove(oldest, reason)
		if s.statsEnabled {
			delete(s.hashmapStats, hash)
		}
		return nil
	}
	return err
}

func (s *cacheShard) reset(config Config) {
	var hashmapStatsCapacity int
	if config.StatsEnabled {
		hashmapStatsCapacity = config.initialShardSize()
	}
	s.lock.Lock()
	s.hashmap = make(map[uint64]uint64, config.initialShardSize())
	s.hashmapStats = make(map[uint64]uint32, hashmapStatsCapacity)
	s.entryBuffer = make([]byte, config.MaxEntrySize+headersSizeInBytes)
	s.entries.Reset()
	s.lock.Unlock()
}

func (s *cacheShard) resetStats() {
	s.stats.hits.Store(0)
	s.stats.misses.Store(0)
	s.stats.delHits.Store(0)
	s.stats.delMisses.Store(0)
	s.stats.collisions.Store(0)
}

func (s *cacheShard) len() int {
	s.lock.RLock()
	res := len(s.hashmap)
	s.lock.RUnlock()
	return res
}

func (s *cacheShard) capacity() int {
	s.lock.RLock()
	res := s.entries.Capacity()
	s.lock.RUnlock()
	return res
}

func (s *cacheShard) getStats() Stats {
	var stats = Stats{
		Hits:       s.stats.hits.Load(),
		Misses:     s.stats.misses.Load(),
		DelHits:    s.stats.delHits.Load(),
		DelMisses:  s.stats.delMisses.Load(),
		Collisions: s.stats.collisions.Load(),
	}
	return stats
}

func (s *cacheShard) getKeyMetadataWithLock(key uint64) Metadata {
	s.lock.RLock()
	c := s.hashmapStats[key]
	s.lock.RUnlock()
	return Metadata{
		RequestCount: c,
	}
}

func (s *cacheShard) getKeyMetadata(key uint64) Metadata {
	return Metadata{
		RequestCount: s.hashmapStats[key],
	}
}

func (s *cacheShard) hit(key uint64) {
	s.stats.hits.Add(1)
	if s.statsEnabled {
		s.lock.Lock()
		s.hashmapStats[key]++
		s.lock.Unlock()
	}
}

func (s *cacheShard) hitWithoutLock(key uint64) {
	s.stats.hits.Add(1)
	if s.statsEnabled {
		s.hashmapStats[key]++
	}
}

func (s *cacheShard) miss() {
	s.stats.misses.Add(1)
}

func (s *cacheShard) delhit() {
	s.stats.delHits.Add(1)
}

func (s *cacheShard) delmiss() {
	s.stats.delMisses.Add(1)
}

func (s *cacheShard) collision() {
	s.stats.collisions.Add(1)
}

func initNewShard(config Config, callback onRemoveCallback, clock clock) *cacheShard {
	bytesQueueInitialCapacity := config.initialShardSize() * config.MaxEntrySize
	maximumShardSizeInBytes := config.maximumShardSizeInBytes()
	if maximumShardSizeInBytes > 0 && bytesQueueInitialCapacity > maximumShardSizeInBytes {
		bytesQueueInitialCapacity = maximumShardSizeInBytes
	}
	var hashmapStatsCapacity int
	if config.StatsEnabled {
		hashmapStatsCapacity = config.initialShardSize()
	}
	return &cacheShard{
		hashmap:      make(map[uint64]uint64, config.initialShardSize()),
		hashmapStats: make(map[uint64]uint32, hashmapStatsCapacity),
		entries:      *queue.NewBytesQueue(bytesQueueInitialCapacity, maximumShardSizeInBytes, config.Verbose),
		entryBuffer:  make([]byte, config.MaxEntrySize+headersSizeInBytes),
		onRemove:     callback,

		isVerbose:    config.Verbose,
		logger:       newLogger(config.Logger),
		clock:        clock,
		lifeWindow:   uint64(config.LifeWindow.Seconds()),
		statsEnabled: config.StatsEnabled,
		cleanEnabled: config.CleanWindow > 0,
	}
}
