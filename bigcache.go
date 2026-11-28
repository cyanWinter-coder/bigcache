package bigcache

import (
	"context"
	"errors"
	"sync"
	"time"
)

const (
	minimumEntriesInShard = 10 // Minimum number of entries in single shard

	// closeReloadWait is the fixed upper bound Close waits for an in-flight
	// Reload to finish (commit or safe rollback) before shutting down anyway.
	closeReloadWait = 5 * time.Second
)

// cacheGeneration bundles every resource owned by one committed configuration:
// the shards, the callbacks bound to that configuration and the cleanup
// goroutine. A reload atomically installs a new generation and retires the
// previous one. Once a generation is retired, its cleanup loop can no longer
// fire any callbacks: every late tick observes the closed stop channel and
// exits, so old cleanup work can never reach the new configuration instance.
type cacheGeneration struct {
	id         uint64
	shards     []*cacheShard
	lifeWindow uint64
	hash       Hasher
	config     Config
	shardMask  uint64

	stop     chan struct{}
	stopOnce sync.Once
	done     chan struct{}
}

// BigCache is fast, concurrent, evicting cache created to keep big number of entries without impact on performance.
// It keeps entries on heap but omits GC for them. To achieve that, operations take place on byte arrays,
// therefore entries (de)serialization in front of the cache will be needed in most use cases.
type BigCache struct {
	// genMu serializes lifecycle transitions (Reload, Close). It is never held
	// during ordinary reads or writes, which instead take genRWMutex.RLock.
	genMu      sync.Mutex
	genRWMutex sync.RWMutex
	active     *cacheGeneration
	clock      clock
	baseCtx    context.Context

	closeOnce sync.Once
	closed    bool
}

// Response will contain metadata about the entry for which GetWithInfo(key) was called
type Response struct {
	EntryStatus RemoveReason
}

// RemoveReason is a value used to signal to the user why a particular key was removed in the OnRemove callback.
type RemoveReason uint32

const (
	_ RemoveReason = iota
	// Expired means the key is past its LifeWindow.
	Expired
	// NoSpace means the key is the oldest and the cache size was at its maximum when Set was called, or the
	// entry exceeded the maximum shard size.
	NoSpace
	// Deleted means Delete was called and this key was removed as a result.
	Deleted
)

var (
	// ErrCacheClosed is returned by Reload when the cache is shutting down or
	// has already been closed.
	ErrCacheClosed = errors.New("bigcache: cache is closed")
)

// New initialize new instance of BigCache
func New(ctx context.Context, config Config) (*BigCache, error) {
	return newBigCache(ctx, config, &systemClock{})
}

// NewBigCache initialize new instance of BigCache
//
// Deprecated: NewBigCache is deprecated, please use New(ctx, config) instead,
// New takes in context and can gracefully
// shutdown with context cancellations
func NewBigCache(config Config) (*BigCache, error) {
	return newBigCache(context.Background(), config, &systemClock{})
}

func newBigCache(ctx context.Context, config Config, clock clock) (*BigCache, error) {
	cache := &BigCache{
		clock:   clock,
		baseCtx: ctx,
	}

	gen, err := buildGeneration(0, config, clock, ctx)
	if err != nil {
		return nil, err
	}
	cache.active = gen
	return cache, nil
}

// configEqual reports whether two configurations describe the same cache
// structure. Only value parameters are compared: the Hasher, Logger and
// OnRemove* dependencies are intentionally excluded, so rebuilding a config
// with identical sizing (for example via DefaultConfig twice, which yields
// fresh logger/hasher instances) still counts as an idempotent reload.
// Swapping a callback while keeping the same sizing is a no-op by design.
func configEqual(a, b Config) bool {
	return a.Shards == b.Shards &&
		a.LifeWindow == b.LifeWindow &&
		a.CleanWindow == b.CleanWindow &&
		a.MaxEntriesInWindow == b.MaxEntriesInWindow &&
		a.MaxEntrySize == b.MaxEntrySize &&
		a.StatsEnabled == b.StatsEnabled &&
		a.Verbose == b.Verbose &&
		a.HardMaxCacheSize == b.HardMaxCacheSize &&
		a.onRemoveFilter == b.onRemoveFilter
}

// validateConfig checks every parameter of the configuration before any
// resource is allocated, so a failed reload keeps the previous instance
// untouched.
func validateConfig(config Config) error {
	if !isPowerOfTwo(config.Shards) {
		return errors.New("Shards number must be power of two") //nolint:staticcheck // keep for backward compatibility
	}
	if config.MaxEntrySize < 0 {
		return errors.New("MaxEntrySize must be >= 0")
	}
	if config.MaxEntriesInWindow < 0 {
		return errors.New("MaxEntriesInWindow must be >= 0")
	}
	if config.HardMaxCacheSize < 0 {
		return errors.New("HardMaxCacheSize must be >= 0")
	}

	lifeWindowSeconds := uint64(config.LifeWindow.Seconds())
	if config.CleanWindow > 0 && lifeWindowSeconds == 0 {
		return errors.New("LifeWindow must be >= 1s when CleanWindow is set")
	}
	return nil
}

// buildGeneration validates the configuration and pre-allocates every resource
// of a new generation. It does not start the cleanup goroutine and does not
// touch any already active generation, so callers can simply discard the
// returned generation on failure.
func buildGeneration(id uint64, config Config, clock clock, ctx context.Context) (*cacheGeneration, error) {
	if err := validateConfig(config); err != nil {
		return nil, err
	}

	if config.Hasher == nil {
		config.Hasher = newDefaultHasher()
	}

	gen := &cacheGeneration{
		id:         id,
		lifeWindow: uint64(config.LifeWindow.Seconds()),
		hash:       config.Hasher,
		config:     config,
		shardMask:  uint64(config.Shards - 1),
		stop:       make(chan struct{}),
		done:       make(chan struct{}),
	}

	var onRemove func(wrappedEntry []byte, reason RemoveReason)
	if config.OnRemoveWithMetadata != nil {
		onRemove = gen.providedOnRemoveWithMetadata
	} else if config.OnRemove != nil {
		onRemove = gen.providedOnRemove
	} else if config.OnRemoveWithReason != nil {
		onRemove = gen.providedOnRemoveWithReason
	} else {
		onRemove = gen.notProvidedOnRemove
	}

	gen.shards = make([]*cacheShard, config.Shards)
	for i := 0; i < config.Shards; i++ {
		gen.shards[i] = initNewShard(config, onRemove, clock)
	}

	if config.CleanWindow > 0 {
		go gen.runCleanup(ctx, config.CleanWindow)
	} else {
		close(gen.done)
	}

	return gen, nil
}

// runCleanup owns the cleanup loop of a single generation. The loop is bounded
// by both the base context and the generation's own stop channel: once the
// generation is retired (or the cache is closed) it exits without invoking any
// further cleanup, and signals completion through done.
func (g *cacheGeneration) runCleanup(ctx context.Context, cleanWindow time.Duration) {
	defer close(g.done)
	ticker := time.NewTicker(cleanWindow)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case t := <-ticker.C:
			// Re-check stop before touching any shard. A tick already queued
			// when the generation was retired is dropped here instead of being
			// delivered to a callback bound to the old configuration.
			select {
			case <-g.stop:
				return
			default:
			}
			g.cleanUp(uint64(t.Unix()))
		case <-g.stop:
			return
		}
	}
}

// stopAndRetire signals the generation's cleanup loop to stop and waits for it
// to finish, so no callback of a retired generation can still be in flight
// when the call returns. It is idempotent.
func (g *cacheGeneration) stopAndRetire() {
	g.stopOnce.Do(func() {
		close(g.stop)
	})
	<-g.done
}

// Reload swaps the running cache configuration atomically.
//
// The new configuration is validated and all of its resources are
// pre-allocated before the running instance is touched; on any failure the
// current instance keeps serving traffic unchanged. On success a new cleanup
// generation is installed and the previous generation's cleanup loop is
// stopped and joined, so its late tasks can only exit and can never invoke
// callbacks against the new configuration.
//
// Reload is serialized with other reloads and with Close: concurrent reloads
// each take effect in turn, with only the latest valid configuration remaining
// active. Reloading the identical configuration is a no-op. Reads and writes
// executed concurrently with a successful reload are linearized at the single
// atomic swap, so a given key is always served by exactly one generation and
// is never written twice.
//
// If ctx is cancelled before the new generation is committed, Reload returns
// the context error without touching the running instance. Reload returns
// ErrCacheClosed once Close has been called.
func (c *BigCache) Reload(ctx context.Context, config Config) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	c.genMu.Lock()
	defer c.genMu.Unlock()

	if c.closed {
		return ErrCacheClosed
	}

	// Idempotent: reloading a configuration with identical value parameters
	// changes nothing and allocates nothing.
	if configEqual(config, c.active.config) {
		return nil
	}

	// Phase 1: validate and pre-allocate outside of genRWMutex. The old
	// generation keeps serving reads and writes while this runs.
	gen, err := buildGeneration(c.active.id+1, config, c.clock, c.baseCtx)
	if err != nil {
		return err
	}

	// Phase 2: commit. A cancelled context rolls the unused generation back
	// while the active instance stays untouched. The closed flag cannot flip
	// while genMu is held (Close sets it under the same lock), so the check
	// at the top of Reload is the authoritative guard.
	if err := ctx.Err(); err != nil {
		gen.stopAndRetire()
		return err
	}

	previous := c.active
	c.genRWMutex.Lock()
	c.active = gen
	c.genRWMutex.Unlock()

	// Phase 3: retire the previous generation. Its cleanup loop is stopped and
	// joined here; its shards are no longer reachable from any new request.
	previous.stopAndRetire()
	return nil
}

// Close is used to signal a shutdown of the cache when you are done with it.
// This allows the cleaning goroutines to exit and ensures references are not
// kept to the cache preventing GC of the entire cache.
//
// Reload is rejected once Close starts. If a reload is in flight, Close waits
// for it to commit or roll back safely, bounded by closeReloadWait. If the
// bound elapses first, Close stops the currently active generation anyway;
// the still-finishing reload can then only roll back, and a background
// marker stops whichever generation ends up active, so no cleanup goroutine
// can survive Close.
// Close is idempotent and safe to call concurrently.
func (c *BigCache) Close() error {
	marked := make(chan struct{})
	go func() {
		// Serialize with Reload. If it is stuck longer than the bound this
		// goroutine simply keeps waiting in the background; Close itself does
		// not block on it.
		c.genMu.Lock()
		c.closeOnce.Do(func() {
			c.closed = true
		})
		active := c.active
		c.genMu.Unlock()
		// Stop the generation that is active once the lifecycle lock is
		// released: this covers a reload that committed while Close was already
		// in its bounded wait. Idempotent with the stop below.
		active.stopAndRetire()
		close(marked)
	}()

	timer := time.NewTimer(closeReloadWait)
	select {
	case <-marked:
	case <-timer.C:
	}
	timer.Stop()

	// Fast path and timeout path alike stop the generation active right now.
	// stopAndRetire is idempotent (stopOnce), so racing with the marker or
	// with a finishing reload cannot double-close the stop channel.
	c.genRWMutex.RLock()
	active := c.active
	c.genRWMutex.RUnlock()
	active.stopAndRetire()
	return nil
}

// snapshot returns the generation currently serving requests. Reads and writes
// pin the generation for the whole operation, giving each request an explicit
// old/new boundary across a reload.
func (c *BigCache) snapshot() *cacheGeneration {
	c.genRWMutex.RLock()
	gen := c.active
	c.genRWMutex.RUnlock()
	return gen
}

// Get reads entry for the key.
// It returns an ErrEntryNotFound when
// no entry exists for the given key.
func (c *BigCache) Get(key string) ([]byte, error) {
	if len(key) > maxKeyLength {
		return nil, ErrEntryNotFound
	}
	gen := c.snapshot()
	hashedKey := gen.hash.Sum64(key)
	shard := gen.getShard(hashedKey)
	return shard.get(key, hashedKey)
}

// GetWithInfo reads entry for the key with Response info.
// It returns an ErrEntryNotFound when
// no entry exists for the given key.
func (c *BigCache) GetWithInfo(key string) ([]byte, Response, error) {
	if len(key) > maxKeyLength {
		return nil, Response{}, ErrEntryNotFound
	}
	gen := c.snapshot()
	hashedKey := gen.hash.Sum64(key)
	shard := gen.getShard(hashedKey)
	return shard.getWithInfo(key, hashedKey)
}

// Set saves entry under the key
func (c *BigCache) Set(key string, entry []byte) error {
	if len(key) > maxKeyLength {
		return ErrKeyTooLong
	}
	gen := c.snapshot()
	hashedKey := gen.hash.Sum64(key)
	shard := gen.getShard(hashedKey)
	return shard.set(key, hashedKey, entry)
}

// Append appends entry under the key if key exists, otherwise
// it will set the key (same behaviour as Set()). With Append() you can
// concatenate multiple entries under the same key in a lock-optimized way.
func (c *BigCache) Append(key string, entry []byte) error {
	if len(key) > maxKeyLength {
		return ErrKeyTooLong
	}
	gen := c.snapshot()
	hashedKey := gen.hash.Sum64(key)
	shard := gen.getShard(hashedKey)
	return shard.append(key, hashedKey, entry)
}

// Delete removes the key
func (c *BigCache) Delete(key string) error {
	if len(key) > maxKeyLength {
		return ErrEntryNotFound
	}
	gen := c.snapshot()
	hashedKey := gen.hash.Sum64(key)
	shard := gen.getShard(hashedKey)
	return shard.del(hashedKey)
}

// Reset empties all cache shards
func (c *BigCache) Reset() error {
	gen := c.snapshot()
	for _, shard := range gen.shards {
		shard.reset(gen.config)
	}
	return nil
}

// ResetStats resets cache stats
func (c *BigCache) ResetStats() error {
	gen := c.snapshot()
	for _, shard := range gen.shards {
		shard.resetStats()
	}
	return nil
}

// Len computes the number of entries in the cache.
func (c *BigCache) Len() int {
	var len int
	gen := c.snapshot()
	for _, shard := range gen.shards {
		len += shard.len()
	}
	return len
}

// Capacity returns the amount of bytes stored in the cache.
func (c *BigCache) Capacity() int {
	var len int
	gen := c.snapshot()
	for _, shard := range gen.shards {
		len += shard.capacity()
	}
	return len
}

// Stats returns cache's statistics
func (c *BigCache) Stats() Stats {
	var s Stats
	gen := c.snapshot()
	for _, shard := range gen.shards {
		tmp := shard.getStats()
		s.Hits += tmp.Hits
		s.Misses += tmp.Misses
		s.DelHits += tmp.DelHits
		s.DelMisses += tmp.DelMisses
		s.Collisions += tmp.Collisions
	}
	return s
}

// KeyMetadata returns number of times a cached resource was requested.
func (c *BigCache) KeyMetadata(key string) Metadata {
	gen := c.snapshot()
	hashedKey := gen.hash.Sum64(key)
	shard := gen.getShard(hashedKey)
	return shard.getKeyMetadataWithLock(hashedKey)
}

// Iterator returns iterator function to iterate over EntryInfo's from whole cache.
//
// The iterator is bound to the generation active when it is created and keeps
// iterating that consistent snapshot even if Reload installs a new generation
// concurrently.
func (c *BigCache) Iterator() *EntryInfoIterator {
	return newIterator(c.snapshot())
}

func (g *cacheGeneration) onEvict(oldestEntry []byte, currentTimestamp uint64, evict func(reason RemoveReason) error) bool {
	oldestTimestamp := readTimestampFromEntry(oldestEntry)
	if currentTimestamp < oldestTimestamp {
		return false
	}
	if currentTimestamp-oldestTimestamp > g.lifeWindow {
		evict(Expired)
		return true
	}
	return false
}

func (g *cacheGeneration) cleanUp(currentTimestamp uint64) {
	for _, shard := range g.shards {
		shard.cleanUp(currentTimestamp)
	}
}

func (g *cacheGeneration) getShard(hashedKey uint64) (shard *cacheShard) {
	return g.shards[hashedKey&g.shardMask]
}

func (g *cacheGeneration) providedOnRemove(wrappedEntry []byte, reason RemoveReason) {
	g.config.OnRemove(readKeyFromEntry(wrappedEntry), readEntry(wrappedEntry))
}

func (g *cacheGeneration) providedOnRemoveWithReason(wrappedEntry []byte, reason RemoveReason) {
	if g.config.onRemoveFilter == 0 || (1<<uint(reason))&g.config.onRemoveFilter > 0 {
		g.config.OnRemoveWithReason(readKeyFromEntry(wrappedEntry), readEntry(wrappedEntry), reason)
	}
}

func (g *cacheGeneration) notProvidedOnRemove(wrappedEntry []byte, reason RemoveReason) {
}

func (g *cacheGeneration) providedOnRemoveWithMetadata(wrappedEntry []byte, reason RemoveReason) {
	key := readKeyFromEntry(wrappedEntry)

	hashedKey := g.hash.Sum64(key)
	shard := g.getShard(hashedKey)
	g.config.OnRemoveWithMetadata(key, readEntry(wrappedEntry), shard.getKeyMetadata(hashedKey))
}
