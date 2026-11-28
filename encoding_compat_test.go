package bigcache

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"sync"
	"testing"
	"time"
)

// wrapLegacyEntry reproduces the on-disk layout written by bigcache versions
// without a version marker or checksum: timestamp(8) + hash(8) + keylen(2) +
// key + value.
func wrapLegacyEntry(timestamp uint64, hash uint64, key string, entry []byte) []byte {
	blob := make([]byte, legacyHeadersSizeInBytes+len(key)+len(entry))
	binary.LittleEndian.PutUint64(blob, timestamp)
	binary.LittleEndian.PutUint64(blob[timestampSizeInBytes:], hash)
	binary.LittleEndian.PutUint16(blob[timestampSizeInBytes+hashSizeInBytes:], uint16(len(key)))
	copy(blob[legacyHeadersSizeInBytes:], key)
	copy(blob[legacyHeadersSizeInBytes+len(key):], entry)
	return blob
}

func newSingleShardCache(t *testing.T, config Config) *BigCache {
	t.Helper()
	config.Shards = 1
	if config.MaxEntriesInWindow == 0 {
		config.MaxEntriesInWindow = 10
	}
	if config.MaxEntrySize == 0 {
		config.MaxEntrySize = 256
	}
	// Freeze the clock at epoch 0 so hand-built entries with small synthetic
	// timestamps are not treated as expired and evicted on the next Set.
	cache, err := newBigCache(context.Background(), config, &mockedClock{value: 0})
	noError(t, err)
	t.Cleanup(func() { cache.Close() })
	return cache
}

// injectRawEntry pushes a hand-built (potentially corrupt) blob into the only
// shard and indexes it under the given key.
func injectRawEntry(t *testing.T, cache *BigCache, key string, blob []byte) uint64 {
	t.Helper()
	hashedKey := cache.hash.Sum64(key)
	shard := cache.getShard(hashedKey)
	shard.lock.Lock()
	defer shard.lock.Unlock()
	index, err := shard.entries.Push(blob)
	noError(t, err)
	shard.hashmap[hashedKey] = uint64(index)
	return hashedKey
}

// --- Requirement 1: reads accept both formats, writes use the current one ---

func TestLegacyEntryIsReadable(t *testing.T) {
	t.Parallel()
	cache := newSingleShardCache(t, Config{LifeWindow: time.Minute})

	injectRawEntry(t, cache, "legacy", wrapLegacyEntry(1, cache.hash.Sum64("legacy"), "legacy", []byte("old-payload")))

	got, err := cache.Get("legacy")
	noError(t, err)
	assertEqual(t, []byte("old-payload"), got)
}

func TestNewWritesUseVersionedFormatWithChecksum(t *testing.T) {
	t.Parallel()
	cache := newSingleShardCache(t, Config{LifeWindow: time.Minute})
	noError(t, cache.Set("fresh", []byte("new-payload")))

	hashedKey := cache.hash.Sum64("fresh")
	raw, err := cache.getShard(hashedKey).entries.Get(int(cache.getShard(hashedKey).hashmap[hashedKey]))
	noError(t, err)

	assertEqual(t, entryMagic, raw[0])
	assertEqual(t, entryVersionV1, raw[versionOffset])

	stored := binary.LittleEndian.Uint32(raw[checksumOffset:])
	expected := crc32.ChecksumIEEE(raw[timestampOffset:])
	assertEqual(t, expected, stored)

	got, err := cache.Get("fresh")
	noError(t, err)
	assertEqual(t, []byte("new-payload"), got)
}

func TestMixedFormatsInSameCache(t *testing.T) {
	t.Parallel()
	cache := newSingleShardCache(t, Config{LifeWindow: time.Minute})

	injectRawEntry(t, cache, "old", wrapLegacyEntry(1, cache.hash.Sum64("old"), "old", []byte("v0")))
	noError(t, cache.Set("new", []byte("v1")))

	oldVal, err := cache.Get("old")
	noError(t, err)
	assertEqual(t, []byte("v0"), oldVal)

	newVal, err := cache.Get("new")
	noError(t, err)
	assertEqual(t, []byte("v1"), newVal)
}

// Legacy entries are upgraded to the current format when rewritten via Append.
func TestAppendRewritesLegacyEntryInCurrentFormat(t *testing.T) {
	t.Parallel()
	cache := newSingleShardCache(t, Config{LifeWindow: time.Minute})

	injectRawEntry(t, cache, "k", wrapLegacyEntry(1, cache.hash.Sum64("k"), "k", []byte("ab")))
	noError(t, cache.Append("k", []byte("cd")))

	got, err := cache.Get("k")
	noError(t, err)
	assertEqual(t, []byte("abcd"), got)

	hashedKey := cache.hash.Sum64("k")
	raw, err := cache.getShard(hashedKey).entries.Get(int(cache.getShard(hashedKey).hashmap[hashedKey]))
	noError(t, err)
	assertEqual(t, entryMagic, raw[0])
	assertEqual(t, entryVersionV1, raw[versionOffset])
}

// --- Requirement 2: checksum failures return not-found and are quarantined ---

func TestChecksumMismatchReturnsNotFoundAndQuarantines(t *testing.T) {
	t.Parallel()
	cache := newSingleShardCache(t, Config{LifeWindow: time.Minute})

	blob := wrapEntry(100, cache.hash.Sum64("k"), "k", []byte("payload"), &[]byte{})
	// Flip a payload byte so the checksum no longer matches.
	blob[len(blob)-1] ^= 0xFF
	hashedKey := injectRawEntry(t, cache, "k", blob)

	_, err := cache.Get("k")
	assertEqual(t, ErrEntryNotFound, err)

	// Removed from the accessible view: Len, hashmap and a second Get all agree.
	assertEqual(t, 0, cache.Len())
	shard := cache.getShard(hashedKey)
	shard.lock.RLock()
	_, stillIndexed := shard.hashmap[hashedKey]
	shard.lock.RUnlock()
	assertEqual(t, false, stillIndexed)

	_, err = cache.Get("k")
	assertEqual(t, ErrEntryNotFound, err)
}

func TestQuarantineDoesNotFireOnRemoveCallback(t *testing.T) {
	t.Parallel()
	removed := make(chan string, 1)
	cache := newSingleShardCache(t, Config{
		LifeWindow: time.Minute,
		OnRemove:   func(key string, entry []byte) { removed <- key },
	})

	blob := wrapEntry(100, cache.hash.Sum64("k"), "k", []byte("payload"), &[]byte{})
	blob[len(blob)-1] ^= 0xFF
	injectRawEntry(t, cache, "k", blob)

	_, err := cache.Get("k")
	assertEqual(t, ErrEntryNotFound, err)

	select {
	case key := <-removed:
		t.Fatalf("OnRemove must not fire for quarantined corrupt entry, got %q", key)
	case <-time.After(50 * time.Millisecond):
	}
}

// A corrupt entry must not block a subsequent healthy Set of the same key.
func TestSetAfterQuarantineSucceeds(t *testing.T) {
	t.Parallel()
	cache := newSingleShardCache(t, Config{LifeWindow: time.Minute})

	blob := wrapEntry(100, cache.hash.Sum64("k"), "k", []byte("payload"), &[]byte{})
	blob[checksumOffset] ^= 0xFF
	injectRawEntry(t, cache, "k", blob)

	_, err := cache.Get("k")
	assertEqual(t, ErrEntryNotFound, err)

	noError(t, cache.Set("k", []byte("healthy")))
	got, err := cache.Get("k")
	noError(t, err)
	assertEqual(t, []byte("healthy"), got)
}

// --- Requirement 3: decoded values never alias reusable internal buffers ---

func TestGetReturnValueIsIndependentCopy(t *testing.T) {
	t.Parallel()
	cache := newSingleShardCache(t, Config{LifeWindow: time.Minute})
	noError(t, cache.Set("k", []byte("original")))

	got, err := cache.Get("k")
	noError(t, err)
	got[0] = 'X'

	again, err := cache.Get("k")
	noError(t, err)
	assertEqual(t, []byte("original"), again)
}

func TestLegacyGetReturnValueIsIndependentCopy(t *testing.T) {
	t.Parallel()
	cache := newSingleShardCache(t, Config{LifeWindow: time.Minute})
	injectRawEntry(t, cache, "k", wrapLegacyEntry(1, cache.hash.Sum64("k"), "k", []byte("original")))

	got, err := cache.Get("k")
	noError(t, err)
	got[0] = 'X'

	again, err := cache.Get("k")
	noError(t, err)
	assertEqual(t, []byte("original"), again)
}

func TestReusedEntryBufferDoesNotCorruptStoredData(t *testing.T) {
	t.Parallel()
	cache := newSingleShardCache(t, Config{LifeWindow: time.Minute, Shards: 1, MaxEntrySize: 64})

	for i := 0; i < 50; i++ {
		noError(t, cache.Set(fmt.Sprintf("key-%02d", i), []byte(fmt.Sprintf("value-%02d", i))))
	}
	for i := 0; i < 50; i++ {
		got, err := cache.Get(fmt.Sprintf("key-%02d", i))
		noError(t, err)
		assertEqual(t, []byte(fmt.Sprintf("value-%02d", i)), got)
	}
}

// --- Requirement 4: unknown version, truncation and overflow stay crash-free ---

func TestUnknownVersionEntry(t *testing.T) {
	t.Parallel()
	cache := newSingleShardCache(t, Config{LifeWindow: time.Minute})

	blob := wrapEntry(1, cache.hash.Sum64("k"), "k", []byte("v"), &[]byte{})
	blob[versionOffset] = 99 // unsupported version, checksum recomputed so only version is wrong
	binary.LittleEndian.PutUint32(blob[checksumOffset:], crc32.ChecksumIEEE(blob[timestampOffset:]))
	injectRawEntry(t, cache, "k", blob)

	_, err := cache.Get("k")
	assertEqual(t, ErrEntryNotFound, err)
	assertEqual(t, 0, cache.Len())

	// The distinct underlying cause remains observable at the encoding layer.
	_, perr := parseEntry(blob)
	assertEqual(t, errUnknownEntryVersion, perr)
}

func TestTruncatedPayloadsDoNotPanic(t *testing.T) {
	t.Parallel()

	cases := map[string]struct {
		blob    []byte
		wantErr error
	}{
		"empty":      {nil, errTruncatedEntry},
		"one byte":   {[]byte{entryMagic}, errTruncatedEntry},
		"magic only": {[]byte{entryMagic, entryVersionV1}, errTruncatedEntry},
		"header missing tail": {
			func() []byte {
				b := make([]byte, headersSizeInBytes-1)
				b[0] = entryMagic
				b[versionOffset] = entryVersionV1
				return b
			}(),
			errTruncatedEntry,
		},
		"legacy header cut short": {make([]byte, legacyHeadersSizeInBytes-1), errTruncatedEntry},
		// A full header whose advertised key extends past the payload is an
		// overflow rather than a short-header truncation.
		"legacy key truncated": {
			func() []byte {
				b := make([]byte, legacyHeadersSizeInBytes+2)
				binary.LittleEndian.PutUint16(b[timestampSizeInBytes+hashSizeInBytes:], 600)
				return b
			}(),
			errEntryLengthOverflow,
		},
		// The checksum covers the whole payload, so a cut body is caught as a
		// checksum failure before any bounds could be violated. Still safe.
		"versioned value cut": {
			func() []byte {
				b := wrapEntry(1, 2, "key", []byte("value"), &[]byte{})
				return b[:len(b)-3]
			}(),
			errChecksumMismatch,
		},
	}

	for name, tc := range cases {
		_, err := parseEntry(tc.blob)
		if !errors.Is(err, tc.wantErr) {
			t.Errorf("%s: expected %v, got %v", name, tc.wantErr, err)
		}
	}

	// End-to-end: a truncated stored entry is quarantined, not panicked on.
	cache := newSingleShardCache(t, Config{LifeWindow: time.Minute})
	injectRawEntry(t, cache, "k", []byte{entryMagic, entryVersionV1})
	_, err := cache.Get("k")
	assertEqual(t, ErrEntryNotFound, err)
	assertEqual(t, 0, cache.Len())
}

func TestKeyLengthOverflowDoesNotPanic(t *testing.T) {
	t.Parallel()

	// Legacy blob advertising a 600-byte key while only 2 bytes follow.
	blob := make([]byte, legacyHeadersSizeInBytes+2)
	binary.LittleEndian.PutUint16(blob[timestampSizeInBytes+hashSizeInBytes:], 600)

	_, err := parseEntry(blob)
	assertEqual(t, errEntryLengthOverflow, err)

	cache := newSingleShardCache(t, Config{LifeWindow: time.Minute})
	injectRawEntry(t, cache, "k", blob)
	_, err = cache.Get("k")
	assertEqual(t, ErrEntryNotFound, err)
	assertEqual(t, 0, cache.Len())
}

func TestCorruptEntriesDoNotCrashIterator(t *testing.T) {
	t.Parallel()
	cache := newSingleShardCache(t, Config{LifeWindow: time.Minute})

	noError(t, cache.Set("good", []byte("value")))
	bad := wrapEntry(1, cache.hash.Sum64("bad"), "bad", []byte("x"), &[]byte{})
	bad[len(bad)-1] ^= 0xFF
	injectRawEntry(t, cache, "bad", bad)

	seen := 0
	it := cache.Iterator()
	for it.SetNext() {
		info, err := it.Value()
		noError(t, err)
		assertEqual(t, "good", info.Key())
		seen++
	}
	assertEqual(t, 1, seen)
}

// --- Requirement 5: shard concurrency, config and delete semantics intact ---

func TestConcurrentAccessWithCorruption(t *testing.T) {
	t.Parallel()
	cache := newSingleShardCache(t, Config{LifeWindow: time.Minute, Shards: 4})

	for i := 0; i < 200; i++ {
		noError(t, cache.Set(fmt.Sprintf("k%d", i), []byte("v")))
	}

	// Corrupt every 8th entry out-of-band.
	for i := 0; i < 200; i += 8 {
		key := fmt.Sprintf("k%d", i)
		h := cache.hash.Sum64(key)
		shard := cache.getShard(h)
		shard.lock.Lock()
		raw, err := shard.entries.Get(int(shard.hashmap[h]))
		if err == nil {
			raw[checksumOffset] ^= 0x01
		}
		shard.lock.Unlock()
	}

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				_, _ = cache.Get(fmt.Sprintf("k%d", i))
				_ = cache.Len()
				it := cache.Iterator()
				for it.SetNext() {
					_, _ = it.Value()
				}
			}
		}()
	}
	wg.Wait()

	// Every healthy entry remains readable.
	for i := 0; i < 200; i++ {
		if i%8 == 0 {
			continue
		}
		got, err := cache.Get(fmt.Sprintf("k%d", i))
		noError(t, err)
		assertEqual(t, []byte("v"), got)
	}
}

func TestDeleteCallbackSemanticsUnchanged(t *testing.T) {
	t.Parallel()
	type removal struct {
		key    string
		entry  []byte
		reason RemoveReason
	}
	removals := make(chan removal, 4)

	cache := newSingleShardCache(t, Config{
		LifeWindow:         time.Minute,
		OnRemoveWithReason: func(key string, entry []byte, reason RemoveReason) { removals <- removal{key, entry, reason} },
	})

	noError(t, cache.Set("a", []byte("one")))
	noError(t, cache.Delete("a"))

	select {
	case r := <-removals:
		assertEqual(t, "a", r.key)
		assertEqual(t, []byte("one"), r.entry)
		assertEqual(t, Deleted, r.reason)
	case <-time.After(time.Second):
		t.Fatal("expected Deleted callback")
	}

	// Deleting a quarantined entry behaves like deleting a missing one.
	bad := wrapEntry(1, cache.hash.Sum64("b"), "b", []byte("x"), &[]byte{})
	bad[len(bad)-1] ^= 0xFF
	injectRawEntry(t, cache, "b", bad)
	_, err := cache.Get("b")
	assertEqual(t, ErrEntryNotFound, err)

	err = cache.Delete("b")
	assertEqual(t, ErrEntryNotFound, err)
}

// Legacy entries participate in normal time-based eviction, including entries
// whose timestamp is genuinely zero (the mocked clock starts at epoch 0).
func TestLegacyEntryStillExpires(t *testing.T) {
	t.Parallel()
	clock := &mockedClock{value: 0}
	config := Config{Shards: 1, LifeWindow: time.Second, MaxEntriesInWindow: 10, MaxEntrySize: 256}
	cache, err := newBigCache(context.Background(), config, clock)
	noError(t, err)
	t.Cleanup(func() { cache.Close() })

	injectRawEntry(t, cache, "old", wrapLegacyEntry(0, cache.hash.Sum64("old"), "old", []byte("v0")))
	got, err := cache.Get("old")
	noError(t, err)
	assertEqual(t, []byte("v0"), got)

	// Moving the clock past the life window must evict the zero-timestamp
	// legacy entry rather than treating it as an undecodable payload.
	clock.set(5)
	noError(t, cache.Set("new", []byte("v1")))
	_, err = cache.Get("old")
	assertEqual(t, ErrEntryNotFound, err)
}

func TestEncodingSentinelsAreDistinct(t *testing.T) {
	t.Parallel()
	sentinels := []error{errTruncatedEntry, errEntryLengthOverflow, errUnknownEntryVersion, errChecksumMismatch}
	for i := range sentinels {
		for j := i + 1; j < len(sentinels); j++ {
			if sentinels[i] == sentinels[j] || sentinels[i].Error() == sentinels[j].Error() {
				t.Fatalf("sentinels must be distinct: %v %v", sentinels[i], sentinels[j])
			}
		}
	}
}
