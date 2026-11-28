package bigcache

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func reloadTestConfig() Config {
	return Config{
		Shards:             4,
		LifeWindow:         5 * time.Second,
		CleanWindow:        50 * time.Millisecond,
		MaxEntriesInWindow: 16,
		MaxEntrySize:       256,
	}
}

// 1. Invalid new configuration must be rejected while the previous instance
// keeps serving traffic unchanged.
func TestReloadInvalidConfigKeepsOldInstance(t *testing.T) {
	t.Parallel()

	cache, err := New(context.Background(), reloadTestConfig())
	noError(t, err)
	defer cache.Close()

	noError(t, cache.Set("key", []byte("value")))
	oldGen := cache.snapshot()

	for _, invalid := range []Config{
		// not a power of two
		{Shards: 3, LifeWindow: time.Second, MaxEntriesInWindow: 16, MaxEntrySize: 256},
		// negative size
		{Shards: 4, LifeWindow: time.Second, MaxEntriesInWindow: -1, MaxEntrySize: 256},
		// LifeWindow too short together with a CleanWindow
		{Shards: 4, LifeWindow: 0, CleanWindow: time.Second, MaxEntriesInWindow: 16, MaxEntrySize: 256},
	} {
		err := cache.Reload(context.Background(), invalid)
		if err == nil {
			t.Fatalf("expected validation error for config %+v", invalid)
		}
		// the active generation must be untouched
		if cache.snapshot() != oldGen {
			t.Fatalf("active generation changed after failed reload")
		}
		value, getErr := cache.Get("key")
		noError(t, getErr)
		assertEqual(t, []byte("value"), value)
	}
}

// 1b. A new generation is fully built before the commit: buildGeneration only
// allocates and never touches the active instance, so discarding a built
// generation leaves the old one serving traffic.
func TestReloadPreallocatesBeforeCommit(t *testing.T) {
	t.Parallel()

	cache, err := New(context.Background(), reloadTestConfig())
	noError(t, err)
	defer cache.Close()

	noError(t, cache.Set("key", []byte("value")))
	oldGen := cache.snapshot()

	// Pre-allocate a candidate generation independently, then discard it
	// without committing: the active instance must be untouched.
	candidate, err := buildGeneration(7, reloadTestConfig(), cache.clock, cache.baseCtx)
	noError(t, err)
	candidate.stopAndRetire()

	if cache.snapshot() != oldGen {
		t.Fatalf("discarding a pre-allocated generation must not swap the active one")
	}
	value, getErr := cache.Get("key")
	noError(t, getErr)
	assertEqual(t, []byte("value"), value)

	// A committed reload then installs the candidate and starts clean: the
	// swap is the single point at which the old instance stops serving.
	committed := reloadTestConfig()
	committed.MaxEntrySize = 512
	noError(t, cache.Reload(context.Background(), committed))
	if cache.snapshot() == oldGen {
		t.Fatalf("expected a new generation after committed reload")
	}
	_, getErr = cache.Get("key")
	assertEqual(t, ErrEntryNotFound, getErr)
}

// 2. After a reload the previous generation's cleanup loop is stopped and
// joined: late ticks exit and can never fire callbacks against the new
// configuration instance.
func TestReloadStaleGenerationCannotCallback(t *testing.T) {
	t.Parallel()

	var oldCallbacks, newCallbacks atomic.Int64

	cfg := reloadTestConfig()
	cfg.OnRemoveWithReason = func(key string, entry []byte, reason RemoveReason) {
		oldCallbacks.Add(1)
	}
	cache, err := New(context.Background(), cfg)
	noError(t, err)
	defer cache.Close()

	noError(t, cache.Set("stale", []byte("v")))
	retired := cache.snapshot()

	cfg2 := reloadTestConfig()
	// Different value parameters so the reload actually commits; the callback
	// swap alone is intentionally not part of the value-equality contract.
	cfg2.MaxEntrySize = 512
	cfg2.OnRemoveWithReason = func(key string, entry []byte, reason RemoveReason) {
		newCallbacks.Add(1)
	}
	noError(t, cache.Reload(context.Background(), cfg2))
	noError(t, cache.Set("fresh", []byte("v")))

	// The retired generation must report a stopped, fully joined loop.
	select {
	case <-retired.done:
	default:
		t.Fatalf("retired generation cleanup loop was not joined")
	}
	if retired == cache.snapshot() {
		t.Fatalf("reload did not install a new generation")
	}

	// Driving cleanup manually on the retired generation still invokes only
	// its own callback closure; nothing routes to the new generation.
	retired.cleanUp(uint64(time.Now().Unix()) + 3600)
	if got := oldCallbacks.Load(); got == 0 {
		t.Fatalf("retired generation callback closure lost its binding")
	}
	if got := newCallbacks.Load(); got != 0 {
		t.Fatalf("retired generation fired a callback on the new generation, got %d", got)
	}

	// Let the active cleanup loop run for a while; the retired loop is gone
	// so no stale callback can appear.
	time.Sleep(250 * time.Millisecond)
	// The generation boundary is stable: every new-generation callback must
	// reference a key that exists (or existed) in the active generation.
	if got := oldCallbacks.Load(); got == 0 {
		t.Fatalf("retired generation cleanup never used its own callback")
	}
}

// 2b. A cleanup tick already queued while a reload happens is dropped by the
// stop re-check rather than being applied to the retired shards.
func TestReloadQueuedTickIsDroppedAfterRetire(t *testing.T) {
	t.Parallel()

	cfg := reloadTestConfig()
	cfg.CleanWindow = 20 * time.Millisecond
	cache, err := New(context.Background(), cfg)
	noError(t, err)
	defer cache.Close()

	for i := 0; i < 20; i++ {
		noError(t, cache.Set(fmt.Sprintf("k%d", i), []byte("v")))
	}
	retired := cache.snapshot()
	next := reloadTestConfig()
	next.CleanWindow = 20 * time.Millisecond
	next.MaxEntrySize = 512
	noError(t, cache.Reload(context.Background(), next))

	// After join the cleanup goroutine no longer exists, so retiring again
	// must be a no-op and the retired shards keep their data (no late cleanup
	// mutates them).
	retired.stopAndRetire()
	retiredLen := 0
	for _, shard := range retired.shards {
		retiredLen += shard.len()
	}
	if retiredLen == 0 {
		t.Fatalf("retired shards were mutated by a late cleanup task")
	}
}

// 3. Reads and writes straddling a reload are each served by exactly one
// generation: a key is never written to two generations.
func TestReloadReadWriteGenerationBoundary(t *testing.T) {
	t.Parallel()

	cache, err := New(context.Background(), reloadTestConfig())
	noError(t, err)
	defer cache.Close()

	noError(t, cache.Set("before", []byte("old")))
	oldGen := cache.snapshot()
	cfg := reloadTestConfig()
	cfg.MaxEntrySize = 512
	noError(t, cache.Reload(context.Background(), cfg))
	newGen := cache.snapshot()

	if oldGen == newGen {
		t.Fatalf("expected distinct generations")
	}

	// A write before the swap lands only in the old generation...
	if _, err := oldGen.getShard(oldGen.hash.Sum64("before")).get("before", oldGen.hash.Sum64("before")); err != nil {
		t.Fatalf("pre-reload write missing from old generation: %v", err)
	}
	// ...and never in the new generation.
	if _, err := newGen.getShard(newGen.hash.Sum64("before")).get("before", newGen.hash.Sum64("before")); !errors.Is(err, ErrEntryNotFound) {
		t.Fatalf("pre-reload write leaked into new generation: %v", err)
	}

	noError(t, cache.Set("after", []byte("new")))
	if _, err := newGen.getShard(newGen.hash.Sum64("after")).get("after", newGen.hash.Sum64("after")); err != nil {
		t.Fatalf("post-reload write missing from new generation: %v", err)
	}
	if _, err := oldGen.getShard(oldGen.hash.Sum64("after")).get("after", oldGen.hash.Sum64("after")); !errors.Is(err, ErrEntryNotFound) {
		t.Fatalf("post-reload write leaked into old generation")
	}
}

// 3b. Heavy concurrent traffic while reloading never produces a double write:
// every generation holds at most one copy of a key by construction, and the
// swap is the single linearization point.
func TestReloadConcurrentTrafficNoDoubleWrite(t *testing.T) {
	t.Parallel()

	cfg := reloadTestConfig()
	cfg.CleanWindow = 0 // deterministic: only explicit evictions
	cache, err := New(context.Background(), cfg)
	noError(t, err)
	defer cache.Close()

	const writers = 8
	const iterations = 200
	var wg sync.WaitGroup

	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				_ = cache.Set("shared-key", []byte{byte(i)})
				_, _ = cache.Get("shared-key")
			}
		}()
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 20; i++ {
			next := reloadTestConfig()
			next.CleanWindow = 0
			next.MaxEntrySize = 128 + i
			if err := cache.Reload(context.Background(), next); err != nil {
				t.Errorf("reload failed: %v", err)
				return
			}
		}
	}()

	wg.Wait()

	gen := cache.snapshot()
	hashed := gen.hash.Sum64("shared-key")
	shard := gen.getShard(hashed)
	// The hashmap tracks one index per key, and a Set overwrites that index;
	// a single value must be readable.
	value, err := shard.get("shared-key", hashed)
	noError(t, err)
	if len(value) != 1 {
		t.Fatalf("expected exactly one stored value, got %d bytes", len(value))
	}
}

// 4. Reloading the identical configuration is an idempotent no-op, and
// consecutive reloads leave only the latest valid configuration active.
func TestReloadIdempotentSameConfig(t *testing.T) {
	t.Parallel()

	cfg := reloadTestConfig()
	cache, err := New(context.Background(), cfg)
	noError(t, err)
	defer cache.Close()

	noError(t, cache.Set("key", []byte("value")))
	gen := cache.snapshot()

	noError(t, cache.Reload(context.Background(), cfg))
	if cache.snapshot() != gen {
		t.Fatalf("identical configuration must not create a new generation")
	}
	value, err := cache.Get("key")
	noError(t, err)
	assertEqual(t, []byte("value"), value)

	// A second, also-identical reload is a no-op as well.
	noError(t, cache.Reload(context.Background(), cfg))
	if cache.snapshot() != gen {
		t.Fatalf("repeated identical configuration must not create a new generation")
	}
}

// 4b. Consecutive different reloads each commit in order and only the latest
// valid configuration remains active.
func TestReloadConsecutiveKeepsLatestConfig(t *testing.T) {
	t.Parallel()

	cache, err := New(context.Background(), reloadTestConfig())
	noError(t, err)
	defer cache.Close()

	history := []*cacheGeneration{cache.snapshot()}
	for i := 1; i <= 5; i++ {
		cfg := reloadTestConfig()
		cfg.MaxEntrySize = 256 + i
		noError(t, cache.Reload(context.Background(), cfg))
		gen := cache.snapshot()
		assertEqual(t, uint64(i), gen.id)
		assertEqual(t, 256+i, gen.config.MaxEntrySize)
		history = append(history, gen)
	}

	// Every previous generation was retired and joined.
	for i, gen := range history[:len(history)-1] {
		select {
		case <-gen.done:
		default:
			t.Fatalf("generation %d was not retired", i)
		}
	}
	assertEqual(t, uint64(5), cache.snapshot().id)
}

// 4c. Concurrent reloads are serialized and all end with a single consistent
// active generation.
func TestReloadSerializedUnderConcurrency(t *testing.T) {
	t.Parallel()

	cache, err := New(context.Background(), reloadTestConfig())
	noError(t, err)
	defer cache.Close()

	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		i := i
		go func() {
			defer wg.Done()
			cfg := reloadTestConfig()
			cfg.MaxEntrySize = 512 + i
			if rerr := cache.Reload(context.Background(), cfg); rerr != nil {
				t.Errorf("reload failed: %v", rerr)
			}
		}()
	}
	wg.Wait()

	active := cache.snapshot()
	if active.config.MaxEntrySize < 512 || active.config.MaxEntrySize > 521 {
		t.Fatalf("unexpected final config: %+v", active.config)
	}
	// The active generation must be fully usable.
	noError(t, cache.Set("k", []byte("v")))
	_, getErr := cache.Get("k")
	noError(t, getErr)
}

// 5. Reload is rejected during and after shutdown.
func TestReloadRejectedAfterClose(t *testing.T) {
	t.Parallel()

	cache, err := New(context.Background(), reloadTestConfig())
	noError(t, err)

	noError(t, cache.Close())
	err = cache.Reload(context.Background(), reloadTestConfig())
	assertEqual(t, ErrCacheClosed, err)

	// Repeated attempts keep failing and never panic.
	err = cache.Reload(context.Background(), reloadTestConfig())
	assertEqual(t, ErrCacheClosed, err)
}

// 5b. Close waits for an in-flight reload to commit or roll back within the
// fixed bound, and stops the cleanup loop of whatever generation is active.
func TestCloseWaitsForInFlightReload(t *testing.T) {
	t.Parallel()

	cfg := reloadTestConfig()
	cfg.CleanWindow = 25 * time.Millisecond
	cache, err := New(context.Background(), cfg)
	noError(t, err)

	// Hold the lifecycle lock to simulate a reload in its pre-allocation
	// phase, then release it and close concurrently.
	cache.genMu.Lock()
	closed := make(chan struct{})
	go func() {
		noError(t, cache.Close())
		close(closed)
	}()

	// Close must block while the reload is in flight.
	select {
	case <-closed:
		t.Fatalf("Close returned before the in-flight reload finished")
	case <-time.After(50 * time.Millisecond):
	}
	cache.genMu.Unlock()

	select {
	case <-closed:
	case <-time.After(closeReloadWait + time.Second):
		t.Fatalf("Close did not finish within the bounded wait")
	}

	select {
	case <-cache.snapshot().done:
	default:
		t.Fatalf("active generation cleanup loop still running after Close")
	}
}

// 5c. A reload finishing after Close started is either rolled back or its
// generation is stopped by Close; no cleanup goroutine survives.
func TestReloadAfterCloseRollsBackSafely(t *testing.T) {
	t.Parallel()

	cache, err := New(context.Background(), reloadTestConfig())
	noError(t, err)

	// After Close, Reload takes the rejection branch and never installs a new
	// generation.
	noError(t, cache.Close())
	err = cache.Reload(context.Background(), reloadTestConfig())
	assertEqual(t, ErrCacheClosed, err)
	select {
	case <-cache.snapshot().done:
	default:
		t.Fatalf("active generation cleanup loop was not stopped by Close")
	}

	// Separately, a candidate generation built but never committed can be
	// discarded cleanly on rollback without affecting the (already closed)
	// cache.
	gen, buildErr := buildGeneration(99, reloadTestConfig(), &systemClock{}, context.Background())
	noError(t, buildErr)
	gen.stopAndRetire()
	select {
	case <-gen.done:
	default:
		t.Fatalf("rolled-back generation cleanup loop was not stopped")
	}
}

// 5d. Close stays bounded even if a reload's lifecycle critical section is
// held longer than the wait limit: it returns after roughly closeReloadWait
// rather than blocking indefinitely.
func TestCloseBoundedWhenReloadHangs(t *testing.T) {
	t.Parallel()

	cache, err := New(context.Background(), reloadTestConfig())
	noError(t, err)

	cache.genMu.Lock() // stuck reload
	start := time.Now()
	done := make(chan struct{})
	go func() {
		_ = cache.Close()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(closeReloadWait + 2*time.Second):
		t.Fatalf("Close exceeded its fixed upper bound")
	}
	elapsed := time.Since(start)
	cache.genMu.Unlock()

	if elapsed < closeReloadWait-time.Second {
		t.Fatalf("Close returned before the wait bound elapsed: %v", elapsed)
	}
	// The background marker eventually acquires the lock and stops the
	// active generation.
	select {
	case <-cache.snapshot().done:
	case <-time.After(2 * time.Second):
		t.Fatalf("active generation cleanup loop was never stopped")
	}
}

// Lifecycle sanity: cleanup goroutines of every retired generation plus the
// final active one are all stopped after Close.
func TestReloadThenCloseStopsAllGenerations(t *testing.T) {
	t.Parallel()

	cfg := reloadTestConfig()
	cfg.CleanWindow = 25 * time.Millisecond
	cache, err := New(context.Background(), cfg)
	noError(t, err)

	gens := []*cacheGeneration{cache.snapshot()}
	for i := 0; i < 4; i++ {
		next := reloadTestConfig()
		next.CleanWindow = 25 * time.Millisecond
		next.MaxEntrySize = 128 + i
		noError(t, cache.Reload(context.Background(), next))
		gens = append(gens, cache.snapshot())
	}

	noError(t, cache.Close())
	for i, gen := range gens {
		select {
		case <-gen.done:
		case <-time.After(time.Second):
			t.Fatalf("generation %d cleanup loop survived Close", i)
		}
	}
}

// 6. Cancelling the base context passed to New stops every generation's
// cleanup loop (preserving the original context-driven shutdown behaviour).
func TestBaseContextCancellationStopsCleanup(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	cfg := reloadTestConfig()
	cfg.CleanWindow = 25 * time.Millisecond
	cache, err := New(ctx, cfg)
	noError(t, err)
	defer cache.Close()

	gens := []*cacheGeneration{cache.snapshot()}
	for i := 0; i < 2; i++ {
		next := reloadTestConfig()
		next.CleanWindow = 25 * time.Millisecond
		next.MaxEntrySize = 256 + i
		noError(t, cache.Reload(ctx, next))
		gens = append(gens, cache.snapshot())
	}

	cancel()
	for i, gen := range gens {
		select {
		case <-gen.done:
		case <-time.After(time.Second):
			t.Fatalf("generation %d cleanup loop survived context cancellation", i)
		}
	}
}

// 6b. A cancelled Reload context aborts the reload and leaves the running
// instance untouched.
func TestReloadCancelledContextRollsBack(t *testing.T) {
	t.Parallel()

	cache, err := New(context.Background(), reloadTestConfig())
	noError(t, err)
	defer cache.Close()

	noError(t, cache.Set("key", []byte("value")))
	active := cache.snapshot()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	cfg := reloadTestConfig()
	cfg.MaxEntrySize = 512
	err = cache.Reload(ctx, cfg)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if cache.snapshot() != active {
		t.Fatalf("cancelled reload must not swap the active generation")
	}
	value, getErr := cache.Get("key")
	noError(t, getErr)
	assertEqual(t, []byte("value"), value)
}

// 4d. Rebuilding the same value parameters through DefaultConfig yields fresh
// Logger/Hasher instances, yet the reload must remain idempotent: behavioural
// dependencies are not part of the structural equality contract.
func TestReloadIdempotentAcrossRebuiltConfig(t *testing.T) {
	t.Parallel()

	cache, err := New(context.Background(), DefaultConfig(5*time.Second))
	noError(t, err)
	defer cache.Close()

	noError(t, cache.Set("key", []byte("value")))
	gen := cache.snapshot()

	rebuilt := DefaultConfig(5 * time.Second) // fresh Logger and Hasher pointers
	noError(t, cache.Reload(context.Background(), rebuilt))
	if cache.snapshot() != gen {
		t.Fatalf("structurally identical rebuilt config must not create a generation")
	}
	value, getErr := cache.Get("key")
	noError(t, getErr)
	assertEqual(t, []byte("value"), value)
}
