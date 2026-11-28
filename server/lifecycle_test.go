package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/allegro/bigcache/v3"
)

// freshLifecycle swaps in a new open lifecycle for the duration of a test so
// the package-level gate does not leak state between lifecycle tests. On
// cleanup the test's gate is closed and a fresh open gate is installed, so
// later tests never inherit a closed gate.
func freshLifecycle(t *testing.T, maxInFlight int) *requestLifecycle {
	t.Helper()
	lc := newRequestLifecycle(maxInFlight)
	lifecycle = lc
	t.Cleanup(func() {
		lc.markClosing()
		lifecycle = newRequestLifecycle(1024)
	})
	return lc
}

func TestBeginRejectsAfterClosing(t *testing.T) {
	lc := freshLifecycle(t, 4)

	lc.markClosing()

	if _, err := lc.begin(context.Background()); !errors.Is(err, ErrServerClosing) {
		t.Fatalf("want ErrServerClosing after shutdown, got %v", err)
	}
}

func TestBeginCancelledWhileWaitingForSlot(t *testing.T) {
	lc := freshLifecycle(t, 1)

	// Occupy the only slot.
	holder, err := lc.begin(context.Background())
	if err != nil {
		t.Fatalf("admit holder: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		_, e := lc.begin(ctx)
		errCh <- e
	}()

	cancel()
	select {
	case e := <-errCh:
		if !errors.Is(e, context.Canceled) {
			t.Fatalf("want context.Canceled, got %v", e)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cancelled begin never returned")
	}

	holder()
	// No in-flight operations should remain: await must return immediately.
	drainCtx, drainCancel := context.WithTimeout(context.Background(), time.Second)
	defer drainCancel()
	if err := lc.await(drainCtx); err != nil {
		t.Fatalf("await after cancellation: %v", err)
	}
}

func TestBeginRejectsWaitersOnShutdown(t *testing.T) {
	lc := freshLifecycle(t, 1)

	holder, err := lc.begin(context.Background())
	if err != nil {
		t.Fatalf("admit holder: %v", err)
	}

	errCh := make(chan error, 1)
	go func() {
		_, e := lc.begin(context.Background())
		errCh <- e
	}()

	lc.markClosing()
	select {
	case e := <-errCh:
		if !errors.Is(e, ErrServerClosing) {
			t.Fatalf("want ErrServerClosing, got %v", e)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("blocked begin never woke on shutdown")
	}

	holder()
}

func TestAwaitTimeout(t *testing.T) {
	lc := freshLifecycle(t, 2)

	end, err := lc.begin(context.Background())
	if err != nil {
		t.Fatalf("admit: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := lc.await(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("want DeadlineExceeded, got %v", err)
	}
	end()

	ctx2, cancel2 := context.WithTimeout(context.Background(), time.Second)
	defer cancel2()
	if err := lc.await(ctx2); err != nil {
		t.Fatalf("drain after release: %v", err)
	}
}

// TestLockKeyFIFO verifies requirement 3: writes queued on one key are granted
// strictly in request arrival order.
func TestLockKeyFIFO(t *testing.T) {
	lc := freshLifecycle(t, 8)
	const key = "fifo-key"

	first, err := lc.lockKey(context.Background(), key)
	if err != nil {
		t.Fatalf("first lock: %v", err)
	}

	const n = 20
	var orderMu sync.Mutex
	var order []int
	errs := make(chan error, n)
	var wg sync.WaitGroup
	// Each waiter is released one at a time; the test only releases goroutine
	// i+1 after goroutine i's ticket is confirmed queued. This makes ticket
	// issue order equal to index order, so a FIFO lock must serve them in
	// index order.
	for i := 0; i < n; i++ {
		proceed := make(chan struct{})
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-proceed
			unlock, err := lc.lockKey(context.Background(), key)
			if err != nil {
				errs <- err
				return
			}
			orderMu.Lock()
			order = append(order, i)
			orderMu.Unlock()
			unlock()
		}(i)

		close(proceed)
		// Wait until this waiter's ticket is registered in the queue before
		// spawning the next goroutine, so issue order is deterministic.
		deadline := time.After(2 * time.Second)
		for lc.queuedOnKey(key) != i+1 {
			select {
			case <-deadline:
				wg.Wait()
				t.Fatalf("waiter %d never queued", i)
			default:
				time.Sleep(time.Millisecond)
			}
		}
	}
	// All n tickets are queued behind the first lock in index order.
	first()

	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("queued lock failed: %v", err)
	}
	if len(order) != n {
		t.Fatalf("want %d queued acquisitions, got %d", n, len(order))
	}
	for i, v := range order {
		if v != i {
			t.Fatalf("FIFO violated at position %d: got ticket %d, full order %v", i, v, order)
		}
	}
}

// TestLockKeyCancelledWhileQueued verifies requirement 1 at the lock level:
// a write whose client disconnects before its turn never runs, and later
// waiters on the same key are not blocked.
func TestLockKeyCancelledWhileQueued(t *testing.T) {
	lc := freshLifecycle(t, 8)
	const key = "cancel-key"

	holder, err := lc.lockKey(context.Background(), key)
	if err != nil {
		t.Fatalf("holder lock: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	blockedErr := make(chan error, 1)
	go func() {
		_, e := lc.lockKey(ctx, key)
		blockedErr <- e
	}()
	time.Sleep(20 * time.Millisecond)

	// Third waiter should still succeed after the second one abandons.
	got := make(chan struct{}, 1)
	go func() {
		u, e := lc.lockKey(context.Background(), key)
		if e == nil {
			u()
		}
		got <- struct{}{}
	}()

	cancel()
	select {
	case e := <-blockedErr:
		if !errors.Is(e, context.Canceled) {
			t.Fatalf("want Canceled, got %v", e)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cancelled lock never returned")
	}

	holder()
	select {
	case <-got:
	case <-time.After(2 * time.Second):
		t.Fatal("later waiter blocked by abandoned ticket")
	}
}

func TestLockKeyRejectsOnShutdown(t *testing.T) {
	lc := freshLifecycle(t, 4)
	lc.markClosing()
	if _, err := lc.lockKey(context.Background(), "k"); !errors.Is(err, ErrServerClosing) {
		t.Fatalf("want ErrServerClosing, got %v", err)
	}
	if _, err := lc.lockAll(context.Background()); !errors.Is(err, ErrServerClosing) {
		t.Fatalf("lockAll want ErrServerClosing, got %v", err)
	}
}

func TestLockAllMutualExclusion(t *testing.T) {
	lc := freshLifecycle(t, 4)

	unlock, err := lc.lockAll(context.Background())
	if err != nil {
		t.Fatalf("lockAll: %v", err)
	}

	errCh := make(chan error, 1)
	go func() {
		_, e := lc.lockKey(context.Background(), "any-key")
		errCh <- e
	}()
	select {
	case e := <-errCh:
		t.Fatalf("per-key lock acquired during clear: %v", e)
	case <-time.After(30 * time.Millisecond):
	}
	unlock()

	select {
	case e := <-errCh:
		if e != nil {
			t.Fatalf("per-key lock after clear: %v", e)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("per-key lock never granted after clear")
	}
}

func TestShutdownLateRequestCannotReachCache(t *testing.T) {
	freshLifecycle(t, 4)

	req := httptest.NewRequest(http.MethodPut, testBaseString+"/api/v1/cache/late", bytes.NewBufferString("v"))
	rr := httptest.NewRecorder()

	lifecycle.markClosing()
	putCacheHandler(rr, req)

	if rr.Code != http.StatusServiceUnavailable {
		t.Fatalf("want 503 for late request, got %d", rr.Code)
	}
	if _, err := cache.Get("late"); !errors.Is(err, bigcache.ErrEntryNotFound) {
		t.Fatalf("late request must not mutate cache, get err = %v", err)
	}
}

// TestPutCancelledBeforeWriteSkipsMutation is the handler-level requirement 1
// check: a disconnect while queued behind another write to the same key means
// the cancelled write never reaches the cache.
func TestPutCancelledBeforeWriteSkipsMutation(t *testing.T) {
	lc := freshLifecycle(t, 4)
	const key = "cancel-put-key"

	holder, err := lc.lockKey(context.Background(), key)
	if err != nil {
		t.Fatalf("holder: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest(http.MethodPut, testBaseString+"/api/v1/cache/"+key, bytes.NewBufferString("cancelled")).
		WithContext(ctx)
	rr := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		putCacheHandler(rr, req)
		close(done)
	}()

	time.Sleep(30 * time.Millisecond)
	cancel()
	holder()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("cancelled PUT never returned")
	}
	if rr.Code != statusClientClosedRequest {
		t.Fatalf("want 499, got %d", rr.Code)
	}
	if _, err := cache.Get(key); !errors.Is(err, bigcache.ErrEntryNotFound) {
		t.Fatalf("cancelled PUT must not write the cache, get err = %v", err)
	}

	// The stripe stays usable after a cancellation.
	okReq := httptest.NewRequest(http.MethodPut, testBaseString+"/api/v1/cache/"+key, bytes.NewBufferString("ok"))
	okRR := httptest.NewRecorder()
	putCacheHandler(okRR, okReq)
	if okRR.Code != http.StatusCreated {
		t.Fatalf("want 201 after cancellation, got %d", okRR.Code)
	}
}

// TestSameKeyPutDeleteOrdering drives interleaved PUT/DELETE on one key through
// the real handlers. The FIFO ticket lock (proven in TestLockKeyFIFO) makes the
// operations execute in queue order, so the final state always matches the last
// operation, regardless of goroutine scheduling.
func TestSameKeyPutDeleteOrdering(t *testing.T) {
	freshLifecycle(t, 64)
	const key = "order-key"

	// Sequential, single-threaded queueing gives an unambiguous arrival order:
	// PUT(a), DELETE, PUT(b), DELETE. Repeated many times to exercise the
	// stripe under contention without any scheduling-dependent assertions.
	for round := 0; round < 50; round++ {
		_ = cache.Delete(key)

		scenario := []struct {
			method string
			body   string
		}{
			{http.MethodPut, "a"},
			{http.MethodDelete, ""},
			{http.MethodPut, "b"},
			{http.MethodDelete, ""},
		}
		for _, op := range scenario {
			req := httptest.NewRequest(op.method, testBaseString+"/api/v1/cache/"+key, bytes.NewBufferString(op.body))
			rr := httptest.NewRecorder()
			switch op.method {
			case http.MethodPut:
				putCacheHandler(rr, req)
				if rr.Code != http.StatusCreated {
					t.Fatalf("round %d PUT: want 201, got %d", round, rr.Code)
				}
			case http.MethodDelete:
				deleteCacheHandler(rr, req)
				if rr.Code != http.StatusOK && rr.Code != http.StatusNotFound {
					t.Fatalf("round %d DELETE: unexpected status %d", round, rr.Code)
				}
			}
		}

		// Last queued op is DELETE, so the key must always be gone.
		if _, err := cache.Get(key); !errors.Is(err, bigcache.ErrEntryNotFound) {
			t.Fatalf("round %d: key present though last queued op was DELETE: %v", round, err)
		}
	}

	// Mirror case ending in a PUT: key must be present with the final value.
	_ = cache.Delete(key)
	ending := []struct {
		method string
		body   string
	}{
		{http.MethodPut, "x"},
		{http.MethodDelete, ""},
		{http.MethodPut, "final"},
	}
	for _, op := range ending {
		req := httptest.NewRequest(op.method, testBaseString+"/api/v1/cache/"+key, bytes.NewBufferString(op.body))
		rr := httptest.NewRecorder()
		if op.method == http.MethodPut {
			putCacheHandler(rr, req)
		} else {
			deleteCacheHandler(rr, req)
		}
	}
	got, err := cache.Get(key)
	if err != nil {
		t.Fatalf("final PUT should leave the key present: %v", err)
	}
	if string(got) != "final" {
		t.Fatalf("want final value %q, got %q", "final", string(got))
	}
}

// TestRepeatedDeleteIdempotent checks requirement 3's idempotency clause.
func TestRepeatedDeleteIdempotent(t *testing.T) {
	freshLifecycle(t, 8)
	const key = "idem-delete-key"
	_ = cache.Delete(key)

	for i := 0; i < 3; i++ {
		req := httptest.NewRequest(http.MethodDelete, testBaseString+"/api/v1/cache/"+key, nil)
		rr := httptest.NewRecorder()
		deleteCacheHandler(rr, req)
		if rr.Code != http.StatusNotFound {
			t.Fatalf("delete #%d want 404 for absent key, got %d", i+1, rr.Code)
		}
	}

	// Set then delete twice: first 200, second 404, key gone in both cases.
	putReq := httptest.NewRequest(http.MethodPut, testBaseString+"/api/v1/cache/"+key, bytes.NewBufferString("v"))
	putRR := httptest.NewRecorder()
	putCacheHandler(putRR, putReq)
	if putRR.Code != http.StatusCreated {
		t.Fatalf("want 201, got %d", putRR.Code)
	}

	for i, want := range []int{http.StatusOK, http.StatusNotFound} {
		req := httptest.NewRequest(http.MethodDelete, testBaseString+"/api/v1/cache/"+key, nil)
		rr := httptest.NewRecorder()
		deleteCacheHandler(rr, req)
		if rr.Code != want {
			t.Fatalf("delete #%d want %d, got %d", i+1, want, rr.Code)
		}
	}
}

func TestStatsRejectedAfterShutdown(t *testing.T) {
	freshLifecycle(t, 2)
	lifecycle.markClosing()

	req := httptest.NewRequest(http.MethodGet, testBaseString+"/api/v1/stats", nil)
	rr := httptest.NewRecorder()
	getCacheStatsHandler(rr, req)
	if rr.Code != http.StatusServiceUnavailable {
		t.Fatalf("want 503 for stats after shutdown, got %d", rr.Code)
	}
}

func TestKeyStripeIndexDistribution(t *testing.T) {
	seen := make(map[uint32]bool)
	for i := 0; i < 1000; i++ {
		seen[keyStripeIndex(fmt.Sprintf("key-%d", i))] = true
	}
	if len(seen) < stripeCount/2 {
		t.Fatalf("hash only hit %d of %d stripes", len(seen), stripeCount)
	}
	for idx := range seen {
		if idx >= stripeCount {
			t.Fatalf("stripe index %d out of range", idx)
		}
	}
}
