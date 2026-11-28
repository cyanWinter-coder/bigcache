package main

import (
	"context"
	"errors"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
)

// ErrServerClosing is returned when a request reaches the cache after the
// server has started shutting down. Such requests must never touch the cache.
var ErrServerClosing = errors.New("server is shutting down")

// statusClientClosedRequest is the conventional (nginx) code for "the client
// closed the request before the server could respond". It is not in the
// standard library because 499 is not an RFC status code.
const statusClientClosedRequest = 499

// stripeCount is the fixed number of key stripes used to serialise writes to
// the same key. It is bounded so memory usage never grows with key count.
const stripeCount = 64

// requestLifecycle coordinates the full lifecycle of cache requests:
//   - a bounded semaphore caps the number of in-flight operations,
//   - a closing gate makes late requests fail fast without touching the cache,
//   - per-key FIFO ticket locks serialise writes to the same key in arrival
//     order,
//   - every blocking point is select-able on both the request context and the
//     shutdown signal, so a disconnected client or a closing server cancels
//     writes that have not started yet.
type requestLifecycle struct {
	// sem bounds the number of operations that may be in flight at once.
	sem chan struct{}
	// inFlight tracks every admitted request, including ones waiting for a
	// semaphore slot, so shutdown can drain them.
	inFlight sync.WaitGroup

	// closeCtx is cancelled once shutdown begins.
	closeCtx context.Context
	cancel   context.CancelFunc
	closing  atomic.Bool
	closeMu  sync.Once

	stripes [stripeCount]keyStripe
}

// keyStripe is a FIFO ticket lock. Tickets are handed out in the order lock
// requests arrive and granted in that same order, so concurrent writes to one
// key always have a deterministic outcome. A queued waiter can abandon its
// ticket when its context is cancelled.
type keyStripe struct {
	mu      sync.Mutex
	serving uint64 // ticket currently holding the lock
	next    uint64 // next ticket to issue
	waiters map[uint64]chan struct{}
}

func newKeyStripe() keyStripe {
	return keyStripe{waiters: make(map[uint64]chan struct{})}
}

func newRequestLifecycle(maxInFlight int) *requestLifecycle {
	if maxInFlight < 1 {
		maxInFlight = 1
	}
	ctx, cancel := context.WithCancel(context.Background())
	l := &requestLifecycle{
		sem:      make(chan struct{}, maxInFlight),
		closeCtx: ctx,
		cancel:   cancel,
	}
	for i := range l.stripes {
		l.stripes[i] = newKeyStripe()
	}
	return l
}

// markClosing flips the shutdown gate exactly once. After it returns, begin
// rejects every new request and all blocked lock/semaphore waiters wake up.
func (l *requestLifecycle) markClosing() {
	l.closeMu.Do(func() {
		l.closing.Store(true)
		l.cancel()
	})
}

func (l *requestLifecycle) isClosing() bool {
	return l.closing.Load()
}

// begin admits a request into the in-flight set. It fails with ErrServerClosing
// once shutdown has started, or with the request context's error when the
// client disconnects while waiting for a semaphore slot.
func (l *requestLifecycle) begin(ctx context.Context) (func(), error) {
	if l.isClosing() {
		return nil, ErrServerClosing
	}

	l.inFlight.Add(1)
	select {
	case l.sem <- struct{}{}:
	case <-ctx.Done():
		l.inFlight.Done()
		return nil, ctx.Err()
	case <-l.closeCtx.Done():
		l.inFlight.Done()
		return nil, ErrServerClosing
	}

	// Shutdown may have started while we were waiting for a slot.
	if l.isClosing() {
		<-l.sem
		l.inFlight.Done()
		return nil, ErrServerClosing
	}

	return l.end, nil
}

func (l *requestLifecycle) end() {
	<-l.sem
	l.inFlight.Done()
}

// await waits for all admitted in-flight operations to finish, bounded by ctx.
// It returns the context error (e.g. context.DeadlineExceeded) on timeout so
// callers can report an explicit shutdown error.
func (l *requestLifecycle) await(ctx context.Context) error {
	drained := make(chan struct{})
	go func() {
		l.inFlight.Wait()
		close(drained)
	}()
	select {
	case <-drained:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// lockKey serialises writes to one key in FIFO arrival order. The lock is
// cancellable: if the client disconnects or the server starts closing while
// the write is queued behind another operation on the same key, the write
// never starts.
func (l *requestLifecycle) lockKey(ctx context.Context, key string) (func(), error) {
	return l.stripes[keyStripeIndex(key)].lock(ctx, l.closeCtx)
}

// lockAll acquires every stripe, used by the global clear operation so it can
// never race a per-key write. Locks are taken in index order to avoid
// deadlocks; partially acquired locks are released on failure.
func (l *requestLifecycle) lockAll(ctx context.Context) (func(), error) {
	acquired := 0
	for i := range l.stripes {
		if _, err := l.stripes[i].lock(ctx, l.closeCtx); err != nil {
			for j := 0; j < acquired; j++ {
				l.stripes[j].unlock()
			}
			return nil, err
		}
		acquired++
	}
	return func() {
		for i := range l.stripes {
			l.stripes[i].unlock()
		}
	}, nil
}

// lock issues a ticket and waits, in ticket order, for it to be served. It
// returns early on context cancellation or shutdown without starting the
// protected operation.
func (s *keyStripe) lock(ctx, closeCtx context.Context) (func(), error) {
	// Fast-fail before issuing a ticket when the request or the server is
	// already done; otherwise an idle lock would be granted regardless.
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case <-closeCtx.Done():
		return nil, ErrServerClosing
	default:
	}

	s.mu.Lock()
	ticket := s.next
	s.next++
	if ticket == s.serving {
		s.mu.Unlock()
		return s.unlock, nil
	}
	// Buffered so the holder's unlock never blocks on a waiter that gave up.
	ch := make(chan struct{}, 1)
	s.waiters[ticket] = ch
	s.mu.Unlock()

	select {
	case <-ch:
		return s.unlock, nil
	case <-ctx.Done():
		return nil, s.abandon(ticket, ctx.Err())
	case <-closeCtx.Done():
		return nil, s.abandon(ticket, ErrServerClosing)
	}
}

// abandon removes a queued ticket. If the ticket was served at the same moment
// the wait was aborted, the lock is released immediately so the protected
// operation still never runs; the caller's cancellation error is preserved.
func (s *keyStripe) abandon(ticket uint64, err error) error {
	s.mu.Lock()
	if _, queued := s.waiters[ticket]; queued {
		// Still waiting for our turn: drop the ticket; unlock's skip loop
		// will pass over it when the current holder releases.
		delete(s.waiters, ticket)
		s.mu.Unlock()
		return err
	}
	served := s.serving == ticket
	s.mu.Unlock()
	if served {
		// Our turn was granted concurrently; hand the lock straight on so
		// the next ticket is not blocked.
		s.unlock()
	}
	return err
}

// unlock releases the current ticket. Tickets whose waiters abandoned their
// turn are skipped in order, so the next live waiter is woken directly.
func (s *keyStripe) unlock() {
	s.mu.Lock()
	s.serving++
	for s.serving < s.next {
		ch, ok := s.waiters[s.serving]
		if !ok {
			// This ticket was abandoned while queued; skip it.
			s.serving++
			continue
		}
		delete(s.waiters, s.serving)
		s.mu.Unlock()
		ch <- struct{}{}
		return
	}
	s.mu.Unlock()
}

// queued reports how many operations are currently waiting for this stripe.
func (s *keyStripe) queued() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.waiters)
}

// queuedOnKey reports the number of operations queued on a key's stripe.
func (l *requestLifecycle) queuedOnKey(key string) int {
	return l.stripes[keyStripeIndex(key)].queued()
}

// keyStripeIndex maps a key to a stripe with an allocation-free FNV-1a hash.
func keyStripeIndex(key string) uint32 {
	const (
		offset32 = 2166136261
		prime32  = 16777619
	)
	h := uint32(offset32)
	for i := 0; i < len(key); i++ {
		h ^= uint32(key[i])
		h *= prime32
	}
	return h % stripeCount
}

// writeLifecycleError maps lifecycle failures onto HTTP responses. Normal
// endpoint responses are untouched; these status codes only appear on the new
// cancellation/shutdown paths.
func writeLifecycleError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrServerClosing):
		http.Error(w, ErrServerClosing.Error(), http.StatusServiceUnavailable)
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		// The client is gone, so the status is best-effort; 499 mirrors the
		// conventional "client closed request" semantics.
		w.WriteHeader(statusClientClosedRequest)
	default:
		w.WriteHeader(http.StatusInternalServerError)
	}
}

// isRequestGone reports whether the request context has already been cancelled
// or timed out, i.e. the client is no longer waiting for a response.
func isRequestGone(ctx context.Context) bool {
	return errors.Is(ctx.Err(), context.Canceled) || errors.Is(ctx.Err(), context.DeadlineExceeded)
}

// readBody reads the full request body while remaining sensitive to the request
// being cancelled. A plain io.ReadAll keeps blocking on an open but stalled
// connection; racing the read against ctx.Done lets a mid-upload disconnect end
// the read promptly so the write is skipped.
func readBody(r *http.Request) ([]byte, error) {
	ctx := r.Context()
	type result struct {
		data []byte
		err  error
	}
	read := make(chan result, 1)
	go func() {
		data, err := io.ReadAll(r.Body)
		read <- result{data, err}
	}()
	select {
	case res := <-read:
		// A read completing at the same instant the context is cancelled
		// leaves both channels ready; select may pick either. Re-check the
		// context so an abandoned request is never treated as a successful read.
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return res.data, res.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
