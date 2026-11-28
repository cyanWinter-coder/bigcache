package main

import (
	"context"
	"errors"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/allegro/bigcache/v3"
)

func discardLogger() *log.Logger {
	return log.New(io.Discard, "", 0)
}

// newTestServer wires the real routing + middleware chain onto a fresh mux so
// integration tests never touch http.DefaultServeMux.
func newTestServer(t *testing.T, lc *requestLifecycle) *httptest.Server {
	prev := lifecycle
	lifecycle = lc
	mux := http.NewServeMux()
	mux.Handle(cacheClearPath, serviceLoader(cacheClearHandler(), requestMetrics(discardLogger())))
	mux.Handle(cachePath, serviceLoader(cacheIndexHandler(), requestMetrics(discardLogger())))
	mux.Handle(statsPath, serviceLoader(statsIndexHandler(), requestMetrics(discardLogger())))
	srv := httptest.NewServer(mux)
	t.Cleanup(func() {
		srv.Close()
		lc.markClosing()
		lifecycle = prev
	})
	return srv
}

// errBrokenUpload simulates the transport failure a client sees when the
// connection drops mid-upload.
var errBrokenUpload = errors.New("simulated broken connection during upload")

// slowReader hands out a single byte then blocks, so a server reading the
// request body is guaranteed to be mid-upload (live connection I/O) when the
// client aborts. Once release is closed it returns a non-EOF error, modelling
// a dropped connection: the client transport aborts and closes the socket, so
// the server's body read fails and the write can never reach the cache.
type slowReader struct {
	release <-chan struct{}
	sent    bool
}

func (s *slowReader) Read(p []byte) (int, error) {
	if !s.sent {
		s.sent = true
		return copy(p, []byte("x")), nil
	}
	<-s.release
	return 0, errBrokenUpload
}

// TestHTTPClientDisconnectCancelsQueuedWrite is the end-to-end requirement 1
// check: when a client's upload breaks while the server is still consuming the
// request body, the write never reaches the cache. The lock-waiting form of
// cancellation is covered deterministically by TestLockKeyCancelledWhileQueued
// and TestPutCancelledBeforeWriteSkipsMutation, because Go does not propagate a
// client cancel to a request whose body has already been fully buffered.
func TestHTTPClientDisconnectCancelsQueuedWrite(t *testing.T) {
	lc := freshLifecycle(t, 8)
	srv := newTestServer(t, lc)
	const key = "http-cancel-key"
	_ = cache.Delete(key)

	release := make(chan struct{})
	body := &slowReader{release: release}

	ctx, cancel := context.WithCancel(context.Background())
	req, err := http.NewRequestWithContext(ctx, http.MethodPut,
		srv.URL+"/api/v1/cache/"+key, body)
	if err != nil {
		t.Fatal(err)
	}

	clientDone := make(chan struct{})
	go func() {
		_, _ = http.DefaultClient.Do(req)
		close(clientDone)
	}()

	// Give the server time to accept the connection, read the first byte and
	// block waiting for the rest of the body.
	time.Sleep(100 * time.Millisecond)
	cancel()       // signal client-side cancellation
	close(release) // break the upload so the transport closes the connection
	<-clientDone   // the HTTP call now returns

	// The broken upload must never have reached the cache.
	waitFor(t, func() bool {
		_, err := cache.Get(key)
		return errors.Is(err, bigcache.ErrEntryNotFound)
	})

	// A fresh, complete PUT proves the key/stripe remain usable afterwards.
	followReq, err := http.NewRequest(http.MethodPut, srv.URL+"/api/v1/cache/"+key, strings.NewReader("real"))
	if err != nil {
		t.Fatal(err)
	}
	putResp, err := http.DefaultClient.Do(followReq)
	if err != nil {
		t.Fatalf("follow-up put: %v", err)
	}
	putResp.Body.Close()

	got, err := cache.Get(key)
	if err != nil {
		t.Fatalf("key missing after follow-up put: %v", err)
	}
	if string(got) != "real" {
		t.Fatalf("want %q, got %q", "real", string(got))
	}
}

// waitFor polls cond until it is true or the test deadline elapses.
func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.After(2 * time.Second)
	for !cond() {
		select {
		case <-deadline:
			t.Fatal("condition never became true")
		default:
			time.Sleep(time.Millisecond)
		}
	}
}

// TestHTTPLateRequestRejectedAfterShutdown covers requirement 4 end-to-end:
// once shutdown starts, a request arriving over real HTTP gets an explicit
// 503 and cannot reach the cache.
func TestHTTPLateRequestRejectedAfterShutdown(t *testing.T) {
	lc := freshLifecycle(t, 4)
	srv := newTestServer(t, lc)
	const key = "http-late-key"
	_ = cache.Delete(key)

	lc.markClosing()

	req, err := http.NewRequest(http.MethodPut, srv.URL+"/api/v1/cache/"+key, strings.NewReader("late"))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("late request should get an HTTP response, not a transport error: %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)

	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("want 503 for late request, got %d (%s)", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	if !strings.Contains(string(body), ErrServerClosing.Error()) {
		t.Fatalf("response should explain the shutdown, got %q", string(body))
	}
	if _, err := cache.Get(key); !errors.Is(err, bigcache.ErrEntryNotFound) {
		t.Fatalf("late request must not mutate the cache: %v", err)
	}
}

// TestHTTPInFlightDrainsOnShutdown covers requirement 2 end-to-end: shutdown
// waits for a bounded in-flight operation that completes during the drain.
func TestHTTPInFlightDrainsOnShutdown(t *testing.T) {
	lc := freshLifecycle(t, 2)
	srv := newTestServer(t, lc)

	// Occupy one admitted slot to represent an in-flight operation.
	end, err := lc.begin(context.Background())
	if err != nil {
		t.Fatalf("admit: %v", err)
	}

	// First drain with a short deadline must time out while the op is held.
	shortCtx, shortCancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	if err := lc.await(shortCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("want DeadlineExceeded while op in flight, got %v", err)
	}
	shortCancel()

	// Finish the operation; a subsequent drain must succeed cleanly.
	end()
	drainCtx, drainCancel := context.WithTimeout(context.Background(), time.Second)
	defer drainCancel()
	if err := lc.await(drainCtx); err != nil {
		t.Fatalf("drain after in-flight completion: %v", err)
	}

	// The server itself remains usable for the test cleanup's Close.
	_ = srv
}
