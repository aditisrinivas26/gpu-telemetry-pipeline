package main

import (
	"context"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"gputelemetry/internal/apiserver"
	"gputelemetry/internal/store"
)

type recordingCloser struct {
	closed   atomic.Bool
	inFlight *atomic.Int64
	sawBusy  atomic.Bool
}

func (c *recordingCloser) Close() error {
	if c.inFlight != nil && c.inFlight.Load() != 0 {
		c.sawBusy.Store(true)
	}
	c.closed.Store(true)
	return nil
}

// TestServeDrainsInFlightRequestsBeforeClosingStore is the regression test
// for main() returning as soon as ListenAndServe returned
// http.ErrServerClosed - i.e. the moment Shutdown *started* - which let the
// process exit while requests were still in flight and before the WAL was
// closed. serve must: flip readiness first, keep serving through the drain
// delay, let the in-flight request finish, and only then close the store.
func TestServeDrainsInFlightRequestsBeforeClosingStore(t *testing.T) {
	var inFlight atomic.Int64
	started := make(chan struct{})
	mux := http.NewServeMux()
	mux.HandleFunc("/slow", func(w http.ResponseWriter, r *http.Request) {
		inFlight.Add(1)
		defer inFlight.Add(-1)
		close(started)
		time.Sleep(300 * time.Millisecond)
		_, _ = io.WriteString(w, "done")
	})
	mux.HandleFunc("/fast", func(w http.ResponseWriter, r *http.Request) { _, _ = io.WriteString(w, "ok") })

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	base := "http://" + ln.Addr().String()
	closer := &recordingCloser{inFlight: &inFlight}
	var draining atomic.Bool

	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() {
		served <- serve(ctx, &http.Server{Handler: mux}, ln, closer, func() { draining.Store(true) }, 150*time.Millisecond, 5*time.Second)
	}()

	slowResp := make(chan string, 1)
	go func() {
		resp, err := http.Get(base + "/slow")
		if err != nil {
			slowResp <- "error: " + err.Error()
			return
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		slowResp <- string(b)
	}()
	<-started
	cancel() // SIGTERM while /slow is in flight

	time.Sleep(50 * time.Millisecond)
	if !draining.Load() {
		t.Fatal("readiness not flipped at the start of shutdown")
	}
	// Still inside the drain delay: new requests must be served, not refused.
	resp, err := http.Get(base + "/fast")
	if err != nil {
		t.Fatalf("request during drain delay refused: %v", err)
	}
	resp.Body.Close()

	if got := <-slowResp; got != "done" {
		t.Fatalf("in-flight request not completed: %q", got)
	}
	select {
	case err := <-served:
		if err != nil {
			t.Fatalf("serve: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("serve did not return")
	}
	if !closer.closed.Load() {
		t.Fatal("store not closed")
	}
	if closer.sawBusy.Load() {
		t.Fatal("store closed while a request was still in flight")
	}
}

// TestServeClosesWALOnShutdown runs the real buildServer with a WAL and
// checks that after serve returns, everything ingested before shutdown is
// replayable - i.e. the WAL was flushed and closed, not cut off.
func TestServeClosesWALOnShutdown(t *testing.T) {
	walPath := filepath.Join(t.TempDir(), "api.wal")
	var draining atomic.Bool
	srv, closer, err := buildServer(":0", store.DefaultMaxSamplesPerGPU, walPath, "", time.Hour,
		apiserver.WithReadiness(func() bool { return !draining.Load() }))
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() { served <- serve(ctx, srv, ln, closer, func() { draining.Store(true) }, 0, 5*time.Second) }()

	w := store.NewHTTPWriter("http://"+ln.Addr().String(), time.Second)
	ts := time.Date(2026, 12, 16, 0, 0, 0, 0, time.UTC)
	batch := make([]store.Entry, 20)
	for i := range batch {
		batch[i] = store.Entry{UUID: "gpu-s", MetricName: "m", Timestamp: ts.Add(time.Duration(i) * time.Second), Value: float64(i)}
	}
	if err := w.PutBatch(context.Background(), batch); err != nil {
		t.Fatal(err)
	}
	cancel()
	if err := <-served; err != nil {
		t.Fatal(err)
	}

	ps, replayed, err := store.NewPersistentStore(walPath)
	if err != nil {
		t.Fatal(err)
	}
	defer ps.Close()
	if replayed != 20 {
		t.Fatalf("replayed %d entries after graceful shutdown, want 20", replayed)
	}
}

func TestSplitList(t *testing.T) {
	got := splitList(" a, ,b,c ,")
	if len(got) != 3 || got[0] != "a" || got[1] != "b" || got[2] != "c" {
		t.Fatalf("splitList = %q", got)
	}
	if splitList("") != nil {
		t.Fatal("empty input should give nil")
	}
}
