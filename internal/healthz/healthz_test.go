package healthz

import (
	"net/http"
	"runtime"
	"testing"
	"time"
)

func TestStartDisabledWhenAddrEmpty(t *testing.T) {
	s, err := Start("")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if s != nil {
		t.Fatalf("want nil server when addr is empty, got %+v", s)
	}
	// Must be safe to call unconditionally even when disabled.
	s.SetReady(true)
	if err := s.Close(); err != nil {
		t.Fatalf("Close on nil server: %v", err)
	}
}

func TestHealthzReflectsReadiness(t *testing.T) {
	s, err := Start("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer s.Close()

	get := func() int {
		resp, err := http.Get("http://" + s.Addr() + "/healthz")
		if err != nil {
			t.Fatalf("GET /healthz: %v", err)
		}
		defer resp.Body.Close()
		return resp.StatusCode
	}

	if code := get(); code != http.StatusServiceUnavailable {
		t.Fatalf("want 503 before SetReady(true), got %d", code)
	}

	s.SetReady(true)
	if code := get(); code != http.StatusOK {
		t.Fatalf("want 200 after SetReady(true), got %d", code)
	}

	s.SetReady(false)
	if code := get(); code != http.StatusServiceUnavailable {
		t.Fatalf("want 503 after SetReady(false), got %d", code)
	}
}

func TestCloseLeavesNoGoroutines(t *testing.T) {
	before := runtime.NumGoroutine()

	s, err := Start("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	s.SetReady(true)

	// Exercise it once before closing, to prove Close works even with a
	// request having already been served.
	resp, err := http.Get("http://" + s.Addr() + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz: %v", err)
	}
	resp.Body.Close()

	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for {
		after := runtime.NumGoroutine()
		if after <= before {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("goroutine leak: before=%d after=%d", before, after)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
