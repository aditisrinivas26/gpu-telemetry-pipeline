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

// TestLivezIndependentOfReadiness is the regression test for the
// livenessProbe/readinessProbe conflation found in the Helm chart
// (PROMPTS_LOG.md Entry 8): /livez must report healthy purely based on
// Beat() activity, regardless of SetReady - a component correctly
// waiting out a dependency outage (readiness false, by design) must not
// look the same as one that has actually stopped making progress.
func TestLivezIndependentOfReadiness(t *testing.T) {
	s, err := Start("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer s.Close()

	get := func(path string) int {
		resp, err := http.Get("http://" + s.Addr() + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		defer resp.Body.Close()
		return resp.StatusCode
	}

	// Never SetReady at all - /healthz should be 503 throughout, but
	// /livez must already be 200 (alive since Start, per its doc comment).
	if code := get("/healthz"); code != http.StatusServiceUnavailable {
		t.Fatalf("want /healthz 503 before SetReady, got %d", code)
	}
	if code := get("/livez"); code != http.StatusOK {
		t.Fatalf("want /livez 200 (alive from Start), got %d", code)
	}

	s.SetReady(false) // explicit not-ready, e.g. mid-reconnect
	s.Beat()
	if code := get("/healthz"); code != http.StatusServiceUnavailable {
		t.Fatalf("want /healthz 503 while not ready, got %d", code)
	}
	if code := get("/livez"); code != http.StatusOK {
		t.Fatalf("want /livez 200 while not-ready-but-beating, got %d", code)
	}
}

// TestLivezReportsStalledWithoutBeats confirms /livez actually trips once
// Beat() stops happening - the whole point of adding it.
func TestLivezReportsStalledWithoutBeats(t *testing.T) {
	s, err := Start("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer s.Close()
	s.SetReady(true)

	// Backdate the last beat past the window instead of sleeping
	// DefaultLivenessWindow (30s) in a test.
	s.lastBeat.Store(time.Now().Add(-2 * DefaultLivenessWindow).UnixNano())

	resp, err := http.Get("http://" + s.Addr() + "/livez")
	if err != nil {
		t.Fatalf("GET /livez: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("want 503 once the liveness window has elapsed with no Beat(), got %d", resp.StatusCode)
	}
}

// TestStartSelfBeatKeepsLivezHealthy confirms the ticker-based self-beat
// (used by the broker and cmd/api, which have no single natural
// per-iteration call site) actually keeps /livez reporting alive on its
// own, and that Close still joins its goroutine cleanly.
func TestStartSelfBeatKeepsLivezHealthy(t *testing.T) {
	before := runtime.NumGoroutine()

	s, err := Start("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	s.StartSelfBeat(10 * time.Millisecond)

	// Backdate past the window, then confirm the next tick revives it
	// without any manual Beat() call.
	s.lastBeat.Store(time.Now().Add(-2 * DefaultLivenessWindow).UnixNano())
	time.Sleep(50 * time.Millisecond)

	resp, err := http.Get("http://" + s.Addr() + "/livez")
	if err != nil {
		t.Fatalf("GET /livez: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("want 200 once the self-beat ticker has fired, got %d", resp.StatusCode)
	}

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
			t.Fatalf("goroutine leak after StartSelfBeat + Close: before=%d after=%d", before, after)
		}
		time.Sleep(20 * time.Millisecond)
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

// TestHandleRegistersAdditionalRoute is the regression test for
// cmd/collector's broker-only /stats endpoint (surfacing internal/mq's
// previously-unexposed Topic.Stats()): confirms a route registered via
// Handle after Start actually serves, alongside the built-in /healthz and
// /livez, on the same listener.
func TestHandleRegistersAdditionalRoute(t *testing.T) {
	s, err := Start("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer s.Close()

	s.Handle("GET /stats", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	})

	resp, err := http.Get("http://" + s.Addr() + "/stats")
	if err != nil {
		t.Fatalf("GET /stats: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("want 200 from a route registered via Handle, got %d", resp.StatusCode)
	}

	// Handle must not have clobbered the built-in routes.
	resp2, err := http.Get("http://" + s.Addr() + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz: %v", err)
	}
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("want /healthz to still work (503 before SetReady), got %d", resp2.StatusCode)
	}
}

func TestHandleIsNilSafe(t *testing.T) {
	var s *Server
	s.Handle("GET /stats", func(w http.ResponseWriter, r *http.Request) {})
}
