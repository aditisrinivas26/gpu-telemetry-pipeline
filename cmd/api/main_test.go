package main

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"gputelemetry/internal/store"
)

func TestBuildServerConfiguresProductionTimeouts(t *testing.T) {
	srv, closer, err := buildServer(":0", store.DefaultMaxSamplesPerGPU, "", "", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer closer.Close()

	if srv.ReadHeaderTimeout <= 0 || srv.ReadTimeout <= 0 || srv.WriteTimeout <= 0 || srv.IdleTimeout <= 0 {
		t.Fatalf("server must bound every phase of a connection's lifetime, got %+v", srv)
	}
	if srv.ReadTimeout < srv.ReadHeaderTimeout {
		t.Fatalf("ReadTimeout (%s) must be >= ReadHeaderTimeout (%s)", srv.ReadTimeout, srv.ReadHeaderTimeout)
	}
	if srv.Handler == nil {
		t.Fatal("server must have a handler wired up")
	}
}

func TestBuildServerHandlerServesRequests(t *testing.T) {
	srv, closer, err := buildServer(":0", store.DefaultMaxSamplesPerGPU, "", "", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer closer.Close()

	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()
	srv.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("want 200 from /healthz through the assembled server, got %d", rec.Code)
	}

	req = httptest.NewRequest(http.MethodGet, "/api/v1/gpus", nil)
	rec = httptest.NewRecorder()
	srv.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("want 200 from /api/v1/gpus through the assembled server, got %d", rec.Code)
	}
}

func TestBuildServerStoreIsIsolatedPerCall(t *testing.T) {
	// Each call to buildServer must get its own store - two API processes
	// (or two tests) must never share state implicitly.
	a, closerA, err := buildServer(":0", store.DefaultMaxSamplesPerGPU, "", "", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer closerA.Close()
	b, closerB, err := buildServer(":0", store.DefaultMaxSamplesPerGPU, "", "", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer closerB.Close()

	body := `{"timestamp":"` + time.Now().UTC().Format(time.RFC3339) + `","metric_name":"m","uuid":"gpu-x","gpu_id":"0","hostname":"h","value":1}`
	ingest := httptest.NewRequest(http.MethodPost, "/internal/v1/telemetry", strings.NewReader(body))
	rec := httptest.NewRecorder()
	a.Handler.ServeHTTP(rec, ingest)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("ingest into server a: want 202, got %d: %s", rec.Code, rec.Body.String())
	}

	req := httptest.NewRequest(http.MethodGet, "/api/v1/gpus", nil)
	rec = httptest.NewRecorder()
	b.Handler.ServeHTTP(rec, req)
	if strings.TrimSpace(rec.Body.String()) != "[]" {
		t.Fatalf("server b must not see data ingested into server a, got body %q", rec.Body.String())
	}
}

// TestBuildServerWithWALPathSurvivesRestart is the regression test for
// --wal-path: data ingested through one buildServer call must still be
// there after building a *new* server (simulating a restart) against the
// same WAL file, addressing the "single in-memory instance" known
// limitation - without --wal-path (every other test in this file), that's
// correctly not true.
func TestBuildServerWithWALPathSurvivesRestart(t *testing.T) {
	walPath := filepath.Join(t.TempDir(), "telemetry.wal")

	first, closer, err := buildServer(":0", store.DefaultMaxSamplesPerGPU, walPath, "", 0)
	if err != nil {
		t.Fatalf("buildServer (first): %v", err)
	}

	body := `{"timestamp":"` + time.Now().UTC().Format(time.RFC3339) + `","metric_name":"m","uuid":"gpu-x","gpu_id":"0","hostname":"h","value":1}`
	ingest := httptest.NewRequest(http.MethodPost, "/internal/v1/telemetry", strings.NewReader(body))
	rec := httptest.NewRecorder()
	first.Handler.ServeHTTP(rec, ingest)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("ingest: want 202, got %d: %s", rec.Code, rec.Body.String())
	}
	if err := closer.Close(); err != nil { // simulates the process exiting
		t.Fatalf("Close (first): %v", err)
	}

	second, closer2, err := buildServer(":0", store.DefaultMaxSamplesPerGPU, walPath, "", 0)
	if err != nil {
		t.Fatalf("buildServer (second, after \"restart\"): %v", err)
	}
	defer closer2.Close()

	req := httptest.NewRequest(http.MethodGet, "/api/v1/gpus", nil)
	rec = httptest.NewRecorder()
	second.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("want 200, got %d", rec.Code)
	}
	if strings.TrimSpace(rec.Body.String()) == "[]" {
		t.Fatal("want the entry ingested before the simulated restart to still be there after it")
	}
}

// TestBuildServerPeriodicCompactionShrinksFileAndStopsCleanly is the
// regression test for --wal-compact-interval: repeated retries of the
// same sample must leave the file shrunk to the single retained entry
// once a compaction tick fires, and Close must stop the ticker goroutine
// (not just the WAL file handle) - the same goroutine-leak discipline
// internal/healthz's tests already hold Close to.
func TestBuildServerPeriodicCompactionShrinksFileAndStopsCleanly(t *testing.T) {
	before := runtime.NumGoroutine()
	walPath := filepath.Join(t.TempDir(), "telemetry.wal")

	srv, closer, err := buildServer(":0", store.DefaultMaxSamplesPerGPU, walPath, "", 20*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}

	ts := time.Now().UTC().Format(time.RFC3339)
	for i := 0; i < 5; i++ {
		body := fmt.Sprintf(`{"timestamp":"%s","metric_name":"m","uuid":"gpu-x","gpu_id":"0","hostname":"h","value":%d}`, ts, i)
		ingest := httptest.NewRequest(http.MethodPost, "/internal/v1/telemetry", strings.NewReader(body))
		rec := httptest.NewRecorder()
		srv.Handler.ServeHTTP(rec, ingest)
		if rec.Code != http.StatusAccepted {
			t.Fatalf("ingest %d: want 202, got %d: %s", i, rec.Code, rec.Body.String())
		}
	}

	// 5 retries of the identical (uuid, metric_name, timestamp) -> 5
	// lines appended, 1 entry retained once a compaction tick fires.
	deadline := time.Now().Add(2 * time.Second)
	for {
		data, _ := os.ReadFile(walPath)
		if lines := bytes.Count(data, []byte("\n")); lines == 1 {
			break
		} else if time.Now().After(deadline) {
			t.Fatalf("want periodic compaction to shrink the file to 1 line within 2s, got %d", lines)
		}
		time.Sleep(10 * time.Millisecond)
	}

	if err := closer.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	deadline = time.Now().Add(2 * time.Second)
	for {
		after := runtime.NumGoroutine()
		if after <= before {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("goroutine leak after periodic-compaction Close: before=%d after=%d", before, after)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
