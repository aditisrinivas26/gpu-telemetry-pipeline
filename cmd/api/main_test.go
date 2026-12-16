package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"gputelemetry/internal/store"
)

func TestBuildServerConfiguresProductionTimeouts(t *testing.T) {
	srv := buildServer(":0", store.DefaultMaxSamplesPerGPU)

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
	srv := buildServer(":0", store.DefaultMaxSamplesPerGPU)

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
	a := buildServer(":0", store.DefaultMaxSamplesPerGPU)
	b := buildServer(":0", store.DefaultMaxSamplesPerGPU)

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
