package apiserver

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"gputelemetry/internal/metrics"
	"gputelemetry/internal/oidc"
	"gputelemetry/internal/store"
)

// fakeVerifier accepts exactly the token "good" (subject alice).
type fakeVerifier struct{ calls atomic.Int64 }

func (f *fakeVerifier) Verify(ctx context.Context, token string) (*oidc.Claims, error) {
	f.calls.Add(1)
	if token == "good" {
		return &oidc.Claims{Subject: "alice"}, nil
	}
	return nil, fmt.Errorf("%w: test", oidc.ErrSignature)
}

func doGet(h http.Handler, headers map[string]string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodGet, "/api/v1/gpus", nil)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestBearerAuthOnly(t *testing.T) {
	s := store.NewMemoryStore()
	v := &fakeVerifier{}
	h := New(s, s, "", WithBearerAuth(v))

	rec := doGet(h, nil)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("no credentials: %d", rec.Code)
	}
	if got := rec.Header().Get("WWW-Authenticate"); !strings.HasPrefix(got, "Bearer ") || strings.Contains(got, "invalid_token") {
		t.Fatalf("missing-credentials challenge = %q", got)
	}
	rec = doGet(h, map[string]string{"Authorization": "Bearer bad"})
	if rec.Code != http.StatusUnauthorized || !strings.Contains(rec.Header().Get("WWW-Authenticate"), `error="invalid_token"`) {
		t.Fatalf("bad token: %d %q", rec.Code, rec.Header().Get("WWW-Authenticate"))
	}
	if strings.Contains(rec.Body.String(), "signature") {
		t.Fatalf("response leaks the validation reason: %s", rec.Body.String())
	}
	if rec = doGet(h, map[string]string{"Authorization": "Bearer good"}); rec.Code != http.StatusOK {
		t.Fatalf("good token: %d", rec.Code)
	}
	// An API key header is meaningless when no API key is configured.
	if rec = doGet(h, map[string]string{"X-API-Key": "anything"}); rec.Code != http.StatusUnauthorized {
		t.Fatalf("api key accepted with bearer-only auth: %d", rec.Code)
	}
	if rec = doGet(h, map[string]string{"Authorization": "Basic Zm9vOmJhcg=="}); rec.Code != http.StatusUnauthorized {
		t.Fatalf("basic auth accepted: %d", rec.Code)
	}

	// Ingest and probes stay unauthenticated.
	for _, req := range []*http.Request{
		httptest.NewRequest(http.MethodPost, store.IngestPath, strings.NewReader(`{"timestamp":"2026-12-16T20:00:00Z","metric_name":"m","uuid":"u","value":1}`)),
		httptest.NewRequest(http.MethodGet, "/healthz", nil),
		httptest.NewRequest(http.MethodGet, "/livez", nil),
	} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code >= 400 {
			t.Fatalf("%s %s: %d", req.Method, req.URL.Path, rec.Code)
		}
	}
}

func TestAPIKeyOrBearer(t *testing.T) {
	s := store.NewMemoryStore()
	v := &fakeVerifier{}
	h := New(s, s, "k3y", WithBearerAuth(v))

	cases := []struct {
		name    string
		headers map[string]string
		want    int
	}{
		{"none", nil, 401},
		{"key", map[string]string{"X-API-Key": "k3y"}, 200},
		{"token", map[string]string{"Authorization": "Bearer good"}, 200},
		{"bad key does not fall through to good token", map[string]string{"X-API-Key": "nope", "Authorization": "Bearer good"}, 401},
		{"bad token", map[string]string{"Authorization": "Bearer bad"}, 401},
	}
	for _, c := range cases {
		if rec := doGet(h, c.headers); rec.Code != c.want {
			t.Errorf("%s: got %d, want %d", c.name, rec.Code, c.want)
		}
	}
}

func TestClaimsReachHandlerContext(t *testing.T) {
	var got *oidc.Claims
	h := requireAuth("", &fakeVerifier{}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = ClaimsFrom(r.Context())
	}))
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("Authorization", "Bearer good")
	h.ServeHTTP(httptest.NewRecorder(), req)
	if got == nil || got.Subject != "alice" {
		t.Fatalf("claims not propagated: %+v", got)
	}
	if ClaimsFrom(context.Background()) != nil {
		t.Fatal("ClaimsFrom on a bare context should be nil")
	}
}

func TestIngestBatch(t *testing.T) {
	h, s := newTestServer()
	var entries []string
	for i := 0; i < 3; i++ {
		entries = append(entries, fmt.Sprintf(`{"timestamp":"2026-12-16T20:00:0%dZ","metric_name":"m","uuid":"gpu-b","gpu_id":"0","hostname":"h","value":%d}`, i, i))
	}
	post := func(body string) int {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, store.IngestPath, strings.NewReader(body)))
		return rec.Code
	}
	if code := post("  \n[" + strings.Join(entries, ",") + "]"); code != http.StatusAccepted {
		t.Fatalf("batch ingest: %d", code)
	}
	got, err := s.Query(context.Background(), "gpu-b", store.QueryFilter{})
	if err != nil || len(got) != 3 {
		t.Fatalf("stored %d entries, %v", len(got), err)
	}
	if code := post("[]"); code != http.StatusAccepted {
		t.Fatalf("empty batch: %d", code)
	}
	if code := post(`[{"metric_name":"m","value":1}]`); code != http.StatusInternalServerError {
		t.Fatalf("batch with a uuid-less entry should be rejected whole: %d", code)
	}
	if code := post(`[{"uuid":`); code != http.StatusBadRequest {
		t.Fatalf("malformed batch: %d", code)
	}

	big := make([]store.Entry, store.MaxIngestBatch+1)
	for i := range big {
		big[i] = store.Entry{UUID: "x", MetricName: "m"}
	}
	body, _ := json.Marshal(big)
	if code := post(string(body)); code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized batch: %d", code)
	}
	if code := post(strings.Repeat(" ", maxIngestBodyBytes+1)); code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized body: %d", code)
	}
}

// TestHTTPWriterPutBatchAgainstRealHandler checks the collector-side batch
// client against the real ingest handler end to end.
func TestHTTPWriterPutBatchAgainstRealHandler(t *testing.T) {
	h, s := newTestServer()
	srv := httptest.NewServer(h)
	defer srv.Close()
	w := store.NewHTTPWriter(srv.URL, 0)
	ts := mustTime(t, "2026-12-16T20:00:00Z")
	batch := []store.Entry{
		{Timestamp: ts, MetricName: "a", UUID: "gpu-w", Value: 1},
		{Timestamp: ts, MetricName: "b", UUID: "gpu-w", Value: 2},
	}
	if err := store.PutAll(context.Background(), w, batch); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.Query(context.Background(), "gpu-w", store.QueryFilter{}); len(got) != 2 {
		t.Fatalf("stored %d", len(got))
	}
	if err := w.PutBatch(context.Background(), nil); err != nil {
		t.Fatalf("empty PutBatch should be a no-op: %v", err)
	}
	if err := w.PutBatch(context.Background(), []store.Entry{{MetricName: "no-uuid"}}); err == nil {
		t.Fatal("rejected batch should return an error so the collector Nacks it")
	}
}

func TestHealthzReportsDraining(t *testing.T) {
	s := store.NewMemoryStore()
	var ready atomic.Bool
	ready.Store(true)
	h := New(s, s, "", WithReadiness(ready.Load))
	probe := func() int {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
		return rec.Code
	}
	if probe() != http.StatusOK {
		t.Fatal("ready pod should be 200")
	}
	ready.Store(false)
	if probe() != http.StatusServiceUnavailable {
		t.Fatal("draining pod should fail readiness")
	}
	// Liveness must not flip during a drain, or kubelet would kill the pod
	// mid-shutdown.
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/livez", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("livez during drain: %d", rec.Code)
	}
}

func TestRequestLogLevel(t *testing.T) {
	cases := []struct {
		path   string
		status int
		want   slog.Level
	}{
		{pathListGPUs, 200, slog.LevelInfo},
		{pathListGPUs, 401, slog.LevelInfo},
		{pathListGPUs, 404, slog.LevelInfo},
		{pathListGPUs, 400, slog.LevelWarn},
		{pathListGPUs, 500, slog.LevelError},
		{pathIngest, 202, slog.LevelDebug},
		{pathIngest, 400, slog.LevelWarn},
		{pathIngest, 500, slog.LevelError},
		{pathHealthz, 200, slog.LevelDebug},
		{pathHealthz, 503, slog.LevelInfo}, // expected while draining
		{pathLivez, 503, slog.LevelInfo},
		{pathLivez, 200, slog.LevelDebug},
	}
	for _, c := range cases {
		if got := requestLogLevel(c.path, c.status); got != c.want {
			t.Errorf("requestLogLevel(%s, %d) = %v, want %v", c.path, c.status, got, c.want)
		}
	}
}

// *oidc.Verifier is what cmd/api passes to WithBearerAuth.
var _ TokenVerifier = (*oidc.Verifier)(nil)

func mustTime(t *testing.T, s string) time.Time {
	t.Helper()
	ts, err := time.Parse(time.RFC3339, s)
	if err != nil {
		t.Fatal(err)
	}
	return ts
}

func TestMetricsAndRequestID(t *testing.T) {
	s := store.NewMemoryStore()
	reg := metrics.New()
	h := New(s, s, "", WithMetrics(reg))
	req := httptest.NewRequest(http.MethodGet, "/api/v1/gpus/abc/telemetry", nil)
	req.Header.Set("X-Request-ID", "trace-123")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Header().Get("X-Request-ID") != "trace-123" {
		t.Fatal("incoming request id not echoed")
	}
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/gpus", nil))
	if len(rec.Header().Get("X-Request-ID")) != 16 {
		t.Fatal("request id not generated")
	}
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := rec.Body.String()
	for _, want := range []string{
		`gpu_telemetry_api_http_requests_total{route="GET /api/v1/gpus/{id}/telemetry",code="404"} 1`,
		`gpu_telemetry_api_http_requests_total{route="GET /api/v1/gpus",code="200"} 1`,
		`gpu_telemetry_api_http_request_duration_seconds_count{route="GET /api/v1/gpus"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("missing %q in\n%s", want, body)
		}
	}
}
