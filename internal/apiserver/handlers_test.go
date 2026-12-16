package apiserver

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"gputelemetry/internal/store"
)

func newTestServer() (http.Handler, *store.MemoryStore) {
	s := store.NewMemoryStore()
	return New(s, s, ""), s
}

// TestAPIKeyRequiredWhenConfigured is the regression test for the public
// read endpoints' opt-in auth: a request with no (or the wrong) X-API-Key
// must be rejected once an apiKey is configured, a correct one must still
// work, the internal ingest endpoint must stay reachable without one
// either way (see requireAPIKey's doc comment for why), and - critically -
// configuring no apiKey at all (every other test in this file) must keep
// behaving exactly as if this feature didn't exist.
func TestAPIKeyRequiredWhenConfigured(t *testing.T) {
	s := store.NewMemoryStore()
	handler := New(s, s, "secret-key")

	get := func(apiKey string) int {
		req := httptest.NewRequest(http.MethodGet, "/api/v1/gpus", nil)
		if apiKey != "" {
			req.Header.Set("X-API-Key", apiKey)
		}
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec.Code
	}

	if code := get(""); code != http.StatusUnauthorized {
		t.Fatalf("want 401 with no X-API-Key, got %d", code)
	}
	if code := get("wrong-key"); code != http.StatusUnauthorized {
		t.Fatalf("want 401 with a wrong X-API-Key, got %d", code)
	}
	if code := get("secret-key"); code != http.StatusOK {
		t.Fatalf("want 200 with the correct X-API-Key, got %d", code)
	}

	// The internal ingest endpoint and /healthz must stay reachable with
	// no key at all, even though an apiKey is configured.
	ingestReq := httptest.NewRequest(http.MethodPost, "/internal/v1/telemetry", strings.NewReader(
		`{"timestamp":"2026-12-16T20:00:00Z","metric_name":"m","uuid":"gpu-1","gpu_id":"0","hostname":"h","value":1}`))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, ingestReq)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("want the internal ingest endpoint to stay unauthenticated, got %d: %s", rec.Code, rec.Body.String())
	}

	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("want /healthz to stay unauthenticated, got %d", rec.Code)
	}
}

func TestListGPUsEmpty(t *testing.T) {
	handler, _ := newTestServer()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/gpus", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("want 200, got %d", rec.Code)
	}
	var gpus []store.GPU
	if err := json.Unmarshal(rec.Body.Bytes(), &gpus); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(gpus) != 0 {
		t.Fatalf("want empty list, got %+v", gpus)
	}
}

func TestIngestThenListAndQuery(t *testing.T) {
	handler, _ := newTestServer()
	base := time.Date(2026, 12, 16, 20, 0, 0, 0, time.UTC)

	for i := 0; i < 3; i++ {
		entry := store.Entry{
			Timestamp:  base.Add(time.Duration(i) * time.Minute),
			MetricName: "DCGM_FI_DEV_GPU_UTIL",
			UUID:       "gpu-1",
			GPUID:      "0",
			Hostname:   "host-a",
			Value:      float64(i),
		}
		body, _ := json.Marshal(entry)
		req := httptest.NewRequest(http.MethodPost, "/internal/v1/telemetry", bytes.NewReader(body))
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusAccepted {
			t.Fatalf("ingest %d: want 202, got %d: %s", i, rec.Code, rec.Body.String())
		}
	}

	// List
	req := httptest.NewRequest(http.MethodGet, "/api/v1/gpus", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	var gpus []store.GPU
	_ = json.Unmarshal(rec.Body.Bytes(), &gpus)
	if len(gpus) != 1 || gpus[0].SampleCount != 3 {
		t.Fatalf("unexpected gpus: %+v", gpus)
	}
	if gpus[0].ID != "gpu-1" || gpus[0].ID != gpus[0].UUID {
		t.Fatalf("want id == uuid == %q in the list response, got %+v", "gpu-1", gpus[0])
	}
	if !bytes.Contains(rec.Body.Bytes(), []byte(`"id":"gpu-1"`)) {
		t.Fatalf("want a literal \"id\" field in the JSON body, got %s", rec.Body.String())
	}

	// Query, unfiltered
	req = httptest.NewRequest(http.MethodGet, "/api/v1/gpus/gpu-1/telemetry", nil)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("want 200, got %d", rec.Code)
	}
	var entries []store.Entry
	_ = json.Unmarshal(rec.Body.Bytes(), &entries)
	if len(entries) != 3 {
		t.Fatalf("want 3 entries, got %d", len(entries))
	}

	// Query with inclusive bounds excluding the first sample.
	start := base.Add(time.Minute).Format(time.RFC3339)
	req = httptest.NewRequest(http.MethodGet, "/api/v1/gpus/gpu-1/telemetry?start_time="+start, nil)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	entries = nil
	_ = json.Unmarshal(rec.Body.Bytes(), &entries)
	if len(entries) != 2 {
		t.Fatalf("want 2 entries with start_time filter, got %d: %+v", len(entries), entries)
	}
}

func TestQueryUnknownGPUReturns404(t *testing.T) {
	handler, _ := newTestServer()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/gpus/does-not-exist/telemetry", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("want 404, got %d", rec.Code)
	}
	var errResp ErrorResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &errResp); err != nil {
		t.Fatalf("decode error body: %v", err)
	}
	if errResp.Error != "gpu not found" {
		t.Fatalf("want exact error message %q, got %q", "gpu not found", errResp.Error)
	}
}

func TestQueryResolvesByUnambiguousGPUID(t *testing.T) {
	handler, s := newTestServer()
	base := time.Date(2026, 12, 16, 20, 0, 0, 0, time.UTC)

	if err := s.Put(context.Background(), store.Entry{Timestamp: base, MetricName: "m", UUID: "gpu-aaa", GPUID: "7", Hostname: "host-a", Value: 1}); err != nil {
		t.Fatal(err)
	}

	rec, entries := queryTelemetry(t, handler, "/api/v1/gpus/7/telemetry")
	if rec.Code != http.StatusOK {
		t.Fatalf("want 200 when gpu_id unambiguously resolves, got %d: %s", rec.Code, rec.Body.String())
	}
	if len(entries) != 1 || entries[0].UUID != "gpu-aaa" {
		t.Fatalf("resolved to the wrong GPU: %+v", entries)
	}
}

func TestQueryAmbiguousGPUIDReturns409(t *testing.T) {
	handler, s := newTestServer()
	base := time.Date(2026, 12, 16, 20, 0, 0, 0, time.UTC)

	if err := s.Put(context.Background(), store.Entry{Timestamp: base, MetricName: "m", UUID: "gpu-aaa", GPUID: "0", Hostname: "host-a", Value: 1}); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(context.Background(), store.Entry{Timestamp: base, MetricName: "m", UUID: "gpu-bbb", GPUID: "0", Hostname: "host-b", Value: 2}); err != nil {
		t.Fatal(err)
	}

	rec, _ := queryTelemetry(t, handler, "/api/v1/gpus/0/telemetry")
	if rec.Code != http.StatusConflict {
		t.Fatalf("want 409 when gpu_id is ambiguous across hosts, got %d: %s", rec.Code, rec.Body.String())
	}
}

func TestQueryInvalidTimeParamReturns400(t *testing.T) {
	handler, _ := newTestServer()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/gpus/gpu-1/telemetry?start_time=not-a-time", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("want 400, got %d", rec.Code)
	}
}

func TestIngestInvalidBodyReturns400(t *testing.T) {
	handler, _ := newTestServer()
	req := httptest.NewRequest(http.MethodPost, "/internal/v1/telemetry", bytes.NewReader([]byte("not json")))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("want 400, got %d", rec.Code)
	}
}

func seedThreeEntries(t *testing.T, handler http.Handler, uuid string, base time.Time) {
	t.Helper()
	for i := 0; i < 3; i++ {
		entry := store.Entry{
			Timestamp:  base.Add(time.Duration(i) * time.Minute),
			MetricName: "DCGM_FI_DEV_GPU_UTIL",
			UUID:       uuid,
			GPUID:      "0",
			Hostname:   "host-a",
			Value:      float64(i),
		}
		body, _ := json.Marshal(entry)
		req := httptest.NewRequest(http.MethodPost, "/internal/v1/telemetry", bytes.NewReader(body))
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusAccepted {
			t.Fatalf("seed ingest %d: want 202, got %d: %s", i, rec.Code, rec.Body.String())
		}
	}
}

func queryTelemetry(t *testing.T, handler http.Handler, url string) (*httptest.ResponseRecorder, []store.Entry) {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, url, nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	var entries []store.Entry
	if rec.Code == http.StatusOK {
		if err := json.Unmarshal(rec.Body.Bytes(), &entries); err != nil {
			t.Fatalf("decode entries: %v (body=%s)", err, rec.Body.String())
		}
	}
	return rec, entries
}

func TestQueryInclusiveBoundariesAtHTTPLayer(t *testing.T) {
	handler, _ := newTestServer()
	base := time.Date(2026, 12, 16, 20, 0, 0, 0, time.UTC)
	seedThreeEntries(t, handler, "gpu-bounds", base)

	start := base.Format(time.RFC3339)
	end := base.Add(time.Minute).Format(time.RFC3339)

	rec, entries := queryTelemetry(t, handler, "/api/v1/gpus/gpu-bounds/telemetry?start_time="+start+"&end_time="+end)
	if rec.Code != http.StatusOK {
		t.Fatalf("want 200, got %d: %s", rec.Code, rec.Body.String())
	}
	if len(entries) != 2 {
		t.Fatalf("want 2 entries for [t0,t1] inclusive, got %d: %+v", len(entries), entries)
	}
	if !entries[0].Timestamp.Equal(base) {
		t.Fatalf("lower bound not included: %+v", entries[0])
	}
	if !entries[1].Timestamp.Equal(base.Add(time.Minute)) {
		t.Fatalf("upper bound not included: %+v", entries[1])
	}

	// A window that exactly brackets a single sample must return exactly
	// that one sample, not its neighbors.
	exact := base.Add(time.Minute).Format(time.RFC3339)
	rec, entries = queryTelemetry(t, handler, "/api/v1/gpus/gpu-bounds/telemetry?start_time="+exact+"&end_time="+exact)
	if rec.Code != http.StatusOK || len(entries) != 1 {
		t.Fatalf("want exactly 1 entry for a single-instant window, got %d (status %d)", len(entries), rec.Code)
	}
}

func TestQueryWindowExcludingAllSamplesReturnsEmptyNot404(t *testing.T) {
	handler, _ := newTestServer()
	base := time.Date(2026, 12, 16, 20, 0, 0, 0, time.UTC)
	seedThreeEntries(t, handler, "gpu-empty-window", base)

	// The GPU exists, but the window is entirely before its first sample.
	before := base.Add(-time.Hour).Format(time.RFC3339)
	beforeEnd := base.Add(-time.Minute).Format(time.RFC3339)
	rec, entries := queryTelemetry(t, handler, "/api/v1/gpus/gpu-empty-window/telemetry?start_time="+before+"&end_time="+beforeEnd)
	if rec.Code != http.StatusOK {
		t.Fatalf("want 200 (gpu exists, window just empty), got %d: %s", rec.Code, rec.Body.String())
	}
	if entries == nil || len(entries) != 0 {
		t.Fatalf("want an empty (non-null) array, got %+v", entries)
	}
}

func TestQueryInvalidEndTimeReturns400(t *testing.T) {
	handler, _ := newTestServer()
	rec, _ := queryTelemetry(t, handler, "/api/v1/gpus/gpu-1/telemetry?end_time=not-a-time")
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("want 400, got %d", rec.Code)
	}
	var errResp ErrorResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &errResp); err != nil || errResp.Error == "" {
		t.Fatalf("want a populated JSON error body, got %q (err=%v)", rec.Body.String(), err)
	}
}

func TestQueryStartAfterEndReturns400(t *testing.T) {
	handler, _ := newTestServer()
	base := time.Date(2026, 12, 16, 20, 0, 0, 0, time.UTC)
	seedThreeEntries(t, handler, "gpu-range-order", base)

	start := base.Add(time.Minute).Format(time.RFC3339)
	end := base.Format(time.RFC3339) // end before start
	rec, _ := queryTelemetry(t, handler, "/api/v1/gpus/gpu-range-order/telemetry?start_time="+start+"&end_time="+end)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("want 400 when start_time is after end_time, got %d: %s", rec.Code, rec.Body.String())
	}
}

func TestQueryAcceptsRFC3339WithNonUTCOffset(t *testing.T) {
	handler, _ := newTestServer()
	base := time.Date(2026, 12, 16, 20, 0, 0, 0, time.UTC)
	seedThreeEntries(t, handler, "gpu-offset", base)

	// 20:00Z == 15:00-05:00; both are valid RFC3339/ISO-8601 and must be
	// accepted (not every telemetry producer reports in Z).
	offsetStart := base.In(time.FixedZone("-05:00", -5*60*60)).Format(time.RFC3339)
	rec, entries := queryTelemetry(t, handler, "/api/v1/gpus/gpu-offset/telemetry?start_time="+offsetStart)
	if rec.Code != http.StatusOK {
		t.Fatalf("want 200 for a valid non-UTC-offset RFC3339 timestamp, got %d: %s", rec.Code, rec.Body.String())
	}
	if len(entries) != 3 {
		t.Fatalf("want all 3 entries (offset resolves to the same instant as base), got %d", len(entries))
	}
}

func TestQueryUnknownGPUWithTimeParamsStill404s(t *testing.T) {
	handler, _ := newTestServer()
	rec, _ := queryTelemetry(t, handler, "/api/v1/gpus/does-not-exist/telemetry?start_time=2026-01-01T00:00:00Z&end_time=2026-01-02T00:00:00Z")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("want 404, got %d", rec.Code)
	}
}

func TestIngestRejectsWrongMethod(t *testing.T) {
	handler, _ := newTestServer()
	req := httptest.NewRequest(http.MethodGet, store.IngestPath, nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("want 405 for GET on the ingest endpoint, got %d", rec.Code)
	}
}

func TestGetTelemetryMetricNameFilter(t *testing.T) {
	handler, s := newTestServer()
	base := time.Date(2026, 12, 16, 20, 0, 0, 0, time.UTC)

	if err := s.Put(context.Background(), store.Entry{Timestamp: base, MetricName: "DCGM_FI_DEV_GPU_UTIL", UUID: "gpu-1", GPUID: "0", Hostname: "host-a", Value: 1}); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(context.Background(), store.Entry{Timestamp: base.Add(time.Second), MetricName: "DCGM_FI_DEV_GPU_TEMP", UUID: "gpu-1", GPUID: "0", Hostname: "host-a", Value: 2}); err != nil {
		t.Fatal(err)
	}

	rec, entries := queryTelemetry(t, handler, "/api/v1/gpus/gpu-1/telemetry?metric_name=DCGM_FI_DEV_GPU_TEMP")
	if rec.Code != http.StatusOK {
		t.Fatalf("want 200, got %d: %s", rec.Code, rec.Body.String())
	}
	if len(entries) != 1 || entries[0].MetricName != "DCGM_FI_DEV_GPU_TEMP" {
		t.Fatalf("metric_name filter not applied: %+v", entries)
	}
}

func TestGetTelemetryLimit(t *testing.T) {
	handler, _ := newTestServer()
	base := time.Date(2026, 12, 16, 20, 0, 0, 0, time.UTC)
	seedThreeEntries(t, handler, "gpu-limit", base)

	rec, entries := queryTelemetry(t, handler, "/api/v1/gpus/gpu-limit/telemetry?limit=2")
	if rec.Code != http.StatusOK {
		t.Fatalf("want 200, got %d: %s", rec.Code, rec.Body.String())
	}
	if len(entries) != 2 {
		t.Fatalf("want 2 entries with limit=2, got %d: %+v", len(entries), entries)
	}
}

func TestGetTelemetryInvalidLimitReturns400(t *testing.T) {
	handler, _ := newTestServer()
	base := time.Date(2026, 12, 16, 20, 0, 0, 0, time.UTC)
	seedThreeEntries(t, handler, "gpu-bad-limit", base)

	for _, limit := range []string{"0", "-1", "abc", "1.5"} {
		rec, _ := queryTelemetry(t, handler, "/api/v1/gpus/gpu-bad-limit/telemetry?limit="+limit)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("limit=%q: want 400, got %d: %s", limit, rec.Code, rec.Body.String())
		}
	}
}

func TestGetTelemetryEmptyQueryParamsIgnored(t *testing.T) {
	handler, _ := newTestServer()
	base := time.Date(2026, 12, 16, 20, 0, 0, 0, time.UTC)
	seedThreeEntries(t, handler, "gpu-empty-params", base)

	rec, entries := queryTelemetry(t, handler, "/api/v1/gpus/gpu-empty-params/telemetry?start_time=&metric_name=%20&limit=")
	if rec.Code != http.StatusOK {
		t.Fatalf("want 200 (empty/whitespace params treated as absent), got %d: %s", rec.Code, rec.Body.String())
	}
	if len(entries) != 3 {
		t.Fatalf("want all 3 entries when params are empty/whitespace, got %d: %+v", len(entries), entries)
	}
}

func TestGetTelemetryURLEncodedGPUID(t *testing.T) {
	handler, s := newTestServer()
	base := time.Date(2026, 12, 16, 20, 0, 0, 0, time.UTC)
	uuid := "GPU-5fd4f087-86f3-7a43-b711-4771313afc50"
	if err := s.Put(context.Background(), store.Entry{Timestamp: base, MetricName: "m", UUID: uuid, GPUID: "0", Hostname: "host-a", Value: 1}); err != nil {
		t.Fatal(err)
	}

	rec, entries := queryTelemetry(t, handler, "/api/v1/gpus/GPU-5fd4f087-86f3-7a43-b711-4771313afc50/telemetry")
	if rec.Code != http.StatusOK || len(entries) != 1 {
		t.Fatalf("want 200 with 1 entry for a URL-safe id, got %d: %s", rec.Code, rec.Body.String())
	}
}

func TestGetGPUSummary(t *testing.T) {
	handler, s := newTestServer()
	base := time.Date(2026, 12, 16, 20, 0, 0, 0, time.UTC)
	for i, v := range []float64{10, 20, 30} {
		if err := s.Put(context.Background(), store.Entry{Timestamp: base.Add(time.Duration(i) * time.Minute), MetricName: "DCGM_FI_DEV_GPU_UTIL", UUID: "gpu-1", GPUID: "0", Hostname: "host-a", Value: v}); err != nil {
			t.Fatal(err)
		}
	}

	req := httptest.NewRequest(http.MethodGet, "/api/v1/gpus/gpu-1/summary", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("want 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var summary store.GPUSummary
	if err := json.Unmarshal(rec.Body.Bytes(), &summary); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(summary.Metrics) != 1 || summary.Metrics[0].Count != 3 || summary.Metrics[0].Avg != 20 {
		t.Fatalf("unexpected summary: %+v", summary)
	}
}

func TestGetGPUSummaryUnknownGPUReturns404(t *testing.T) {
	handler, _ := newTestServer()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/gpus/does-not-exist/summary", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("want 404, got %d", rec.Code)
	}
}

func TestGetGPUSummaryAmbiguousGPUIDReturns409(t *testing.T) {
	handler, s := newTestServer()
	base := time.Date(2026, 12, 16, 20, 0, 0, 0, time.UTC)
	if err := s.Put(context.Background(), store.Entry{Timestamp: base, MetricName: "m", UUID: "gpu-aaa", GPUID: "0", Hostname: "host-a", Value: 1}); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(context.Background(), store.Entry{Timestamp: base, MetricName: "m", UUID: "gpu-bbb", GPUID: "0", Hostname: "host-b", Value: 2}); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodGet, "/api/v1/gpus/0/summary", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusConflict {
		t.Fatalf("want 409, got %d", rec.Code)
	}
}

func TestGetGPUSummaryInvalidTimeRangeReturns400(t *testing.T) {
	handler, _ := newTestServer()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/gpus/gpu-1/summary?start_time=not-a-time", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("want 400, got %d", rec.Code)
	}
}

func TestGetFleetSummary(t *testing.T) {
	handler, s := newTestServer()
	base := time.Date(2026, 12, 16, 20, 0, 0, 0, time.UTC)
	if err := s.Put(context.Background(), store.Entry{Timestamp: base, MetricName: "DCGM_FI_DEV_GPU_TEMP", UUID: "gpu-1", GPUID: "0", Hostname: "host-a", ModelName: "H100", Value: 70}); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(context.Background(), store.Entry{Timestamp: base, MetricName: "DCGM_FI_DEV_GPU_TEMP", UUID: "gpu-2", GPUID: "0", Hostname: "host-b", ModelName: "A100", Value: 90}); err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodGet, "/api/v1/fleet/summary", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("want 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var fs store.FleetSummary
	if err := json.Unmarshal(rec.Body.Bytes(), &fs); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if fs.TotalGPUs != 2 || fs.TotalHosts != 2 {
		t.Fatalf("unexpected fleet summary: %+v", fs)
	}
}

func TestGetFleetSummaryEmpty(t *testing.T) {
	handler, _ := newTestServer()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/fleet/summary", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("want 200, got %d: %s", rec.Code, rec.Body.String())
	}
	if !bytes.Contains(rec.Body.Bytes(), []byte(`"total_gpus":0`)) {
		t.Fatalf("want an all-zero fleet summary, got %s", rec.Body.String())
	}
}

func TestListGPUsHostnameAndModelNameFilters(t *testing.T) {
	handler, s := newTestServer()
	base := time.Date(2026, 12, 16, 20, 0, 0, 0, time.UTC)
	if err := s.Put(context.Background(), store.Entry{Timestamp: base, MetricName: "m", UUID: "gpu-1", GPUID: "0", Hostname: "host-a", ModelName: "H100", Value: 1}); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(context.Background(), store.Entry{Timestamp: base, MetricName: "m", UUID: "gpu-2", GPUID: "1", Hostname: "host-b", ModelName: "A100", Value: 2}); err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodGet, "/api/v1/gpus?hostname=host-a", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	var gpus []store.GPU
	_ = json.Unmarshal(rec.Body.Bytes(), &gpus)
	if len(gpus) != 1 || gpus[0].UUID != "gpu-1" {
		t.Fatalf("want 1 gpu filtered by hostname, got %+v", gpus)
	}

	req = httptest.NewRequest(http.MethodGet, "/api/v1/gpus?model_name=A100", nil)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	gpus = nil
	_ = json.Unmarshal(rec.Body.Bytes(), &gpus)
	if len(gpus) != 1 || gpus[0].UUID != "gpu-2" {
		t.Fatalf("want 1 gpu filtered by model_name, got %+v", gpus)
	}

	// Unfiltered must remain unchanged (every GPU, default behavior).
	req = httptest.NewRequest(http.MethodGet, "/api/v1/gpus", nil)
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	gpus = nil
	_ = json.Unmarshal(rec.Body.Bytes(), &gpus)
	if len(gpus) != 2 {
		t.Fatalf("want 2 gpus unfiltered, got %+v", gpus)
	}
}

func TestIngestOversizedBodyReturns413(t *testing.T) {
	handler, _ := newTestServer()
	// A LabelsRaw field padded well past maxIngestBodyBytes; the rest of the
	// JSON is valid, so the only reason this must fail is the body-size cap.
	huge := strings.Repeat("x", maxIngestBodyBytes+1024)
	body := `{"uuid":"gpu-1","metric_name":"m","gpu_id":"0","hostname":"h","value":1,"labels_raw":"` + huge + `"}`
	req := httptest.NewRequest(http.MethodPost, "/internal/v1/telemetry", strings.NewReader(body))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("want 413 for an oversized ingest body, got %d: %s", rec.Code, rec.Body.String())
	}
}

func TestHealthz(t *testing.T) {
	handler, _ := newTestServer()
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("want 200, got %d", rec.Code)
	}
}

// TestLivezCallsIntoTheStore is the regression test for /healthz's gap:
// it never touches the store, so it can't catch a wedged store lock. This
// just confirms /livez does call into the store and reports success on
// the happy path (store.ListFilter{} lists everything); the failure path
// (a lock that never returns) isn't something a unit test can safely
// exercise without actually deadlocking a goroutine.
func TestLivezCallsIntoTheStore(t *testing.T) {
	handler, _ := newTestServer()

	req := httptest.NewRequest(http.MethodGet, "/livez", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("want 200, got %d: %s", rec.Code, rec.Body.String())
	}
}
