package apiserver

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"gputelemetry/internal/store"
)

func benchBatch(n int) []store.Entry {
	base := time.Date(2026, 12, 16, 0, 0, 0, 0, time.UTC)
	out := make([]store.Entry, n)
	for i := range out {
		out[i] = store.Entry{Timestamp: base.Add(time.Duration(i) * time.Millisecond), MetricName: "DCGM_FI_DEV_GPU_UTIL",
			UUID: fmt.Sprintf("GPU-%03d", i%152), GPUID: "0", Hostname: "host", ModelName: "NVIDIA H100", Value: 42}
	}
	return out
}

// BenchmarkIngestHandler{Single,Batch100}: the ingest handler alone (JSON
// decode + store write), no network - ns/op is per request.
func BenchmarkIngestHandlerSingle(b *testing.B) {
	h, _ := newTestServer()
	body, _ := json.Marshal(benchBatch(1)[0])
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, store.IngestPath, bytes.NewReader(body)))
	}
}

func BenchmarkIngestHandlerBatch100(b *testing.B) {
	h, _ := newTestServer()
	body, _ := json.Marshal(benchBatch(100))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, store.IngestPath, bytes.NewReader(body)))
	}
	b.ReportMetric(float64(b.N*100)/b.Elapsed().Seconds(), "entries/s")
}

// BenchmarkHTTPWriter{Put,PutBatch100}Loopback: the collector's real client
// against the real handler over loopback TCP with keep-alive - the
// collector->API hop as deployed, minus the pod network.
func BenchmarkHTTPWriterPutLoopback(b *testing.B) {
	h, _ := newTestServer()
	srv := httptest.NewServer(h)
	defer srv.Close()
	w := store.NewHTTPWriter(srv.URL, 5*time.Second)
	e := benchBatch(1)[0]
	ctx := context.Background()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		e.Timestamp = e.Timestamp.Add(time.Millisecond)
		if err := w.Put(ctx, e); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "entries/s")
}

func BenchmarkHTTPWriterPutBatch100Loopback(b *testing.B) {
	h, _ := newTestServer()
	srv := httptest.NewServer(h)
	defer srv.Close()
	w := store.NewHTTPWriter(srv.URL, 5*time.Second)
	batch := benchBatch(100)
	ctx := context.Background()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := w.PutBatch(ctx, batch); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(b.N*100)/b.Elapsed().Seconds(), "entries/s")
}
