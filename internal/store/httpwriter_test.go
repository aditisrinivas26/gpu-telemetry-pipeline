package store

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestHTTPWriterPutSuccess(t *testing.T) {
	var gotPath string
	var gotEntry Entry
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		_ = json.NewDecoder(r.Body).Decode(&gotEntry)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	writer := NewHTTPWriter(srv.URL, time.Second)
	entry := Entry{UUID: "gpu-1", MetricName: "m", Value: 1.5, Timestamp: time.Now().UTC()}
	if err := writer.Put(context.Background(), entry); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if gotPath != IngestPath {
		t.Fatalf("want path %s, got %s", IngestPath, gotPath)
	}
	if gotEntry.UUID != "gpu-1" || gotEntry.Value != 1.5 {
		t.Fatalf("unexpected decoded entry: %+v", gotEntry)
	}
}

func TestHTTPWriterPutRejected(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"bad"}`))
	}))
	defer srv.Close()

	writer := NewHTTPWriter(srv.URL, time.Second)
	if err := writer.Put(context.Background(), Entry{UUID: "gpu-1"}); err == nil {
		t.Fatal("expected error for rejected ingest")
	}
}
