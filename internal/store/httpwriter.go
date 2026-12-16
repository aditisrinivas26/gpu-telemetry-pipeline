package store

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// IngestPath is the path cmd/api exposes for collectors to push parsed
// entries to; it's internal (not part of the public API surface described
// in api/openapi.json) but shares the same HTTP server.
const IngestPath = "/internal/v1/telemetry"

// HTTPWriter implements Writer by POSTing each entry as JSON to a remote
// cmd/api instance. This is how cmd/collector - which may be one of up to
// 10 independently scaled replicas - persists into the single store owned
// by cmd/api, without the two processes sharing memory.
type HTTPWriter struct {
	baseURL string
	client  *http.Client
}

// NewHTTPWriter returns a Writer that pushes to baseURL (e.g.
// "http://gpu-telemetry-api:8080").
func NewHTTPWriter(baseURL string, timeout time.Duration) *HTTPWriter {
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	return &HTTPWriter{
		baseURL: strings.TrimRight(baseURL, "/"),
		client:  &http.Client{Timeout: timeout},
	}
}

// Put sends e to the remote store, returning an error if it is rejected or
// unreachable so the collector can Nack the originating message.
func (w *HTTPWriter) Put(ctx context.Context, e Entry) error {
	body, err := json.Marshal(e)
	if err != nil {
		return fmt.Errorf("store: encode entry: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.baseURL+IngestPath, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("store: build ingest request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := w.client.Do(req)
	if err != nil {
		return fmt.Errorf("store: ingest request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("store: ingest rejected (%s): %s", resp.Status, strings.TrimSpace(string(msg)))
	}
	return nil
}
