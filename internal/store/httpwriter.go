package store

import (
	"bytes"
	"context"
	"crypto/tls"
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

// MaxIngestBatch is the most entries one ingest request may carry. A
// collector batches at most this many (see cmd/collector --batch-size);
// the API rejects larger arrays with 413 so a single request can't pin an
// unbounded amount of memory.
const MaxIngestBatch = 1000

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
	return NewHTTPWriterTLS(baseURL, timeout, nil)
}

// NewHTTPWriterTLS is NewHTTPWriter with a TLS client configuration (for an
// https:// baseURL; tlsCfg presents the client certificate the api's
// ingest endpoint requires when internal TLS is on).
func NewHTTPWriterTLS(baseURL string, timeout time.Duration, tlsCfg *tls.Config) *HTTPWriter {
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	// A dedicated Transport rather than http.DefaultTransport: the default
	// keeps only 2 idle connections per host, but one collector runs a
	// goroutine per owned partition (up to 10) all POSTing to the same API
	// host concurrently. With 2 idle slots, every request beyond the second
	// opens a fresh TCP connection and closes it afterwards - connection
	// churn that shows up as TIME_WAIT buildup and a handshake per request
	// at high rates. 32 comfortably covers a collector's concurrency.
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConns = 64
	transport.MaxIdleConnsPerHost = 32
	if tlsCfg != nil {
		// Clone: an HTTP/2-capable Transport appends "h2" to its
		// TLSClientConfig.NextProtos in place, which would silently change
		// the caller's shared config for every other client using it
		// (found by TestIngestRequiresClientCertWithTLS: a later HTTP/1-only
		// client then negotiated h2 and choked on the frames).
		transport.TLSClientConfig = tlsCfg.Clone()
	}
	return &HTTPWriter{
		baseURL: strings.TrimRight(baseURL, "/"),
		client:  &http.Client{Timeout: timeout, Transport: transport},
	}
}

// Put sends e to the remote store, returning an error if it is rejected or
// unreachable so the collector can Nack the originating message.
func (w *HTTPWriter) Put(ctx context.Context, e Entry) error {
	body, err := json.Marshal(e)
	if err != nil {
		return fmt.Errorf("store: encode entry: %w", err)
	}
	return w.post(ctx, body)
}

// PutBatch sends every entry in one POST as a JSON array (the ingest
// endpoint accepts either a single object or an array; see
// internal/apiserver's ingest handler and MaxIngestBatch). One request per
// batch instead of per entry removes what is otherwise the collector's
// dominant per-message cost: an HTTP round trip plus JSON framing. A
// rejected batch returns an error and the caller Nacks all of it.
func (w *HTTPWriter) PutBatch(ctx context.Context, entries []Entry) error {
	if len(entries) == 0 {
		return nil
	}
	body, err := json.Marshal(entries)
	if err != nil {
		return fmt.Errorf("store: encode batch: %w", err)
	}
	return w.post(ctx, body)
}

func (w *HTTPWriter) post(ctx context.Context, body []byte) error {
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
