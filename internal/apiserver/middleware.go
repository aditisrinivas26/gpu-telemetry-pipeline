package apiserver

import (
	"crypto/rand"
	"encoding/hex"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"gputelemetry/internal/metrics"
)

// statusRecorder captures the status code a handler wrote so middleware can
// log it; http.ResponseWriter has no getter for it.
type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(status int) {
	r.status = status
	r.ResponseWriter.WriteHeader(status)
}

// withRequestLogging logs one line per request (method, path, status,
// duration). The level depends on what the request is, so the default INFO
// level carries signal rather than volume:
//
//   - probes (/healthz, /livez): DEBUG when healthy, INFO otherwise. A 503
//     from /healthz is the *expected* result during a graceful shutdown's
//     drain window, so it must not read as an ERROR (observed live: a
//     planned pod deletion logged a string of ERROR lines). /livez's own
//     handler already WARNs when the store doesn't answer.
//   - internal ingest (POST /internal/v1/telemetry): DEBUG on success - it
//     is called once per collector batch, thousands of times a second at
//     scale - and by status otherwise.
//   - everything else, by status: 5xx ERROR; 4xx WARN, except 401/404,
//     which are routine client outcomes (a missing key, an unknown GPU id)
//     and stay at INFO; 2xx/3xx on the public API INFO.
func withRequestLogging(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Correlate a request across Envoy's access log and this one:
		// reuse an incoming X-Request-ID (Envoy sets one) or mint one, and
		// echo it back.
		id := r.Header.Get("X-Request-ID")
		if id == "" || len(id) > 128 {
			id = newRequestID()
		}
		w.Header().Set("X-Request-ID", id)
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		start := time.Now()
		next.ServeHTTP(rec, r)
		slog.Log(r.Context(), requestLogLevel(r.URL.Path, rec.status), "request",
			"method", r.Method, "path", r.URL.Path, "status", rec.status, "duration", time.Since(start), "request_id", id)
	})
}

func newRequestID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// withMetrics records http_requests_total and request latency by route
// pattern (not raw path, so GPU ids don't explode cardinality).
func withMetrics(reg *metrics.Registry, next http.Handler) http.Handler {
	requests := reg.NewCounter("gpu_telemetry_api_http_requests_total", "HTTP requests by route and status code.", "route", "code")
	latency := reg.NewHistogram("gpu_telemetry_api_http_request_duration_seconds", "HTTP request latency by route.", metrics.DefaultLatencyBuckets, "route")
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		start := time.Now()
		next.ServeHTTP(rec, r)
		route := r.Pattern // set by ServeMux on this same request
		if route == "" {
			route = "unmatched"
		}
		requests.Inc(route, strconv.Itoa(rec.status))
		latency.Observe(time.Since(start).Seconds(), route)
	})
}

func requestLogLevel(path string, status int) slog.Level {
	switch {
	case path == pathHealthz || path == pathLivez:
		if status >= 400 {
			return slog.LevelInfo
		}
		return slog.LevelDebug
	case status >= 500:
		return slog.LevelError
	case status >= 400 && status != http.StatusUnauthorized && status != http.StatusNotFound:
		return slog.LevelWarn
	case path == pathIngest && status < 400:
		return slog.LevelDebug
	default:
		return slog.LevelInfo
	}
}
