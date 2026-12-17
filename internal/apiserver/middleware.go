package apiserver

import (
	"log/slog"
	"net/http"
	"time"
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
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		start := time.Now()
		next.ServeHTTP(rec, r)
		slog.Log(r.Context(), requestLogLevel(r.URL.Path, rec.status), "request",
			"method", r.Method, "path", r.URL.Path, "status", rec.status, "duration", time.Since(start))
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
