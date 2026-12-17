// Package apiserver implements the REST API Gateway: it serves the two
// public endpoints (list GPUs, query one GPU's telemetry) from a
// store.Reader, and an internal ingest endpoint collectors push parsed
// telemetry to, backed by a store.Writer.
//
// The public endpoints are documented with swaggo/swag annotations directly
// on their handler functions (see handlers.go); `make openapi` runs
// `swag init` against those annotations to (re)generate api/swagger.json
// and api/swagger.yaml, so the spec can't drift from the code it describes.
// The internal ingest endpoint carries no swag annotations and is therefore
// excluded from the generated spec.
package apiserver

import (
	"net/http"

	"gputelemetry/internal/metrics"
	"gputelemetry/internal/store"
)

const (
	pathListGPUs     = "/api/v1/gpus"
	pathTelemetry    = "/api/v1/gpus/{id}/telemetry"
	pathGPUSummary   = "/api/v1/gpus/{id}/summary"
	pathFleetSummary = "/api/v1/fleet/summary"
	pathIngest       = store.IngestPath
	pathHealthz      = "/healthz"
	pathLivez        = "/livez"
)

// Option configures optional behavior of New.
type Option func(*server)

// WithReadiness makes /healthz report 503 "draining" whenever ready returns
// false. cmd/api uses it to fail readiness at the start of a graceful
// shutdown, before it stops accepting connections (see --drain-delay).
func WithReadiness(ready func() bool) Option {
	return func(s *server) { s.ready = ready }
}

// WithBearerAuth requires (or, together with an API key, accepts) an
// OAuth 2.0 / OIDC JWT bearer token on the public query endpoints,
// validated by v (typically an *oidc.Verifier). nil disables it.
func WithBearerAuth(v TokenVerifier) Option {
	return func(s *server) { s.bearer = v }
}

// WithIngestClientCert makes the internal ingest endpoint require a
// verified TLS client certificate (mutual TLS). With internal TLS enabled
// this is what authenticates collectors (and api standbys forwarding
// writes): the endpoint is no longer protected only by NetworkPolicy.
func WithIngestClientCert(required bool) Option {
	return func(s *server) { s.ingestNeedsCert = required }
}

// WithMetrics records per-route request counts and latencies into reg and
// serves reg at GET /metrics (unauthenticated, like the probes; restrict it
// with networkPolicy in production).
func WithMetrics(reg *metrics.Registry) Option {
	return func(s *server) { s.metrics = reg }
}

// New builds the HTTP handler for the API gateway. reader serves the public
// query endpoints; writer backs the internal ingest endpoint collectors
// call. Both are typically the same *store.MemoryStore instance. apiKey,
// if non-empty, requires a matching `X-API-Key` header on the public
// query endpoints (see requireAuth); empty (the default) and no
// WithBearerAuth disables auth entirely, preserving the documented
// zero-config workflow.
func New(reader store.Reader, writer store.Writer, apiKey string, opts ...Option) http.Handler {
	s := &server{reader: reader, writer: writer}
	for _, opt := range opts {
		opt(s)
	}
	auth := func(h http.HandlerFunc) http.Handler { return requireAuth(apiKey, s.bearer, h) }

	mux := http.NewServeMux()
	mux.Handle("GET "+pathListGPUs, auth(s.listGPUs))
	mux.Handle("GET "+pathTelemetry, auth(s.getTelemetry))
	mux.Handle("GET "+pathGPUSummary, auth(s.getGPUSummary))
	mux.Handle("GET "+pathFleetSummary, auth(s.getFleetSummary))
	mux.HandleFunc("POST "+pathIngest, s.ingest) // internal, not behind auth - see requireAuth's doc comment
	mux.HandleFunc("GET "+pathHealthz, s.healthz)
	mux.HandleFunc("GET "+pathLivez, s.livez)
	var h http.Handler = mux
	if s.metrics != nil {
		mux.Handle("GET /metrics", s.metrics.Handler())
		h = withMetrics(s.metrics, h)
	}
	return withRequestLogging(h)
}

type server struct {
	reader store.Reader
	writer store.Writer
	ready  func() bool
	bearer TokenVerifier

	ingestNeedsCert bool
	metrics         *metrics.Registry
}
