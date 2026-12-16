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

// New builds the HTTP handler for the API gateway. reader serves the public
// query endpoints; writer backs the internal ingest endpoint collectors
// call. Both are typically the same *store.MemoryStore instance. apiKey,
// if non-empty, requires a matching `X-API-Key` header on the public
// query endpoints (see requireAPIKey); empty (the default) disables auth
// entirely, preserving the documented zero-config workflow.
func New(reader store.Reader, writer store.Writer, apiKey string) http.Handler {
	s := &server{reader: reader, writer: writer}

	mux := http.NewServeMux()
	mux.Handle("GET "+pathListGPUs, requireAPIKey(apiKey, http.HandlerFunc(s.listGPUs)))
	mux.Handle("GET "+pathTelemetry, requireAPIKey(apiKey, http.HandlerFunc(s.getTelemetry)))
	mux.Handle("GET "+pathGPUSummary, requireAPIKey(apiKey, http.HandlerFunc(s.getGPUSummary)))
	mux.Handle("GET "+pathFleetSummary, requireAPIKey(apiKey, http.HandlerFunc(s.getFleetSummary)))
	mux.HandleFunc("POST "+pathIngest, s.ingest) // internal, not behind apiKey - see requireAPIKey's doc comment
	mux.HandleFunc("GET "+pathHealthz, s.healthz)
	mux.HandleFunc("GET "+pathLivez, s.livez)
	return withRequestLogging(mux)
}

type server struct {
	reader store.Reader
	writer store.Writer
}
