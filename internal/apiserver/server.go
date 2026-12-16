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
)

// New builds the HTTP handler for the API gateway. reader serves the public
// query endpoints; writer backs the internal ingest endpoint collectors
// call. Both are typically the same *store.MemoryStore instance.
func New(reader store.Reader, writer store.Writer) http.Handler {
	s := &server{reader: reader, writer: writer}

	mux := http.NewServeMux()
	mux.HandleFunc("GET "+pathListGPUs, s.listGPUs)
	mux.HandleFunc("GET "+pathTelemetry, s.getTelemetry)
	mux.HandleFunc("GET "+pathGPUSummary, s.getGPUSummary)
	mux.HandleFunc("GET "+pathFleetSummary, s.getFleetSummary)
	mux.HandleFunc("POST "+pathIngest, s.ingest)
	mux.HandleFunc("GET "+pathHealthz, s.healthz)
	return withRequestLogging(mux)
}

type server struct {
	reader store.Reader
	writer store.Writer
}
