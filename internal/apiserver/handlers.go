package apiserver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"gputelemetry/internal/store"
)

// maxIngestBodyBytes bounds the size of a single POST /internal/v1/telemetry
// body. A single telemetry.Row-derived store.Entry serializes to a few
// hundred bytes at most, so a full store.MaxIngestBatch (1000) batch is
// well under 1 MiB; 4 MiB is generous headroom while still making the
// endpoint immune to an oversized/pathological request body.
const maxIngestBodyBytes = 4 << 20

// ErrorResponse is the JSON body returned for every non-2xx response.
type ErrorResponse struct {
	Error string `json:"error" example:"gpu not found"`
}

// listGPUs godoc
//
//	@Summary		List all GPUs
//	@Description	Return every GPU for which telemetry data is available, optionally filtered by hostname and/or model_name.
//	@Tags			gpus
//	@Produce		json
//	@Param			hostname	query		string	false	"Exact hostname filter"
//	@Param			model_name	query		string	false	"Exact model_name filter"
//	@Success		200	{array}		store.GPU
//	@Failure		500	{object}	apiserver.ErrorResponse
//	@Router			/api/v1/gpus [get]
func (s *server) listGPUs(w http.ResponseWriter, r *http.Request) {
	filter := store.ListFilter{
		Hostname:  queryParam(r, "hostname"),
		ModelName: queryParam(r, "model_name"),
	}
	gpus, err := s.reader.ListGPUs(r.Context(), filter)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, gpus)
}

// getTelemetry godoc
//
//	@Summary		Query telemetry by GPU
//	@Description	Return telemetry entries for a specific GPU, ordered by time, optionally restricted to an inclusive [start_time, end_time] window (RFC3339 / ISO-8601), an exact metric_name, and/or the oldest-first limit entries.
//	@Tags			gpus
//	@Produce		json
//	@Param			id			path		string	true	"GPU uuid, or gpu_id if it unambiguously identifies one GPU"
//	@Param			start_time	query		string	false	"Inclusive RFC3339 lower bound" format(date-time)
//	@Param			end_time	query		string	false	"Inclusive RFC3339 upper bound" format(date-time)
//	@Param			metric_name	query		string	false	"Exact metric name filter, e.g. DCGM_FI_DEV_GPU_UTIL"
//	@Param			limit		query		int		false	"Max number of entries to return (must be a positive integer)"
//	@Success		200			{array}		store.Entry
//	@Failure		400			{object}	apiserver.ErrorResponse	"invalid id, start_time, end_time, or limit"
//	@Failure		404			{object}	apiserver.ErrorResponse	"no telemetry recorded for this GPU"
//	@Failure		409			{object}	apiserver.ErrorResponse	"id is a gpu_id shared by more than one GPU; query by uuid instead"
//	@Failure		500			{object}	apiserver.ErrorResponse
//	@Router			/api/v1/gpus/{id}/telemetry [get]
func (s *server) getTelemetry(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if id == "" {
		writeError(w, http.StatusBadRequest, errors.New("missing gpu id"))
		return
	}

	filter, err := parseQueryFilter(r, true)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}

	entries, err := s.reader.Query(r.Context(), id, filter)
	if err != nil {
		writeQueryError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, entries)
}

// getGPUSummary godoc
//
//	@Summary		Per-GPU metric statistics
//	@Description	Return per-metric statistics (count, min, max, avg, latest_value, latest_timestamp) for one GPU, optionally restricted to an inclusive [start_time, end_time] window and/or an exact metric_name.
//	@Tags			gpus
//	@Produce		json
//	@Param			id			path		string	true	"GPU uuid, or gpu_id if it unambiguously identifies one GPU"
//	@Param			start_time	query		string	false	"Inclusive RFC3339 lower bound" format(date-time)
//	@Param			end_time	query		string	false	"Inclusive RFC3339 upper bound" format(date-time)
//	@Param			metric_name	query		string	false	"Exact metric name filter, e.g. DCGM_FI_DEV_GPU_UTIL"
//	@Success		200			{object}	store.GPUSummary
//	@Failure		400			{object}	apiserver.ErrorResponse	"invalid id, start_time or end_time"
//	@Failure		404			{object}	apiserver.ErrorResponse	"no telemetry recorded for this GPU"
//	@Failure		409			{object}	apiserver.ErrorResponse	"id is a gpu_id shared by more than one GPU; query by uuid instead"
//	@Failure		500			{object}	apiserver.ErrorResponse
//	@Router			/api/v1/gpus/{id}/summary [get]
func (s *server) getGPUSummary(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if id == "" {
		writeError(w, http.StatusBadRequest, errors.New("missing gpu id"))
		return
	}

	filter, err := parseQueryFilter(r, false)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}

	summary, err := s.reader.Summary(r.Context(), id, filter)
	if err != nil {
		writeQueryError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, summary)
}

// getFleetSummary godoc
//
//	@Summary		Fleet-wide overview
//	@Description	Return a fleet-wide overview: total GPUs, total hosts, total samples, breakdowns by hostname and model_name, and hotspots (highest latest value) for key metrics.
//	@Tags			fleet
//	@Produce		json
//	@Success		200	{object}	store.FleetSummary
//	@Failure		500	{object}	apiserver.ErrorResponse
//	@Router			/api/v1/fleet/summary [get]
func (s *server) getFleetSummary(w http.ResponseWriter, r *http.Request) {
	summary, err := s.reader.FleetSummary(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, summary)
}

// ingest is called by cmd/collector instances to persist parsed entries:
// either one JSON object (one store.Entry, the original contract) or a JSON
// array of up to store.MaxIngestBatch entries (store.HTTPWriter.PutBatch),
// applied with one store.PutAll call - one fsync for the whole batch when
// the store is WAL-backed. It is not part of the documented public API and
// deliberately carries no swag annotations so swag init excludes it.
func (s *server) ingest(w http.ResponseWriter, r *http.Request) {
	if s.ingestNeedsCert && (r.TLS == nil || len(r.TLS.VerifiedChains) == 0) {
		writeError(w, http.StatusUnauthorized, errors.New("ingest requires a verified client certificate (mutual TLS)"))
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxIngestBodyBytes)
	// Pre-size from Content-Length (bounded by the limit) so a batch body
	// is read into one allocation instead of io.ReadAll's repeated
	// doubling - io.ReadAll was 13% of all bytes allocated under
	// cmd/loadgen. Falls back to growing for chunked requests.
	var buf bytes.Buffer
	if n := r.ContentLength; n > 0 && n <= maxIngestBodyBytes {
		buf.Grow(int(n) + bytes.MinRead)
	}
	_, err := buf.ReadFrom(r.Body)
	body := buf.Bytes()
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			writeError(w, http.StatusRequestEntityTooLarge, err)
			return
		}
		writeError(w, http.StatusBadRequest, err)
		return
	}

	var entries []store.Entry
	trimmed := bytes.TrimLeft(body, " \t\r\n")
	if len(trimmed) > 0 && trimmed[0] == '[' {
		if err := json.Unmarshal(trimmed, &entries); err != nil {
			writeError(w, http.StatusBadRequest, err)
			return
		}
		if len(entries) > store.MaxIngestBatch {
			writeError(w, http.StatusRequestEntityTooLarge, fmt.Errorf("batch of %d entries exceeds the limit of %d", len(entries), store.MaxIngestBatch))
			return
		}
	} else {
		var e store.Entry
		if err := json.Unmarshal(trimmed, &e); err != nil {
			writeError(w, http.StatusBadRequest, err)
			return
		}
		entries = []store.Entry{e}
	}

	if err := store.PutAll(r.Context(), s.writer, entries); err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	slog.Debug("ingested", "entries", len(entries))
	w.WriteHeader(http.StatusAccepted)
}

// healthz godoc
//
//	@Summary		Health check
//	@Description	Liveness/readiness probe endpoint.
//	@Tags			ops
//	@Produce		plain
//	@Success		200	{string}	string	"ok"
//	@Router			/healthz [get]
func (s *server) healthz(w http.ResponseWriter, r *http.Request) {
	if s.ready != nil && !s.ready() {
		// Draining for shutdown (see cmd/api --drain-delay): failing
		// readiness first takes this pod out of the Service's endpoints
		// while it is still fully able to serve the requests already
		// routed to it.
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte("draining"))
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

// livez godoc
//
//	@Summary		Liveness check
//	@Description	Deeper than /healthz: actually calls into the store, rather than just confirming the HTTP listener is up. /healthz would still report "ok" even if the store's internal lock were wedged, since it never touches the store at all; this does, so a livenessProbe here (unlike one on /healthz) can actually observe that specific hang - via this request simply never completing, since MemoryStore's lock itself isn't ctx-aware, so the probe's own timeoutSeconds (not this handler) is what bounds the wait.
//	@Tags			ops
//	@Produce		plain
//	@Success		200	{string}	string	"alive"
//	@Failure		503	{string}	string	"stalled"
//	@Router			/livez [get]
func (s *server) livez(w http.ResponseWriter, r *http.Request) {
	// ctx is passed through for API consistency with every other reader
	// call, but MemoryStore's lock isn't itself ctx-aware (an uncontended
	// RLock is effectively instant, so it's never needed one); a genuine
	// deadlock here blocks this handler until the probe's own
	// timeoutSeconds gives up, which is what actually bounds it.
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if _, err := s.reader.ListGPUs(ctx, store.ListFilter{}); err != nil {
		slog.Warn("livez: store did not answer within the bound", "err", err)
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte("stalled"))
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("alive"))
}

// writeQueryError maps the store's sentinel errors (shared by Query and
// Summary) onto their documented HTTP status codes.
func writeQueryError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, store.ErrGPUNotFound):
		writeError(w, http.StatusNotFound, err)
	case errors.Is(err, store.ErrAmbiguousGPUID):
		writeError(w, http.StatusConflict, err)
	default:
		writeError(w, http.StatusInternalServerError, err)
	}
}

// queryParam reads name from r's query string, treating an
// empty-or-whitespace-only value the same as an absent one.
func queryParam(r *http.Request, name string) string {
	return strings.TrimSpace(r.URL.Query().Get(name))
}

// parseQueryFilter builds a store.QueryFilter from start_time, end_time,
// metric_name and (when allowLimit) limit query parameters, validating
// each. limit, if present, must be a positive integer.
func parseQueryFilter(r *http.Request, allowLimit bool) (store.QueryFilter, error) {
	start, err := parseTimeParam(r, "start_time")
	if err != nil {
		return store.QueryFilter{}, err
	}
	end, err := parseTimeParam(r, "end_time")
	if err != nil {
		return store.QueryFilter{}, err
	}
	if start != nil && end != nil && start.After(*end) {
		return store.QueryFilter{}, fmt.Errorf("start_time (%s) must not be after end_time (%s)", start.Format(time.RFC3339), end.Format(time.RFC3339))
	}

	filter := store.QueryFilter{Start: start, End: end, MetricName: queryParam(r, "metric_name")}

	if allowLimit {
		raw := queryParam(r, "limit")
		if raw != "" {
			limit, err := strconv.Atoi(raw)
			if err != nil {
				return store.QueryFilter{}, fmt.Errorf("invalid limit %q: must be a positive integer", raw)
			}
			if limit <= 0 {
				return store.QueryFilter{}, fmt.Errorf("invalid limit %q: must be > 0", raw)
			}
			filter.Limit = limit
		}
	}

	return filter, nil
}

func parseTimeParam(r *http.Request, name string) (*time.Time, error) {
	raw := queryParam(r, name)
	if raw == "" {
		return nil, nil
	}
	t, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		return nil, fmt.Errorf("invalid %s %q: must be RFC3339: %w", name, raw, err)
	}
	return &t, nil
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(body); err != nil {
		slog.Warn("encode response failed", "err", err)
	}
}

func writeError(w http.ResponseWriter, status int, err error) {
	writeJSON(w, status, ErrorResponse{Error: err.Error()})
}
