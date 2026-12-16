// Package store holds parsed telemetry in memory and serves the queries the
// API gateway needs: list every GPU seen so far, and fetch one GPU's
// samples ordered by time with an optional inclusive [start, end] window.
package store

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"gputelemetry/internal/telemetry"
)

// Entry is one validated, typed telemetry datapoint, derived from a
// telemetry.Row.
type Entry struct {
	Timestamp  time.Time `json:"timestamp"`
	MetricName string    `json:"metric_name"`
	GPUID      string    `json:"gpu_id"`
	Device     string    `json:"device"`
	UUID       string    `json:"uuid"`
	ModelName  string    `json:"model_name"`
	Hostname   string    `json:"hostname"`
	Container  string    `json:"container,omitempty"`
	Pod        string    `json:"pod,omitempty"`
	Namespace  string    `json:"namespace,omitempty"`
	Value      float64   `json:"value"`
	LabelsRaw  string    `json:"labels_raw,omitempty"`
}

// GPU is a summary of one physical GPU, keyed by its (globally unique) UUID
// since gpu_id is only unique per host. ID is always equal to UUID - it's
// the REST resource identifier (matching the {id} path parameter in
// GET /api/v1/gpus/{id}/telemetry) and is carried as its own field, not
// just documented as "same as uuid", so API responses are self-describing.
type GPU struct {
	ID          string    `json:"id"`
	UUID        string    `json:"uuid"`
	GPUID       string    `json:"gpu_id"`
	Device      string    `json:"device"`
	ModelName   string    `json:"model_name"`
	Hostname    string    `json:"hostname"`
	FirstSeen   time.Time `json:"first_seen"`
	LastSeen    time.Time `json:"last_seen"`
	SampleCount int       `json:"sample_count"`
}

// ParseEntry validates and converts a telemetry.Row into an Entry. Rows
// are considered malformed - and rejected with a descriptive error rather
// than a panic or silent zero-value - when they are missing a UUID/metric
// name, or when Timestamp/Value don't parse. Callers (the collector) are
// expected to log and skip on error, not abort the consume loop.
func ParseEntry(row telemetry.Row) (Entry, error) {
	uuid := strings.TrimSpace(row.UUID)
	if uuid == "" {
		return Entry{}, fmt.Errorf("store: row missing uuid")
	}
	metric := strings.TrimSpace(row.MetricName)
	if metric == "" {
		return Entry{}, fmt.Errorf("store: row missing metric_name")
	}

	ts, err := time.Parse(time.RFC3339, strings.TrimSpace(row.Timestamp))
	if err != nil {
		return Entry{}, fmt.Errorf("store: invalid timestamp %q: %w", row.Timestamp, err)
	}

	value, err := strconv.ParseFloat(strings.TrimSpace(row.Value), 64)
	if err != nil {
		return Entry{}, fmt.Errorf("store: invalid value %q: %w", row.Value, err)
	}
	// NaN/Inf can't round-trip through JSON (encoding/json.Marshal errors on
	// them), so rejecting them here - the one place every row must pass
	// through before becoming an Entry - guarantees json.Marshal can never
	// fail on a stored value downstream (API responses, the HTTPWriter's
	// ingest POST body).
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return Entry{}, fmt.Errorf("store: invalid value %q: NaN/Inf are not allowed", row.Value)
	}

	return Entry{
		Timestamp:  ts,
		MetricName: metric,
		GPUID:      row.GPUID,
		Device:     row.Device,
		UUID:       uuid,
		ModelName:  row.ModelName,
		Hostname:   row.Hostname,
		Container:  row.Container,
		Pod:        row.Pod,
		Namespace:  row.Namespace,
		Value:      value,
		LabelsRaw:  row.LabelsRaw,
	}, nil
}
