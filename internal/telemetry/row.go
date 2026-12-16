// Package telemetry reads DCGM-style GPU telemetry rows from CSV and drives
// the continuous streaming loop used by cmd/streamer. The on-the-wire
// message payload published to the queue is the same CSV row encoding used
// by the source file, which keeps producer and consumer in lockstep without
// a separate schema definition.
package telemetry

import (
	"bytes"
	"encoding/csv"
	"fmt"
	"strings"
)

// Columns lists the CSV header fields in order, matching the DCGM exporter
// schema: timestamp,metric_name,gpu_id,device,uuid,modelName,Hostname,
// container,pod,namespace,value,labels_raw.
var Columns = []string{
	"timestamp", "metric_name", "gpu_id", "device", "uuid", "modelName",
	"Hostname", "container", "pod", "namespace", "value", "labels_raw",
}

// Row is one telemetry datapoint. Field types stay as strings (mirroring
// the raw CSV) so the streamer can forward rows verbatim except for
// Timestamp; validation/type-conversion into a stored record happens on the
// collector side, which is where malformed input is actually handled.
type Row struct {
	Timestamp  string
	MetricName string
	GPUID      string
	Device     string
	UUID       string
	ModelName  string
	Hostname   string
	Container  string
	Pod        string
	Namespace  string
	Value      string
	LabelsRaw  string
}

func (r Row) fields() []string {
	return []string{
		r.Timestamp, r.MetricName, r.GPUID, r.Device, r.UUID, r.ModelName,
		r.Hostname, r.Container, r.Pod, r.Namespace, r.Value, r.LabelsRaw,
	}
}

// rowFromRecord builds a Row from a CSV record, which must have exactly
// len(Columns) fields.
func rowFromRecord(rec []string) (Row, error) {
	if len(rec) != len(Columns) {
		return Row{}, fmt.Errorf("telemetry: expected %d columns, got %d", len(Columns), len(rec))
	}
	return Row{
		Timestamp:  rec[0],
		MetricName: rec[1],
		GPUID:      rec[2],
		Device:     rec[3],
		UUID:       rec[4],
		ModelName:  rec[5],
		Hostname:   rec[6],
		Container:  rec[7],
		Pod:        rec[8],
		Namespace:  rec[9],
		Value:      rec[10],
		LabelsRaw:  rec[11],
	}, nil
}

// Encode serializes the row as a single CSV record, matching the quoting
// rules of the source file so DecodeRow can round-trip it exactly.
func (r Row) Encode() ([]byte, error) {
	var buf bytes.Buffer
	w := csv.NewWriter(&buf)
	if err := w.Write(r.fields()); err != nil {
		return nil, err
	}
	w.Flush()
	if err := w.Error(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// DecodeRow parses a single CSV-encoded telemetry record, as produced by
// Row.Encode.
func DecodeRow(data []byte) (Row, error) {
	reader := csv.NewReader(bytes.NewReader(data))
	reader.FieldsPerRecord = len(Columns)
	rec, err := reader.Read()
	if err != nil {
		return Row{}, fmt.Errorf("telemetry: decode row: %w", err)
	}
	return rowFromRecord(rec)
}

func isHeader(rec []string) bool {
	if len(rec) == 0 {
		return false
	}
	return strings.EqualFold(strings.TrimSpace(rec[0]), "timestamp")
}
