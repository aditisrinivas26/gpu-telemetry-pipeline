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
	"sync"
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
//
// encoding/csv allocates a 4 KiB bufio buffer per csv.Writer, and the
// original Encode made a new Writer for every row - 4.3 KB of garbage per
// message on a path that runs once per published row. The Writer (and the
// bytes.Buffer it flushes into) are pooled instead; only the returned
// slice is allocated. See BenchmarkRowEncode.
func (r Row) Encode() ([]byte, error) {
	enc := encoderPool.Get().(*rowEncoder)
	defer encoderPool.Put(enc)
	enc.buf.Reset()
	if err := enc.w.Write(r.fields()); err != nil {
		return nil, err
	}
	enc.w.Flush()
	if err := enc.w.Error(); err != nil {
		return nil, err
	}
	return bytes.Clone(enc.buf.Bytes()), nil
}

type rowEncoder struct {
	buf bytes.Buffer
	w   *csv.Writer
}

var encoderPool = sync.Pool{New: func() any {
	e := &rowEncoder{}
	e.w = csv.NewWriter(&e.buf)
	return e
}}

// DecodeRow parses a single CSV-encoded telemetry record, as produced by
// Row.Encode.
//
// Like Encode, it reuses pooled csv.Readers rather than allocating a new
// one (and its 4 KiB buffer) per message. A pooled reader is only put back
// when it is provably empty: its InputOffset advanced by exactly len(data),
// i.e. this record consumed the whole input and nothing is left buffered
// to leak into the next call. Any error is re-parsed with a fresh reader so
// the error text (which includes a line number) is exactly what a
// one-shot reader reports, never a line count accumulated across messages.
func DecodeRow(data []byte) (Row, error) {
	dec := decoderPool.Get().(*rowDecoder)
	start := dec.r.InputOffset()
	dec.src.Reset(data)
	rec, err := dec.r.Read()
	if err != nil || dec.r.InputOffset()-start != int64(len(data)) {
		// Error, or trailing data after the first record: don't reuse
		// this reader. A trailing record isn't an error (matching the
		// original one-shot behavior), so keep the parsed record.
		if err != nil {
			return decodeRowOneShot(data)
		}
	} else {
		defer decoderPool.Put(dec)
	}
	return rowFromRecord(rec)
}

func decodeRowOneShot(data []byte) (Row, error) {
	reader := csv.NewReader(bytes.NewReader(data))
	reader.FieldsPerRecord = len(Columns)
	rec, err := reader.Read()
	if err != nil {
		return Row{}, fmt.Errorf("telemetry: decode row: %w", err)
	}
	return rowFromRecord(rec)
}

type rowDecoder struct {
	src *bytes.Reader
	r   *csv.Reader
}

var decoderPool = sync.Pool{New: func() any {
	d := &rowDecoder{src: bytes.NewReader(nil)}
	d.r = csv.NewReader(d.src)
	d.r.FieldsPerRecord = len(Columns)
	// The record slice is reused across reads; rowFromRecord copies the
	// field strings out of it, so nothing retains the slice itself.
	d.r.ReuseRecord = true
	return d
}}

func isHeader(rec []string) bool {
	if len(rec) == 0 {
		return false
	}
	return strings.EqualFold(strings.TrimSpace(rec[0]), "timestamp")
}
