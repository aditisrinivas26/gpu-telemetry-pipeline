package telemetry

import (
	"encoding/csv"
	"fmt"
	"hash/fnv"
	"io"
	"os"
)

// LoadResult is the outcome of reading a CSV file: the rows that parsed
// cleanly plus any lines that didn't, so callers can log a warning without
// aborting the whole load over a handful of bad rows.
type LoadResult struct {
	Rows    []Row
	Skipped int
	// Errors holds the first MaxLoadErrors per-line errors (Skipped is the
	// full count): enough to diagnose a bad file without an arbitrarily
	// malformed one growing this slice without bound.
	Errors []error
}

// MaxLoadErrors caps LoadResult.Errors.
const MaxLoadErrors = 100

func (r *LoadResult) skip(err error) {
	r.Skipped++
	if len(r.Errors) < MaxLoadErrors {
		r.Errors = append(r.Errors, err)
	}
}

// LoadCSV reads every data row (the header, if present, is detected and
// skipped) from path into memory. The source files here are a few thousand
// rows, so loading the whole thing up front is simple and fast; it also
// means the streaming loop never has to touch disk again.
func LoadCSV(path string) (*LoadResult, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("telemetry: open %s: %w", path, err)
	}
	defer f.Close()

	reader := csv.NewReader(f)
	reader.FieldsPerRecord = -1 // tolerate ragged rows; validated per-record below

	result := &LoadResult{}
	lineNum := 0
	for {
		rec, err := reader.Read()
		if err == io.EOF {
			break
		}
		lineNum++
		if err != nil {
			result.skip(fmt.Errorf("line %d: %w", lineNum, err))
			continue
		}
		if lineNum == 1 && isHeader(rec) {
			continue
		}
		row, err := rowFromRecord(rec)
		if err != nil {
			result.skip(fmt.Errorf("line %d: %w", lineNum, err))
			continue
		}
		result.Rows = append(result.Rows, row)
	}

	if len(result.Rows) == 0 {
		return result, fmt.Errorf("telemetry: no usable rows found in %s", path)
	}
	return result, nil
}

// shardKey returns the value a row is sharded by: Hostname, so a whole
// host's GPUs always stream from the same shard (mirroring how a real DCGM
// exporter is deployed one-per-host), falling back to gpu_id for the
// unusual case of a row with no Hostname.
func shardKey(r Row) string {
	if r.Hostname != "" {
		return r.Hostname
	}
	return r.GPUID
}

func shardIndexFor(key string, shardCount int) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return int(h.Sum32() % uint32(shardCount))
}

// Shard returns the subset of rows this shard owns, assigned deterministically
// by hashing each row's shardKey modulo shardCount. This is how multiple
// streamer instances (shardCount, up to 10) split one CSV file's rows
// between them without double-streaming any row. Hashing on content -
// rather than each row's position in the file - means a given host/GPU
// always streams from the same shard, regardless of file order and stable
// across re-runs, which a positional (row-index modulo shardCount) scheme
// would not guarantee if the CSV were ever regenerated in a different order.
func Shard(rows []Row, shardIndex, shardCount int) []Row {
	if shardCount <= 1 {
		return rows
	}
	shardIndex = ((shardIndex % shardCount) + shardCount) % shardCount
	var out []Row
	for _, r := range rows {
		if shardIndexFor(shardKey(r), shardCount) == shardIndex {
			out = append(out, r)
		}
	}
	return out
}
