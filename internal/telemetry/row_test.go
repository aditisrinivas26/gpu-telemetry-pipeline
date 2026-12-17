package telemetry

import (
	"bytes"
	"fmt"
	"sync"
	"testing"
)

func TestEncodeDecodeRoundTrip(t *testing.T) {
	row := Row{
		Timestamp:  "2026-12-16T20:42:34Z",
		MetricName: "DCGM_FI_DEV_GPU_UTIL",
		GPUID:      "0",
		Device:     "nvidia0",
		UUID:       "GPU-5fd4f087-86f3-7a43-b711-4771313afc50",
		ModelName:  "NVIDIA H100 80GB HBM3",
		Hostname:   "mtv5-dgx1-hgpu-031",
		Value:      "0.0",
		LabelsRaw:  `DCGM_FI_DRIVER_VERSION="535.129.03",device="nvidia0"`,
	}

	data, err := row.Encode()
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	got, err := DecodeRow(data)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if got != row {
		t.Fatalf("round trip mismatch:\n got  %+v\n want %+v", got, row)
	}
}

func TestDecodeRowWrongColumnCount(t *testing.T) {
	if _, err := DecodeRow([]byte("a,b,c\n")); err == nil {
		t.Fatal("expected error for wrong column count")
	}
}

func TestRowFromRecordColumnCountMismatch(t *testing.T) {
	_, err := rowFromRecord([]string{"only", "two"})
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestIsHeader(t *testing.T) {
	if !isHeader([]string{"timestamp", "metric_name"}) {
		t.Fatal("expected header row to be detected")
	}
	if isHeader([]string{"2026-12-16T20:42:34Z", "DCGM_FI_DEV_GPU_UTIL"}) {
		t.Fatal("data row misidentified as header")
	}
	if isHeader(nil) {
		t.Fatal("empty record misidentified as header")
	}
}

// TestDecodeRowPooledReaderNeverLeaksAcrossCalls exercises the pooled
// csv.Reader path with inputs that could poison a reused reader: a message
// carrying two records, a malformed one, one without a trailing newline,
// and a quoted multi-line field - each interleaved with normal rows that
// must still decode exactly.
func TestDecodeRowPooledReaderNeverLeaksAcrossCalls(t *testing.T) {
	good := Row{Timestamp: "t", MetricName: "m", GPUID: "0", UUID: "u", Hostname: "h", Value: "1",
		LabelsRaw: `a="1",b="2"` + "\nsecond line"}
	goodData, err := good.Encode()
	if err != nil {
		t.Fatal(err)
	}
	other := good
	other.UUID = "other"
	otherData, _ := other.Encode()

	inputs := [][]byte{
		append(append([]byte{}, otherData...), goodData...), // two records in one message
		[]byte("a,b,\"unterminated\n"),                      // malformed
		[]byte("too,few,fields\n"),                          // wrong field count
		bytes.TrimSuffix(goodData, []byte("\n")),            // no trailing newline
	}
	for round := 0; round < 50; round++ {
		for i, in := range inputs {
			got, err := DecodeRow(in)
			want, wantErr := decodeRowOneShot(in)
			if (err == nil) != (wantErr == nil) || got != want {
				t.Fatalf("round %d input %d: pooled=(%+v, %v) one-shot=(%+v, %v)", round, i, got, err, want, wantErr)
			}
			if err != nil && err.Error() != wantErr.Error() {
				t.Fatalf("error text drifted: %q vs %q", err, wantErr)
			}
			row, err := DecodeRow(goodData)
			if err != nil || row != good {
				t.Fatalf("round %d after input %d: good row decoded as %+v, %v", round, i, row, err)
			}
		}
	}
}

func TestEncodeIsSafeForConcurrentUse(t *testing.T) {
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				r := Row{Timestamp: fmt.Sprint(i), MetricName: "m", UUID: fmt.Sprintf("u%d", g), Value: "1", LabelsRaw: `x="y"`}
				data, err := r.Encode()
				if err != nil {
					t.Error(err)
					return
				}
				back, err := DecodeRow(data)
				if err != nil || back != r {
					t.Errorf("round trip mismatch: %+v vs %+v (%v)", back, r, err)
					return
				}
			}
		}(g)
	}
	wg.Wait()
}
