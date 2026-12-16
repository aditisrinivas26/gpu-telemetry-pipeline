package telemetry

import "testing"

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
