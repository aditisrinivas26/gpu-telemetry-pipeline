package telemetry

import "testing"

var benchRow = Row{
	Timestamp: "2026-12-16T20:00:00.123456789Z", MetricName: "DCGM_FI_DEV_GPU_UTIL", GPUID: "0",
	Device: "nvidia0", UUID: "GPU-5fd4f087-86f3-7a43-b711-4771313afc50", ModelName: "NVIDIA H100 80GB HBM3",
	Hostname: "mtv5-dgx1-hgpu-031", Value: "42", LabelsRaw: `DCGM_FI_DRIVER_VERSION="535.129.03",Hostname="mtv5-dgx1-hgpu-031"`,
}

// BenchmarkRowEncode / BenchmarkDecodeRow: the CSV wire format's cost on
// the streamer and collector respectively (encoding/csv, per message).
func BenchmarkRowEncode(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := benchRow.Encode(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDecodeRow(b *testing.B) {
	data, _ := benchRow.Encode()
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := DecodeRow(data); err != nil {
			b.Fatal(err)
		}
	}
}
