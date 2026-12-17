package telemetry

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// A real dcgm-exporter excerpt (format as emitted by nvidia/dcgm-exporter).
const exporterSample = `# HELP DCGM_FI_DEV_GPU_UTIL GPU utilization (in %).
# TYPE DCGM_FI_DEV_GPU_UTIL gauge
DCGM_FI_DEV_GPU_UTIL{gpu="0",UUID="GPU-5fd4f087-86f3-7a43-b711-4771313afc50",device="nvidia0",modelName="NVIDIA H100 80GB HBM3",Hostname="mtv5-dgx1-hgpu-031",DCGM_FI_DRIVER_VERSION="535.129.03",container="trainer",namespace="ml",pod="job-0"} 87
DCGM_FI_DEV_GPU_TEMP{gpu="1",UUID="GPU-bc7a12ab",device="nvidia1",modelName="NVIDIA H100 80GB HBM3",Hostname="mtv5-dgx1-hgpu-031",note="say \"hi\""} 41.5 1765900000000
# TYPE go_goroutines gauge
go_goroutines 12
DCGM_FI_DEV_BROKEN{gpu="0" 1
DCGM_FI_DEV_POWER_USAGE{gpu="2",UUID="GPU-x"} notanumber
`

func TestParseDCGMExporter(t *testing.T) {
	ts := time.Date(2026, 12, 17, 9, 0, 0, 0, time.UTC)
	rows, skipped := ParseDCGMExporter(strings.NewReader(exporterSample), ts)
	if len(rows) != 2 || skipped != 2 {
		t.Fatalf("rows=%d skipped=%d, want 2 and 2", len(rows), skipped)
	}
	r := rows[0]
	if r.MetricName != "DCGM_FI_DEV_GPU_UTIL" || r.GPUID != "0" || r.UUID != "GPU-5fd4f087-86f3-7a43-b711-4771313afc50" ||
		r.Device != "nvidia0" || r.ModelName != "NVIDIA H100 80GB HBM3" || r.Hostname != "mtv5-dgx1-hgpu-031" ||
		r.Container != "trainer" || r.Namespace != "ml" || r.Pod != "job-0" || r.Value != "87" || r.Timestamp != "2026-12-17T09:00:00Z" {
		t.Fatalf("row mapping wrong: %+v", r)
	}
	if !strings.Contains(r.LabelsRaw, `DCGM_FI_DRIVER_VERSION="535.129.03"`) {
		t.Fatalf("labels_raw: %q", r.LabelsRaw)
	}
	if rows[1].Value != "41.5" {
		t.Fatalf("value with trailing timestamp: %q", rows[1].Value)
	}
	// Rows must survive the wire format and the collector's validation.
	data, _ := rows[1].Encode()
	if back, err := DecodeRow(data); err != nil || back != rows[1] {
		t.Fatalf("round trip: %+v %v", back, err)
	}
}

func TestScrapeDCGMExporter(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte(exporterSample)) }))
	defer srv.Close()
	rows, skipped, err := ScrapeDCGMExporter(context.Background(), NewScrapeClient(time.Second, nil), srv.URL)
	if err != nil || len(rows) != 2 || skipped != 2 {
		t.Fatalf("rows=%d skipped=%d err=%v", len(rows), skipped, err)
	}
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Error(w, "x", 500) }))
	defer bad.Close()
	if _, _, err := ScrapeDCGMExporter(context.Background(), NewScrapeClient(time.Second, nil), bad.URL); err == nil {
		t.Fatal("expected error on 500")
	}
}
