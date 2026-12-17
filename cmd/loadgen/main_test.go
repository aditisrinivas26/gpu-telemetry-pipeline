package main

import (
	"testing"
	"time"
)

func TestParseBytes(t *testing.T) {
	for in, want := range map[string]int64{"2GB": 2 << 30, "1.5mb": 3 << 19, "10KB": 10 << 10, "512": 512, " 100 MB ": 100 << 20} {
		got, err := parseBytes(in)
		if err != nil || got != want {
			t.Errorf("parseBytes(%q) = %d, %v; want %d", in, got, err, want)
		}
	}
	for _, bad := range []string{"", "GB", "-1MB", "lots"} {
		if _, err := parseBytes(bad); err == nil {
			t.Errorf("parseBytes(%q) accepted", bad)
		}
	}
}

// TestPipelineSmoke runs a small self-contained pipeline end to end - real
// broker, the production collector consume loop, real ingest handler -
// and checks every published message was stored exactly once.
func TestPipelineSmoke(t *testing.T) {
	for _, wal := range []bool{false, true} {
		cfg := config{
			mode: "pipeline", messages: 5000, producers: 2, publishBatch: 50,
			collectors: 2, partitions: 4, bufferSize: 256, batchSize: 100,
			gpus: 16, maxSamples: 10000, wal: wal, walDir: t.TempDir(), topic: "smoke",
		}
		start := time.Now()
		res, err := runPipeline(cfg)
		if err != nil {
			t.Fatalf("wal=%v: %v", wal, err)
		}
		if res.Published < 5000 || res.Stored != res.Published {
			t.Fatalf("wal=%v: published %d, stored %d", wal, res.Published, res.Stored)
		}
		if wal && res.WALBytes == 0 {
			t.Fatal("WAL run wrote nothing to disk")
		}
		t.Logf("wal=%v: %d msgs in %v", wal, res.Stored, time.Since(start))
	}
}
