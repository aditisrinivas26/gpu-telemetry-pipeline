package telemetry

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const sampleCSV = `timestamp,metric_name,gpu_id,device,uuid,modelName,Hostname,container,pod,namespace,value,labels_raw
2026-12-16T20:42:34Z,DCGM_FI_DEV_GPU_UTIL,0,nvidia0,GPU-aaa,NVIDIA H100,host-a,,,,0.0,"k=""v"""
2026-12-16T20:42:34Z,DCGM_FI_DEV_GPU_UTIL,1,nvidia1,GPU-bbb,NVIDIA H100,host-a,,,,100.0,"k=""v"""
this,line,has,too,few,columns
2026-12-16T20:42:35Z,DCGM_FI_DEV_GPU_UTIL,2,nvidia2,GPU-ccc,NVIDIA H100,host-a,,,,55.0,"k=""v"""
`

func writeTempCSV(t *testing.T, content string) string {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "sample.csv")
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLoadCSVSkipsMalformedRows(t *testing.T) {
	path := writeTempCSV(t, sampleCSV)

	result, err := LoadCSV(path)
	if err != nil {
		t.Fatalf("LoadCSV: %v", err)
	}
	if len(result.Rows) != 3 {
		t.Fatalf("want 3 good rows, got %d", len(result.Rows))
	}
	if result.Skipped != 1 {
		t.Fatalf("want 1 skipped row, got %d (%v)", result.Skipped, result.Errors)
	}
	if result.Rows[0].UUID != "GPU-aaa" || result.Rows[2].UUID != "GPU-ccc" {
		t.Fatalf("unexpected rows: %+v", result.Rows)
	}
}

func TestLoadCSVMissingFile(t *testing.T) {
	if _, err := LoadCSV("/no/such/file.csv"); err == nil {
		t.Fatal("expected error for missing file")
	}
}

func TestLoadCSVAllRowsBad(t *testing.T) {
	path := writeTempCSV(t, "timestamp,metric_name\nshort\n")
	if _, err := LoadCSV(path); err == nil {
		t.Fatal("expected error when no usable rows are found")
	}
}

func TestShardDistributesRowsWithoutOverlap(t *testing.T) {
	rows := make([]Row, 23)
	for i := range rows {
		rows[i] = Row{GPUID: fmt.Sprintf("gpu-%d", i), Hostname: fmt.Sprintf("host-%d", i%7)}
	}

	const shardCount = 4
	ownerCount := make(map[string]int) // GPUID -> number of shards it appeared in
	total := 0
	for shard := 0; shard < shardCount; shard++ {
		shardRows := Shard(rows, shard, shardCount)
		total += len(shardRows)
		for _, r := range shardRows {
			ownerCount[r.GPUID]++
		}
	}
	if total != len(rows) {
		t.Fatalf("shards must partition all rows exactly once: total=%d want=%d", total, len(rows))
	}
	for _, r := range rows {
		if ownerCount[r.GPUID] != 1 {
			t.Fatalf("row %s assigned to %d shards, want exactly 1", r.GPUID, ownerCount[r.GPUID])
		}
	}
}

// TestShardIsDeterministicByHostname is the regression test for switching
// from positional (row-index modulo) sharding to content-hash sharding: a
// row's shard must depend only on its Hostname (not on where it sits in the
// file), so interleaving another host's rows around it, or reordering the
// file entirely, can never move it to a different shard.
func TestShardIsDeterministicByHostname(t *testing.T) {
	const shardCount = 5

	rowFor := func(host, gpu string) Row { return Row{Hostname: host, GPUID: gpu} }

	// Every row for "host-a" must land in the same shard, interleaved
	// with plenty of other hosts' rows and regardless of order.
	orderingA := []Row{
		rowFor("host-a", "0"), rowFor("host-b", "0"), rowFor("host-a", "1"),
		rowFor("host-c", "0"), rowFor("host-a", "2"), rowFor("host-d", "0"),
	}
	orderingB := []Row{
		rowFor("host-d", "0"), rowFor("host-a", "2"), rowFor("host-c", "0"),
		rowFor("host-a", "1"), rowFor("host-b", "0"), rowFor("host-a", "0"),
	}

	shardOf := func(rows []Row, gpuID string) int {
		for shard := 0; shard < shardCount; shard++ {
			for _, r := range Shard(rows, shard, shardCount) {
				if r.Hostname == "host-a" && r.GPUID == gpuID {
					return shard
				}
			}
		}
		t.Fatalf("host-a/%s not found in any shard", gpuID)
		return -1
	}

	for _, gpu := range []string{"0", "1", "2"} {
		wantShard := shardOf(orderingA, gpu)
		gotShard := shardOf(orderingB, gpu)
		if gotShard != wantShard {
			t.Fatalf("host-a/%s landed in shard %d in one file ordering and shard %d in another", gpu, wantShard, gotShard)
		}
	}
}

func TestShardCountOneReturnsAllRows(t *testing.T) {
	rows := []Row{{GPUID: "0"}, {GPUID: "1"}}
	got := Shard(rows, 0, 1)
	if len(got) != len(rows) {
		t.Fatalf("want all rows, got %d", len(got))
	}
}

func TestLoadCSVCapsRetainedErrors(t *testing.T) {
	var b strings.Builder
	b.WriteString("timestamp,metric_name,gpu_id,device,uuid,modelName,Hostname,container,pod,namespace,value,labels_raw\n")
	b.WriteString("2026-12-16T00:00:00Z,m,0,nvidia0,u,model,h,,,,1,\n")
	for i := 0; i < MaxLoadErrors*3; i++ {
		b.WriteString("too,few\n")
	}
	path := filepath.Join(t.TempDir(), "bad.csv")
	if err := os.WriteFile(path, []byte(b.String()), 0o644); err != nil {
		t.Fatal(err)
	}
	res, err := LoadCSV(path)
	if err != nil {
		t.Fatal(err)
	}
	if res.Skipped != MaxLoadErrors*3 || len(res.Errors) != MaxLoadErrors || len(res.Rows) != 1 {
		t.Fatalf("skipped=%d errors=%d rows=%d", res.Skipped, len(res.Errors), len(res.Rows))
	}
}
