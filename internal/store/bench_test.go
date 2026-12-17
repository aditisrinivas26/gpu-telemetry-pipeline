package store

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"gputelemetry/internal/telemetry"
)

func benchEntries(n, gpus int) []Entry {
	base := time.Date(2026, 12, 16, 0, 0, 0, 0, time.UTC)
	out := make([]Entry, n)
	for i := range out {
		out[i] = Entry{
			Timestamp: base.Add(time.Duration(i) * time.Millisecond), MetricName: "DCGM_FI_DEV_GPU_UTIL",
			UUID: fmt.Sprintf("GPU-%04d", i%gpus), GPUID: "0", Hostname: "host", ModelName: "NVIDIA H100", Value: float64(i % 100),
		}
	}
	return out
}

func BenchmarkParseEntry(b *testing.B) {
	row := telemetry.Row{Timestamp: "2026-12-16T20:00:00.123456789Z", MetricName: "DCGM_FI_DEV_GPU_UTIL", UUID: "GPU-1", Value: "42.5"}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := ParseEntry(row); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkEntryJSONMarshal(b *testing.B) {
	e := benchEntries(1, 1)[0]
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_, _ = json.Marshal(e)
	}
}

// BenchmarkMemoryStorePutInOrder: the common case - each GPU's samples
// arrive in timestamp order, so insertion is an append (plus eviction once
// the per-GPU cap is reached). 152 GPUs matches the sample dataset.
func BenchmarkMemoryStorePutInOrder(b *testing.B) {
	s := NewMemoryStore()
	entries := benchEntries(1_000_000, 152)
	ctx := context.Background()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = s.Put(ctx, entries[i%len(entries)])
	}
}

// BenchmarkMemoryStorePutOutOfOrder: every sample lands in the middle of a
// full 10,000-entry history, the worst case for the sorted-slice layout
// (an O(n) copy per insert).
func BenchmarkMemoryStorePutOutOfOrder(b *testing.B) {
	s := NewMemoryStore()
	ctx := context.Background()
	full := benchEntries(DefaultMaxSamplesPerGPU, 1)
	for _, e := range full {
		e.Timestamp = e.Timestamp.Add(time.Duration(len(full)) * time.Millisecond)
		_ = s.Put(ctx, e)
	}
	mid := full[0].Timestamp.Add(time.Duration(len(full)) * time.Millisecond * 3 / 2)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		e := full[0]
		e.Timestamp = mid.Add(time.Duration(i) * time.Nanosecond)
		_ = s.Put(ctx, e)
	}
}

func BenchmarkMemoryStorePutBatch100(b *testing.B) {
	s := NewMemoryStore()
	entries := benchEntries(1_000_000, 152)
	ctx := context.Background()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		off := (i * 100) % (len(entries) - 100)
		_ = s.PutBatch(ctx, entries[off:off+100])
	}
	b.ReportMetric(float64(b.N*100)/b.Elapsed().Seconds(), "entries/s")
}

// BenchmarkPersistentStorePut: one fsync per entry - the durability cost
// of the original per-entry ingest path. Dominated by the disk, not Go.
func BenchmarkPersistentStorePut(b *testing.B) {
	ps, _, err := NewPersistentStore(filepath.Join(b.TempDir(), "b.wal"))
	if err != nil {
		b.Fatal(err)
	}
	defer ps.Close()
	entries := benchEntries(100_000, 152)
	ctx := context.Background()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := ps.Put(ctx, entries[i%len(entries)]); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "entries/s")
}

// BenchmarkPersistentStorePutBatch100: group commit - one write + fsync per
// 100 entries. Compare entries/s with BenchmarkPersistentStorePut.
func BenchmarkPersistentStorePutBatch100(b *testing.B) {
	ps, _, err := NewPersistentStore(filepath.Join(b.TempDir(), "b.wal"))
	if err != nil {
		b.Fatal(err)
	}
	defer ps.Close()
	entries := benchEntries(100_000, 152)
	ctx := context.Background()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		off := (i * 100) % (len(entries) - 100)
		if err := ps.PutBatch(ctx, entries[off:off+100]); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(b.N*100)/b.Elapsed().Seconds(), "entries/s")
}
