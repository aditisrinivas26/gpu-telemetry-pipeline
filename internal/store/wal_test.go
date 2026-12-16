package store

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func tempWALPath(t *testing.T) string {
	t.Helper()
	return filepath.Join(t.TempDir(), "telemetry.wal")
}

func TestWALAppendThenReplayRoundTrips(t *testing.T) {
	path := tempWALPath(t)
	wal, err := OpenWAL(path)
	if err != nil {
		t.Fatalf("OpenWAL: %v", err)
	}

	e1 := entryAt("gpu-1", time.Date(2026, 12, 16, 20, 0, 0, 0, time.UTC), 1)
	e2 := entryAt("gpu-2", time.Date(2026, 12, 16, 20, 0, 1, 0, time.UTC), 2)
	if err := wal.Append(e1); err != nil {
		t.Fatalf("Append e1: %v", err)
	}
	if err := wal.Append(e2); err != nil {
		t.Fatalf("Append e2: %v", err)
	}
	if err := wal.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	dst := NewMemoryStore()
	n, err := ReplayWAL(path, dst)
	if err != nil {
		t.Fatalf("ReplayWAL: %v", err)
	}
	if n != 2 {
		t.Fatalf("want 2 entries replayed, got %d", n)
	}

	gpus, err := dst.ListGPUs(context.Background(), ListFilter{})
	if err != nil {
		t.Fatal(err)
	}
	if len(gpus) != 2 {
		t.Fatalf("want 2 GPUs after replay, got %d: %+v", len(gpus), gpus)
	}
}

func TestReplayWALMissingFileIsNotAnError(t *testing.T) {
	path := tempWALPath(t) // never created
	dst := NewMemoryStore()
	n, err := ReplayWAL(path, dst)
	if err != nil {
		t.Fatalf("want no error for a missing WAL (first run), got %v", err)
	}
	if n != 0 {
		t.Fatalf("want 0 entries replayed, got %d", n)
	}
}

func TestReplayWALSkipsTruncatedFinalLine(t *testing.T) {
	path := tempWALPath(t)
	wal, err := OpenWAL(path)
	if err != nil {
		t.Fatalf("OpenWAL: %v", err)
	}
	e := entryAt("gpu-1", time.Date(2026, 12, 16, 20, 0, 0, 0, time.UTC), 1)
	if err := wal.Append(e); err != nil {
		t.Fatal(err)
	}
	if err := wal.Close(); err != nil {
		t.Fatal(err)
	}
	// Simulate a crash mid-write: append a truncated, non-JSON final line.
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(`{"timestamp":"2026-12-16T20:00:01Z","metric_na`); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	dst := NewMemoryStore()
	n, err := ReplayWAL(path, dst)
	if err != nil {
		t.Fatalf("want a truncated final line to be skipped, not a fatal error, got %v", err)
	}
	if n != 1 {
		t.Fatalf("want the 1 complete entry before the truncated line replayed, got %d", n)
	}
}

// TestPersistentStoreSurvivesRestart is the core regression test for the
// "single in-memory instance" known limitation this adds a fix for:
// writing through a PersistentStore, then opening a *new* one against the
// same WAL path (simulating a process restart), must recover the exact
// same data without needing the original PersistentStore to still exist.
func TestPersistentStoreSurvivesRestart(t *testing.T) {
	path := tempWALPath(t)
	ctx := context.Background()

	first, _, err := NewPersistentStore(path)
	if err != nil {
		t.Fatalf("NewPersistentStore (first): %v", err)
	}
	e1 := entryAt("gpu-1", time.Date(2026, 12, 16, 20, 0, 0, 0, time.UTC), 1)
	e2 := entryAt("gpu-1", time.Date(2026, 12, 16, 20, 0, 1, 0, time.UTC), 2)
	if err := first.Put(ctx, e1); err != nil {
		t.Fatal(err)
	}
	if err := first.Put(ctx, e2); err != nil {
		t.Fatal(err)
	}
	if err := first.Close(); err != nil { // simulates the process exiting
		t.Fatalf("Close (first): %v", err)
	}

	second, replayed, err := NewPersistentStore(path)
	if err != nil {
		t.Fatalf("NewPersistentStore (second, after \"restart\"): %v", err)
	}
	defer second.Close()
	if replayed != 2 {
		t.Fatalf("want 2 entries replayed on restart, got %d", replayed)
	}

	entries, err := second.Query(ctx, "gpu-1", QueryFilter{})
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 2 {
		t.Fatalf("want 2 entries surviving the simulated restart, got %d: %+v", len(entries), entries)
	}
}

// TestPersistentStoreDedupeSurvivesAcrossRestart confirms the dedup
// semantics MemoryStore already guarantees for a single process still
// hold across a replay: retrying the exact same (uuid, metric_name,
// timestamp) after a simulated restart overwrites in place, same as it
// would have within one process's lifetime.
func TestPersistentStoreDedupeSurvivesAcrossRestart(t *testing.T) {
	path := tempWALPath(t)
	ctx := context.Background()
	ts := time.Date(2026, 12, 16, 20, 0, 0, 0, time.UTC)

	first, _, err := NewPersistentStore(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Put(ctx, entryAt("gpu-1", ts, 1)); err != nil {
		t.Fatal(err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}

	second, _, err := NewPersistentStore(path)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	// A retry of the exact same sample after the "restart".
	if err := second.Put(ctx, entryAt("gpu-1", ts, 99)); err != nil {
		t.Fatal(err)
	}

	entries, err := second.Query(ctx, "gpu-1", QueryFilter{})
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("want 1 entry (the retry deduped in place), got %d: %+v", len(entries), entries)
	}
	if entries[0].Value != 99 {
		t.Fatalf("want the retried value (99) to win, got %v", entries[0].Value)
	}
}
