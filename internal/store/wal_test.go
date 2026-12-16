package store

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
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

func walLineCount(t *testing.T, path string) int {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(data) == 0 {
		return 0
	}
	n := 0
	for _, b := range data {
		if b == '\n' {
			n++
		}
	}
	return n
}

// TestCompactShrinksFileToRetainedEntries is the core regression test for
// WAL growth: writing far more entries than end up retained (duplicate
// retries MemoryStore dedupes in place, and samples it evicts via
// --max-samples-per-gpu) must leave the *file* reflecting only what's
// actually retained after Compact, not the full history of everything
// ever appended - and a replay of that compacted file must reconstruct
// the exact same state a replay of the original, uncompacted file would
// have.
func TestCompactShrinksFileToRetainedEntries(t *testing.T) {
	path := tempWALPath(t)
	ctx := context.Background()
	ps, _, err := NewPersistentStore(path, WithMaxSamplesPerGPU(3))
	if err != nil {
		t.Fatal(err)
	}
	defer ps.Close()

	base := time.Date(2026, 12, 16, 20, 0, 0, 0, time.UTC)
	// 10 distinct samples on one GPU, with maxSamples=3 evicting all but
	// the last 3, plus 5 duplicate retries of the same (uuid, metric_name,
	// timestamp) collapsed in place - 15 Appends, far more than the 3
	// entries that should actually remain retained.
	for i := 0; i < 10; i++ {
		if err := ps.Put(ctx, entryAt("gpu-1", base.Add(time.Duration(i)*time.Minute), float64(i))); err != nil {
			t.Fatal(err)
		}
	}
	lastTS := base.Add(9 * time.Minute)
	for i := 0; i < 5; i++ {
		if err := ps.Put(ctx, entryAt("gpu-1", lastTS, float64(100+i))); err != nil {
			t.Fatal(err)
		}
	}

	before := walLineCount(t, path)
	if before < 15 {
		t.Fatalf("test setup: want at least 15 appended lines before compacting, got %d", before)
	}

	if err := ps.Compact(); err != nil {
		t.Fatalf("Compact: %v", err)
	}

	after := walLineCount(t, path)
	if after != 3 {
		t.Fatalf("want exactly the 3 retained entries after Compact, got %d lines", after)
	}

	// A replay of the compacted file must reconstruct identical state to
	// what's live right now.
	replayed := NewMemoryStore(WithMaxSamplesPerGPU(3))
	n, err := ReplayWAL(path, replayed)
	if err != nil {
		t.Fatalf("ReplayWAL of compacted file: %v", err)
	}
	if n != 3 {
		t.Fatalf("want 3 entries replayed from the compacted file, got %d", n)
	}
	gotEntries, err := replayed.Query(ctx, "gpu-1", QueryFilter{})
	if err != nil {
		t.Fatal(err)
	}
	wantEntries, err := ps.Query(ctx, "gpu-1", QueryFilter{})
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(gotEntries) != fmt.Sprint(wantEntries) {
		t.Fatalf("replay of compacted file produced different entries:\n got  %+v\n want %+v", gotEntries, wantEntries)
	}
}

// TestNewPersistentStoreCompactsAfterReplay confirms NewPersistentStore's
// automatic post-replay compaction actually shrinks the file (not just
// that it doesn't error), so the WAL's growth is bounded across restarts
// with no configuration needed.
func TestNewPersistentStoreCompactsAfterReplay(t *testing.T) {
	path := tempWALPath(t)
	ctx := context.Background()

	first, _, err := NewPersistentStore(path)
	if err != nil {
		t.Fatal(err)
	}
	ts := time.Date(2026, 12, 16, 20, 0, 0, 0, time.UTC)
	// 5 retries of the exact same sample: 5 appended lines, 1 retained entry.
	for i := 0; i < 5; i++ {
		if err := first.Put(ctx, entryAt("gpu-1", ts, float64(i))); err != nil {
			t.Fatal(err)
		}
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	beforeRestart := walLineCount(t, path)
	if beforeRestart != 5 {
		t.Fatalf("test setup: want 5 appended lines before the simulated restart, got %d", beforeRestart)
	}

	second, replayed, err := NewPersistentStore(path)
	if err != nil {
		t.Fatalf("NewPersistentStore (second, after \"restart\"): %v", err)
	}
	defer second.Close()
	if replayed != 5 {
		t.Fatalf("want 5 entries replayed (from the pre-compaction file), got %d", replayed)
	}

	afterAutoCompact := walLineCount(t, path)
	if afterAutoCompact != 1 {
		t.Fatalf("want the automatic post-replay compaction to shrink the file to 1 (the single retained entry), got %d lines", afterAutoCompact)
	}
}

// TestCompactSurvivesStaleTempFileFromAPriorCrash simulates the one
// interrupted state Compact's crash-safety argument allows: a prior
// process crashed after writing+closing the temp file but before (or
// during) the rename that would have consumed it, leaving a
// ".compact.tmp" file alongside an untouched, still-valid original WAL.
// NewPersistentStore must still start up correctly (replaying the
// original, ignoring the stale temp file, then cleaning it up) rather
// than being confused by its presence.
func TestCompactSurvivesStaleTempFileFromAPriorCrash(t *testing.T) {
	path := tempWALPath(t)
	ctx := context.Background()

	first, _, err := NewPersistentStore(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Put(ctx, entryAt("gpu-1", time.Date(2026, 12, 16, 20, 0, 0, 0, time.UTC), 1)); err != nil {
		t.Fatal(err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}

	// Simulate the crash: a leftover temp file with unrelated/garbage
	// contents, as if a prior Compact got partway through writing it.
	if err := os.WriteFile(path+".compact.tmp", []byte("not valid json\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	second, replayed, err := NewPersistentStore(path)
	if err != nil {
		t.Fatalf("NewPersistentStore with a stale .compact.tmp present: %v", err)
	}
	defer second.Close()
	if replayed != 1 {
		t.Fatalf("want the 1 entry from the original, untouched WAL replayed, got %d", replayed)
	}
	if _, err := os.Stat(path + ".compact.tmp"); !os.IsNotExist(err) {
		t.Fatalf("want the stale temp file cleaned up, got stat err=%v", err)
	}
}

// TestPersistentStoreConcurrentPutAndCompact is the regression test for
// the exact race PersistentStore.mu exists to close: Put and Compact
// running concurrently (via -race) must never lose a write that was
// already durably Appended before Compact's snapshot - either a given
// Put's entry is fully applied (in the WAL *and* in memory) before
// Compact's snapshot is taken, or Compact blocks until it is. There is no
// "appended to the old file but missing from the new one" window to lose
// a concurrent write in.
func TestPersistentStoreConcurrentPutAndCompact(t *testing.T) {
	path := tempWALPath(t)
	ctx := context.Background()
	ps, _, err := NewPersistentStore(path)
	if err != nil {
		t.Fatal(err)
	}
	defer ps.Close()

	const n = 100
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		base := time.Date(2026, 12, 16, 20, 0, 0, 0, time.UTC)
		for i := 0; i < n; i++ {
			e := entryAt(fmt.Sprintf("gpu-%d", i), base.Add(time.Duration(i)*time.Second), float64(i))
			if err := ps.Put(ctx, e); err != nil {
				t.Errorf("Put %d: %v", i, err)
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 10; i++ {
			if err := ps.Compact(); err != nil {
				t.Errorf("Compact: %v", err)
			}
		}
	}()
	wg.Wait()

	gpus, err := ps.ListGPUs(ctx, ListFilter{})
	if err != nil {
		t.Fatal(err)
	}
	if len(gpus) != n {
		t.Fatalf("want all %d concurrent Puts reflected in memory, got %d GPUs", n, len(gpus))
	}

	// The file, whatever its state when the last Compact or Put landed,
	// must still replay to the exact same live state - the real
	// assertion that nothing was lost to the race, not just that memory
	// looks right.
	replayed := NewMemoryStore()
	if _, err := ReplayWAL(path, replayed); err != nil {
		t.Fatalf("ReplayWAL after concurrent Put/Compact: %v", err)
	}
	replayedGPUs, err := replayed.ListGPUs(ctx, ListFilter{})
	if err != nil {
		t.Fatal(err)
	}
	if len(replayedGPUs) != n {
		t.Fatalf("want the WAL to still replay to all %d GPUs after concurrent Put/Compact, got %d", n, len(replayedGPUs))
	}
}
