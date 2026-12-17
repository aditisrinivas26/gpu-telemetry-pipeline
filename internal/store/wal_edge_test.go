package store

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func walLine(t *testing.T, e Entry) string {
	t.Helper()
	b, err := json.Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	return string(b) + "\n"
}

// TestReplaySkipsCorruptionWithoutFailingStartup: garbage in the middle of
// the WAL, an over-long line (which bufio.Scanner used to turn into a fatal
// ErrTooLong - an api that could never start again), a uuid-less record and
// a torn final line are all skipped and counted; every valid entry around
// them is still replayed.
func TestReplaySkipsCorruptionWithoutFailingStartup(t *testing.T) {
	path := filepath.Join(t.TempDir(), "c.wal")
	ts := time.Date(2026, 12, 16, 0, 0, 0, 0, time.UTC)
	e := func(i int) Entry {
		return Entry{UUID: "g", MetricName: "m", Timestamp: ts.Add(time.Duration(i) * time.Second), Value: float64(i)}
	}
	var b strings.Builder
	b.WriteString(walLine(t, e(0)))
	b.WriteString("{not json at all\n")
	b.WriteString(walLine(t, e(1)))
	b.WriteString(strings.Repeat("x", 3*maxWALLine) + "\n") // over-long garbage
	b.WriteString(walLine(t, e(2)))
	b.WriteString(`{"metric_name":"no-uuid","value":1}` + "\n")
	b.WriteString("\n\n")
	b.WriteString(walLine(t, e(3)))
	b.WriteString(`{"uuid":"g","metric_na`) // torn final line, no newline
	if err := os.WriteFile(path, []byte(b.String()), 0o644); err != nil {
		t.Fatal(err)
	}

	ms := NewMemoryStore()
	n, skipped, err := replayWAL(path, ms)
	if err != nil {
		t.Fatalf("replay failed (an api would crash-loop on this file): %v", err)
	}
	if n != 4 || skipped != 4 {
		t.Fatalf("replayed=%d skipped=%d, want 4 and 4", n, skipped)
	}
}

// TestTornTailIsCompactedAwayBeforeNewAppends: a WAL holding only a torn
// partial line (crash during the very first append) must not glue that
// fragment onto the next good entry. Previously compaction only ran when
// at least one entry replayed, so the fragment stayed and the next append
// became unparseable on the following restart.
func TestTornTailIsCompactedAwayBeforeNewAppends(t *testing.T) {
	path := filepath.Join(t.TempDir(), "t.wal")
	if err := os.WriteFile(path, []byte(`{"uuid":"g","metric_name":"m","val`), 0o644); err != nil {
		t.Fatal(err)
	}
	ps, n, err := NewPersistentStore(path)
	if err != nil || n != 0 {
		t.Fatalf("open: n=%d err=%v", n, err)
	}
	good := Entry{UUID: "g", MetricName: "m", Timestamp: time.Date(2026, 12, 16, 0, 0, 0, 0, time.UTC), Value: 1}
	if err := ps.Put(context.Background(), good); err != nil {
		t.Fatal(err)
	}
	_ = ps.Close()

	ps2, n, err := NewPersistentStore(path)
	if err != nil {
		t.Fatal(err)
	}
	defer ps2.Close()
	if n != 1 {
		raw, _ := os.ReadFile(path)
		t.Fatalf("the entry written after a torn tail was lost on replay (replayed %d); file: %q", n, raw)
	}
}

// TestLargeWALReplayIsBoundedByRetention replays a WAL far larger than the
// retention window and checks memory-relevant state stays bounded and the
// post-replay compaction shrinks the file to what's retained. (A literal
// 2 GB file is impractical in a unit test; the code path is identical.)
func TestLargeWALReplayIsBoundedByRetention(t *testing.T) {
	if testing.Short() {
		t.Skip("writes ~30 MB")
	}
	path := filepath.Join(t.TempDir(), "big.wal")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	ts := time.Date(2026, 12, 16, 0, 0, 0, 0, time.UTC)
	var buf bytes.Buffer
	const total, gpus, keep = 200_000, 10, 1000
	for i := 0; i < total; i++ {
		e := Entry{UUID: string(rune('a' + i%gpus)), MetricName: "m", Timestamp: ts.Add(time.Duration(i) * time.Millisecond), Value: 1, LabelsRaw: strings.Repeat("l", 60)}
		b, _ := json.Marshal(e)
		buf.Write(b)
		buf.WriteByte('\n')
	}
	if _, err := f.Write(buf.Bytes()); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	before := int64(buf.Len())

	ps, n, err := NewPersistentStore(path, WithMaxSamplesPerGPU(keep))
	if err != nil {
		t.Fatal(err)
	}
	defer ps.Close()
	if n != total {
		t.Fatalf("replayed %d, want %d", n, total)
	}
	if got := len(ps.AllEntries()); got != gpus*keep {
		t.Fatalf("retained %d entries, want %d", got, gpus*keep)
	}
	fi, _ := os.Stat(path)
	if fi.Size()*10 > before {
		t.Fatalf("post-replay compaction did not shrink the WAL: %d -> %d bytes", before, fi.Size())
	}
}
