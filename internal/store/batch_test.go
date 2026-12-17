package store

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"
)

func batchOf(uuid string, n int, base time.Time) []Entry {
	out := make([]Entry, n)
	for i := range out {
		out[i] = Entry{UUID: uuid, MetricName: "m", Timestamp: base.Add(time.Duration(i) * time.Second), Value: float64(i)}
	}
	return out
}

func TestMemoryStorePutBatchMatchesSequentialPuts(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 12, 16, 0, 0, 0, 0, time.UTC)
	entries := append(batchOf("a", 5, base), batchOf("b", 3, base)...)
	entries = append(entries, entries[0]) // a duplicate retry inside the batch

	batched := NewMemoryStore(WithMaxSamplesPerGPU(4))
	if err := batched.PutBatch(ctx, entries); err != nil {
		t.Fatal(err)
	}
	seq := NewMemoryStore(WithMaxSamplesPerGPU(4))
	for _, e := range entries {
		_ = seq.Put(ctx, e)
	}
	for _, id := range []string{"a", "b"} {
		got, _ := batched.Query(ctx, id, QueryFilter{})
		want, _ := seq.Query(ctx, id, QueryFilter{})
		if len(got) != len(want) {
			t.Fatalf("%s: batch kept %d, sequential kept %d", id, len(got), len(want))
		}
		for i := range got {
			if got[i] != want[i] {
				t.Fatalf("%s[%d]: %+v != %+v", id, i, got[i], want[i])
			}
		}
	}

	// All-or-nothing validation: one bad entry rejects the batch untouched.
	fresh := NewMemoryStore()
	err := fresh.PutBatch(ctx, []Entry{{UUID: "ok", MetricName: "m"}, {MetricName: "no-uuid"}})
	if !errors.Is(err, errMissingUUID) {
		t.Fatalf("got %v", err)
	}
	if gpus, _ := fresh.ListGPUs(ctx, ListFilter{}); len(gpus) != 0 {
		t.Fatal("partial batch applied")
	}
}

func TestPersistentStorePutBatchSurvivesRestart(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "t.wal")
	ps, _, err := NewPersistentStore(path)
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 12, 16, 0, 0, 0, 0, time.UTC)
	if err := ps.PutBatch(ctx, batchOf("gpu", 50, base)); err != nil {
		t.Fatal(err)
	}
	if err := ps.PutBatch(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if err := ps.PutBatch(ctx, []Entry{{MetricName: "no-uuid"}}); err == nil {
		t.Fatal("uuid-less batch accepted")
	}
	_ = ps.Close()

	ps2, replayed, err := NewPersistentStore(path)
	if err != nil {
		t.Fatal(err)
	}
	defer ps2.Close()
	if replayed != 50 {
		t.Fatalf("replayed %d, want 50", replayed)
	}
	if got, _ := ps2.Query(ctx, "gpu", QueryFilter{}); len(got) != 50 {
		t.Fatalf("after restart: %d entries", len(got))
	}
}

// plainWriter implements only Writer, to exercise PutAll's fallback.
type plainWriter struct{ puts int }

func (p *plainWriter) Put(ctx context.Context, e Entry) error {
	if e.UUID == "" {
		return errMissingUUID
	}
	p.puts++
	return nil
}

func TestPutAll(t *testing.T) {
	ctx := context.Background()
	pw := &plainWriter{}
	if err := PutAll(ctx, pw, []Entry{{UUID: "a"}, {UUID: "b"}}); err != nil || pw.puts != 2 {
		t.Fatalf("fallback: %d puts, %v", pw.puts, err)
	}
	if err := PutAll(ctx, pw, []Entry{{UUID: "c"}, {}, {UUID: "d"}}); err == nil || pw.puts != 3 {
		t.Fatalf("fallback should stop at first error: %d puts, %v", pw.puts, err)
	}
	ms := NewMemoryStore()
	var _ BatchWriter = ms
	var _ BatchWriter = (*PersistentStore)(nil)
	var _ BatchWriter = (*HTTPWriter)(nil)
	if err := PutAll(ctx, ms, batchOf("x", 3, time.Now())); err != nil {
		t.Fatal(err)
	}
}

func TestPageWalksEveryEntryOnce(t *testing.T) {
	ctx := context.Background()
	s := NewMemoryStore()
	base := time.Date(2026, 12, 16, 0, 0, 0, 0, time.UTC)
	for _, g := range []string{"c", "a", "b"} {
		_ = s.PutBatch(ctx, batchOf(g, 7, base))
	}
	seen := map[string]int{}
	cursor, pages := "", 0
	for {
		page, next, done := s.Page(cursor, 4)
		pages++
		for _, e := range page {
			seen[e.UUID+e.Timestamp.String()]++
		}
		if done {
			break
		}
		cursor = next
	}
	if len(seen) != 21 || pages != 6 {
		t.Fatalf("paged %d distinct entries in %d pages, want 21 in 6", len(seen), pages)
	}
	for k, n := range seen {
		if n != 1 {
			t.Fatalf("%s seen %d times", k, n)
		}
	}
	if page, _, done := NewMemoryStore().Page("", 10); len(page) != 0 || !done {
		t.Fatal("empty store page")
	}
}
