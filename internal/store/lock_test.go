package store

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

// TestSecondStoreWaitsForFirstToClose reproduces the overlap observed live
// when an api pod is deleted: the replacement starts while the old process
// is still draining and writing. The second store must not replay (or
// compact) until the first has closed, and must then see every entry the
// first wrote - including ones written while the second was waiting.
func TestSecondStoreWaitsForFirstToClose(t *testing.T) {
	path := filepath.Join(t.TempDir(), "t.wal")
	ctx := context.Background()
	base := time.Date(2026, 12, 16, 0, 0, 0, 0, time.UTC)

	first, _, err := NewPersistentStore(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := first.PutBatch(ctx, batchOf("gpu", 10, base)); err != nil {
		t.Fatal(err)
	}

	type opened struct {
		ps       *PersistentStore
		replayed int
		err      error
	}
	result := make(chan opened, 1)
	go func() {
		ps, n, err := NewPersistentStore(path)
		result <- opened{ps, n, err}
	}()

	select {
	case <-result:
		t.Fatal("second store opened while the first still held the WAL")
	case <-time.After(300 * time.Millisecond):
	}
	// The old process keeps writing while draining.
	if err := first.PutBatch(ctx, batchOf("gpu", 5, base.Add(time.Hour))); err != nil {
		t.Fatal(err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}

	select {
	case r := <-result:
		if r.err != nil {
			t.Fatal(r.err)
		}
		defer r.ps.Close()
		if r.replayed != 15 {
			t.Fatalf("successor replayed %d entries, want all 15 written by its predecessor", r.replayed)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("second store never acquired the lock after the first closed")
	}
}

func TestWALLockTimeout(t *testing.T) {
	old := WALLockTimeout
	WALLockTimeout = 100 * time.Millisecond
	defer func() { WALLockTimeout = old }()

	path := filepath.Join(t.TempDir(), "t.wal")
	first, _, err := NewPersistentStore(path)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	if _, _, err := NewPersistentStore(path); err == nil {
		t.Fatal("expected a lock timeout while another store holds the WAL")
	}
}
