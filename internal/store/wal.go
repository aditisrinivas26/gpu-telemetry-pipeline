package store

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sync"
)

// WAL durably persists every telemetry entry to an append-only file and
// replays it at startup, so an API restart doesn't lose telemetry already
// ingested - the "single in-memory instance" known limitation this
// project has carried since Entry 4. Deliberately stdlib-only
// (encoding/json + os), not an embedded database: go.mod has stayed
// dependency-free since the very first pass, and a full persistent query
// engine is a much bigger change than what "survives a restart" actually
// needs - MemoryStore's binary-search range queries, dedup and retention
// logic are already correct and covered by their own tests; this just
// makes sure a restart can rebuild the same in-memory state rather than
// starting from zero.
//
// Known limitation: the file only ever grows (one line per Put, including
// retried/duplicate writes store.MemoryStore itself would dedupe). A
// long-running deployment would eventually want periodic compaction
// (rewrite the file from a live snapshot, dropping entries MemoryStore has
// already evicted via --max-samples-per-gpu) - not implemented here, since
// it's a meaningfully bigger piece of work than "survive an ordinary
// restart", which is what was asked for.
type WAL struct {
	mu sync.Mutex
	f  *os.File
}

// OpenWAL opens (creating if necessary) the WAL file at path for
// appending, without replaying its existing contents - call ReplayWAL
// first if you want those applied to a store (NewPersistentStore does
// both, in the right order).
func OpenWAL(path string) (*WAL, error) {
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, fmt.Errorf("store: open wal %s: %w", path, err)
	}
	return &WAL{f: f}, nil
}

// Append durably writes e to the WAL, returning only once it's fsync'd to
// disk. That's the point of a write-ahead log: a crash immediately after
// a successful Append can never lose e, even if it was never applied to
// the in-memory store (PersistentStore.Put always Appends before updating
// its MemoryStore, so replay on the next start picks it back up either
// way).
func (w *WAL) Append(e Entry) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	data, err := json.Marshal(e)
	if err != nil {
		return fmt.Errorf("store: wal encode: %w", err)
	}
	data = append(data, '\n')
	if _, err := w.f.Write(data); err != nil {
		return fmt.Errorf("store: wal write: %w", err)
	}
	return w.f.Sync()
}

// Close flushes and closes the underlying file.
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.f.Close()
}

// ReplayWAL reads every entry previously Appended to the WAL file at path
// and Puts each into dst, in the order they were written (so dedup/
// retention/overwrite semantics during replay match live operation
// exactly, since it's the same MemoryStore.Put doing the work either way).
// Returns how many entries were replayed. A missing file is not an error -
// it just means there's nothing to replay yet (e.g. the very first run).
// A truncated final line (a crash mid-Append) is skipped, not fatal -
// every entry before it is still replayed; Append's fsync means that
// situation is already as rare as this kind of durability can make it.
func ReplayWAL(path string, dst Writer) (int, error) {
	f, err := os.Open(path)
	if os.IsNotExist(err) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("store: open wal %s for replay: %w", path, err)
	}
	defer f.Close()

	ctx := context.Background()
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 1<<20)
	count := 0
	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}
		var e Entry
		if err := json.Unmarshal(line, &e); err != nil {
			continue // truncated/corrupt final line; see doc comment
		}
		if err := dst.Put(ctx, e); err != nil {
			return count, fmt.Errorf("store: replay entry %d: %w", count, err)
		}
		count++
	}
	if err := scanner.Err(); err != nil {
		return count, fmt.Errorf("store: scan wal %s: %w", path, err)
	}
	return count, nil
}

// PersistentStore wraps a MemoryStore with a WAL so every write survives a
// restart. Reads are served straight from the embedded MemoryStore,
// unchanged - all of MemoryStore's query logic, dedup and retention
// behavior apply identically; only Put (and Close) differ.
type PersistentStore struct {
	*MemoryStore
	wal *WAL
}

// NewPersistentStore replays path's existing WAL contents (if any) into a
// fresh MemoryStore, then returns a Store that durably persists every
// subsequent Put to the same file before applying it - so a process
// restart picks up exactly where it left off. Also returns how many
// entries were replayed, for a useful startup log line.
func NewPersistentStore(path string, opts ...Option) (*PersistentStore, int, error) {
	ms := NewMemoryStore(opts...)
	n, err := ReplayWAL(path, ms)
	if err != nil {
		return nil, 0, fmt.Errorf("store: replay %s: %w", path, err)
	}
	wal, err := OpenWAL(path)
	if err != nil {
		return nil, 0, err
	}
	return &PersistentStore{MemoryStore: ms, wal: wal}, n, nil
}

// Put durably appends e to the WAL before applying it to the in-memory
// store - write-ahead, not write-behind, so a crash between the two can
// only ever lose the *in-memory* update, which the next restart's replay
// re-derives from the WAL anyway.
func (s *PersistentStore) Put(ctx context.Context, e Entry) error {
	if err := s.wal.Append(e); err != nil {
		return fmt.Errorf("store: wal append: %w", err)
	}
	return s.MemoryStore.Put(ctx, e)
}

// Close flushes and closes the underlying WAL file. It does not affect
// the in-memory store, which has no resources of its own to release.
func (s *PersistentStore) Close() error {
	return s.wal.Close()
}
