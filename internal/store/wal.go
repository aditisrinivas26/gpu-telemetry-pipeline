package store

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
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
// Without Compact, the file would only ever grow: one line per Put,
// including retried/duplicate writes MemoryStore itself dedupes in
// memory, and samples MemoryStore has since evicted via
// --max-samples-per-gpu. Compact rewrites the file down to exactly the
// entries currently retained - see its doc comment for how that's done
// without ever risking the data a crash mid-compaction could otherwise
// lose. NewPersistentStore calls it once automatically after every
// replay (free - replay already read the whole file), which bounds
// growth across restarts with zero configuration; cmd/api's
// --wal-compact-interval additionally calls it periodically, for
// processes that run a long time between restarts.
type WAL struct {
	mu   sync.Mutex
	path string
	f    *os.File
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
	return &WAL{path: path, f: f}, nil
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
	return w.appendLocked(e)
}

func (w *WAL) appendLocked(e Entry) error {
	data, err := json.Marshal(e)
	if err != nil {
		return fmt.Errorf("store: wal encode: %w", err)
	}
	data = append(data, '\n')
	return w.writeSyncLocked(data)
}

// writeSyncLocked appends data and fsyncs. If the write itself fails part
// way (e.g. ENOSPC on a full PVC), the file is truncated back to its size
// before the write, so a torn record is never left in place for the next
// successful append to be glued onto - which would make that next, good
// entry unparseable on replay. Callers hold w.mu.
func (w *WAL) writeSyncLocked(data []byte) error {
	var before int64 = -1
	if fi, err := w.f.Stat(); err == nil {
		before = fi.Size()
	}
	if _, err := w.f.Write(data); err != nil {
		if before >= 0 {
			_ = w.f.Truncate(before)
		}
		return fmt.Errorf("store: wal write: %w", err)
	}
	return w.f.Sync()
}

// AppendBatch durably writes every entry with a single write and a single
// fsync - group commit. fsync is by far the most expensive step of Append
// (hundreds of microseconds to several milliseconds on real disks, versus
// ~1us to JSON-encode an entry), so amortizing it over a batch is the
// single biggest lever on WAL-backed ingest throughput; see
// docs/DESIGN_ANALYSIS.md and BenchmarkPersistentStorePut*. Durability is
// unchanged: AppendBatch returns only once every entry is on disk.
func (w *WAL) AppendBatch(entries []Entry) error {
	if len(entries) == 0 {
		return nil
	}
	var buf []byte
	for _, e := range entries {
		data, err := json.Marshal(e)
		if err != nil {
			return fmt.Errorf("store: wal encode: %w", err)
		}
		buf = append(buf, data...)
		buf = append(buf, '\n')
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.writeSyncLocked(buf)
}

// Compact rewrites the WAL to contain exactly entries - normally the
// result of MemoryStore.AllEntries(), i.e. precisely what's currently
// retained - discarding the accumulated history of duplicate-retried and
// already-evicted samples that otherwise makes the file only ever grow.
// Entry order is preserved as given (AllEntries already returns each
// GPU's own entries in ascending timestamp order, which is all replay
// ordering ever needs: Put's dedup key never compares across GPUs).
//
// Crash-safe at every point: the new contents are written to a temporary
// file and fully fsync'd *before* anything about the original path
// changes, then os.Rename - a single, non-partial syscall on the same
// filesystem - atomically swaps it into place. A crash before the rename
// leaves the original WAL exactly as it was (the temp file is simply
// abandoned, harmless, and overwritten by the next Compact attempt); a
// crash after it leaves the fully-compacted file in place, which
// ReplayWAL reads exactly like any other WAL, since that's all it is.
// There is no state in between where the on-disk file is partially
// written or ambiguous.
func (w *WAL) Compact(entries []Entry) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	tmpPath := w.path + ".compact.tmp"
	tmp, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("store: wal compact: open temp file: %w", err)
	}
	enc := json.NewEncoder(tmp)
	for _, e := range entries {
		if err := enc.Encode(e); err != nil {
			_ = tmp.Close()
			_ = os.Remove(tmpPath)
			return fmt.Errorf("store: wal compact: encode: %w", err)
		}
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("store: wal compact: sync temp file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("store: wal compact: close temp file: %w", err)
	}

	if err := os.Rename(tmpPath, w.path); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("store: wal compact: rename into place: %w", err)
	}

	// The rename replaced w.path's directory entry; w.f, opened before
	// this call, still refers to the file's *old* (now unlinked) inode
	// and would keep appending to a file nothing can see anymore if kept
	// around. Open a fresh handle onto the new inode for future Appends,
	// then release the old one.
	newF, err := os.OpenFile(w.path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("store: wal compact: reopen after rename: %w", err)
	}
	old := w.f
	w.f = newF
	return old.Close()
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
	n, _, err := replayWAL(path, dst)
	return n, err
}

// maxWALLine bounds one WAL record. A real entry is a few hundred bytes; a
// longer "line" can only be corruption (e.g. garbage blocks after an
// unclean power loss), and is skipped rather than failing the replay.
const maxWALLine = 1 << 20

// replayWAL is ReplayWAL that also reports how many lines were skipped as
// unparseable. Skipping is deliberate and never fatal: a corrupt line must
// not make the api crash-loop on startup forever (the original
// bufio.Scanner returned ErrTooLong for any line over its buffer, which did
// exactly that). Every skip is counted and logged, so corruption is visible
// rather than silent - only a torn *final* line is expected in normal
// operation (a crash mid-append).
func replayWAL(path string, dst Writer) (replayed, skipped int, err error) {
	f, err := os.Open(path)
	if os.IsNotExist(err) {
		return 0, 0, nil
	}
	if err != nil {
		return 0, 0, fmt.Errorf("store: open wal %s for replay: %w", path, err)
	}
	defer f.Close()

	ctx := context.Background()
	r := bufio.NewReaderSize(f, 64*1024)
	var line []byte
	tooLong := false // current line exceeded maxWALLine; discard until '\n'
	for {
		chunk, rerr := r.ReadSlice('\n')
		if !tooLong {
			if len(line)+len(chunk) > maxWALLine+1 { // +1: the '\n' itself
				tooLong, line = true, line[:0]
			} else {
				line = append(line, chunk...)
			}
		}
		if rerr == bufio.ErrBufferFull {
			continue // same line continues in the next chunk
		}

		// End of a line (or of the file).
		if tooLong {
			skipped++
			tooLong = false
		} else if rec := bytes.TrimSpace(line); len(rec) > 0 {
			var e Entry
			if json.Unmarshal(rec, &e) != nil || e.UUID == "" {
				skipped++
			} else if err := dst.Put(ctx, e); err != nil {
				return replayed, skipped, fmt.Errorf("store: replay entry %d: %w", replayed, err)
			} else {
				replayed++
			}
		}
		line = line[:0]

		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return replayed, skipped, fmt.Errorf("store: read wal %s: %w", path, rerr)
		}
	}
	if skipped > 0 {
		slog.Warn("skipped unparseable wal lines during replay (a torn final line after a crash is expected; more than one suggests corruption)",
			"wal_path", path, "skipped", skipped, "replayed", replayed)
	}
	return replayed, skipped, nil
}

// PersistentStore wraps a MemoryStore with a WAL so every write survives a
// restart. Reads are served straight from the embedded MemoryStore,
// unchanged - all of MemoryStore's query logic, dedup and retention
// behavior apply identically; only Put, Compact and Close differ.
type PersistentStore struct {
	*MemoryStore
	wal *WAL
	// mu serializes Put against Compact at a level neither WAL's nor
	// MemoryStore's own internal locks do on their own: Put is two
	// separate critical sections back to back (WAL.Append, then
	// MemoryStore.Put), and without a lock spanning both, a Compact
	// running concurrently could snapshot MemoryStore's state in the gap
	// between them - after an entry's durably on disk in the old WAL,
	// but before it's applied to memory - and then discard that WAL
	// entirely in favor of a snapshot that doesn't include it. Holding
	// this for all of Put and all of Compact makes that gap impossible
	// to observe from the outside: every Put either completes (both
	// steps) entirely before a Compact's snapshot, or is blocked until
	// that Compact finishes and lands in the freshly-compacted file
	// exactly like any other Put would.
	mu sync.Mutex

	lock *walLock // held for the store's lifetime; see walLock
}

// NewPersistentStore replays path's existing WAL contents (if any) into a
// fresh MemoryStore, compacts the file down to exactly that resulting
// state (free - replay just read the whole thing into memory anyway; see
// Compact's doc comment for why this is always safe to do), then returns
// a Store that durably persists every subsequent Put to the same file
// before applying it - so a process restart picks up exactly where it
// left off, and the file's growth is bounded to "since the last restart"
// rather than "since the beginning of time". Also returns how many
// entries were replayed, for a useful startup log line.
//
// It first takes an exclusive lock on the WAL (waiting up to
// WALLockTimeout for another process to release it) so that two processes
// can never replay, compact or append to the same file at once - see
// walLock for why the deployment alone doesn't guarantee that.
func NewPersistentStore(path string, opts ...Option) (*PersistentStore, int, error) {
	lock, err := acquireWALLock(path)
	if err != nil {
		return nil, 0, err
	}
	ps, n, err := newPersistentStoreLocked(path, opts...)
	if err != nil {
		_ = lock.release()
		return nil, 0, err
	}
	ps.lock = lock
	return ps, n, nil
}

func newPersistentStoreLocked(path string, opts ...Option) (*PersistentStore, int, error) {
	ms := NewMemoryStore(opts...)
	n, skipped, err := replayWAL(path, ms)
	if err != nil {
		return nil, 0, fmt.Errorf("store: replay %s: %w", path, err)
	}
	// Best-effort cleanup of a temp file a prior process could have left
	// behind if it crashed between Compact writing+closing it and the
	// rename that would have consumed it - never consulted by ReplayWAL,
	// so it's harmless clutter either way, but there's no reason to leave
	// it lying around once we know we're about to Compact again below.
	_ = os.Remove(path + ".compact.tmp")

	wal, err := OpenWAL(path)
	if err != nil {
		return nil, 0, err
	}
	ps := &PersistentStore{MemoryStore: ms, wal: wal}
	// Compact whenever the file held anything, valid or not: rewriting it
	// also removes skipped garbage and any torn final line, so the first
	// new append can't be glued onto a fragment (with n == 0 and only a
	// torn line present, the old "n > 0" condition skipped compaction and
	// the next good entry became unparseable).
	if n > 0 || skipped > 0 {
		if err := ps.Compact(); err != nil {
			_ = wal.Close()
			return nil, 0, fmt.Errorf("store: compact %s after replay: %w", path, err)
		}
	}
	return ps, n, nil
}

// Put durably appends e to the WAL before applying it to the in-memory
// store - write-ahead, not write-behind, so a crash between the two can
// only ever lose the *in-memory* update, which the next restart's replay
// re-derives from the WAL anyway.
func (s *PersistentStore) Put(ctx context.Context, e Entry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.wal.Append(e); err != nil {
		return fmt.Errorf("store: wal append: %w", err)
	}
	return s.MemoryStore.Put(ctx, e)
}

// PutBatch is Put for many entries with one WAL write + fsync (see
// WAL.AppendBatch) and one in-memory lock acquisition. Like Put it is
// write-ahead: nothing reaches memory unless the whole batch is on disk.
func (s *PersistentStore) PutBatch(ctx context.Context, entries []Entry) error {
	for _, e := range entries {
		if e.UUID == "" {
			return errMissingUUID
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.wal.AppendBatch(entries); err != nil {
		return fmt.Errorf("store: wal append batch: %w", err)
	}
	return s.MemoryStore.PutBatch(ctx, entries)
}

// Compact rewrites the WAL down to exactly the entries currently retained
// in the in-memory store (see WAL.Compact for the on-disk crash-safety
// argument; this adds the in-memory side of it - see the mu field's doc
// comment for why Put and Compact share a lock). Safe to call at any
// time, including concurrently with live traffic; it only blocks other
// Puts for as long as the snapshot-and-rewrite takes, not indefinitely.
func (s *PersistentStore) Compact() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.wal.Compact(s.MemoryStore.AllEntries())
}

// Close flushes and closes the underlying WAL file, then releases the WAL
// lock so a successor process can take over. It does not affect the
// in-memory store, which has no resources of its own to release.
func (s *PersistentStore) Close() error {
	err := s.wal.Close()
	if lerr := s.lock.release(); err == nil {
		err = lerr
	}
	return err
}
