// Package replication streams a leader's state changes to standbys over
// net/rpc, synchronously: Leader.Await returns only once every in-sync
// standby holds every change appended so far. It is payload-agnostic - the
// broker replicates queue operations, the api replicates telemetry entry
// batches - and stdlib-only.
//
// Protocol (standby pulls; one direction, so it works through a single
// connection to the leader, TLS included):
//
//   - Pull(FromSeq) long-polls for entries with Seq >= FromSeq. Calling
//     Pull(FromSeq) also acknowledges that the standby has applied every
//     entry before FromSeq - that acknowledgement is what Await waits on.
//   - If FromSeq is older than the leader's in-memory ring (the standby
//     fell too far behind, or is new), the reply says NeedSnapshot and the
//     standby calls Snapshot (paged) and resumes pulling from the sequence
//     number the snapshot was taken at. Payload appliers must be idempotent
//     for entries that are in both the snapshot and the log after it.
//   - Every reply carries the leader's Epoch (its Lease transitions count).
//     A standby that has seen a higher epoch rejects an older leader, and a
//     standby that sees a new epoch re-snapshots: logs don't carry across
//     leaders.
//
// Availability over durability, explicitly: a standby that stops pulling
// for LagTimeout is marked lagging and Await stops waiting for it (logged
// at WARN), so a dead standby can't stall the leader; it re-syncs when it
// comes back. With no in-sync standby the leader runs unreplicated - the
// same durability as a non-HA deployment - until one catches up.
package replication

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"
)

// ErrNotLeader: the node asked is not (or no longer) the leader.
var ErrNotLeader = errors.New("replication: not the leader")

// Entry is one replicated change.
type Entry struct {
	Seq  uint64
	Data []byte
}

// PullArgs/PullReply are the Pull RPC.
type PullArgs struct {
	Follower   string
	Epoch      int64 // highest epoch the follower has seen
	FromSeq    uint64
	Max        int
	WaitMillis int64
}

type PullReply struct {
	Epoch        int64
	Entries      []Entry
	NeedSnapshot bool
}

// SnapshotArgs/SnapshotReply are the paged Snapshot RPC.
type SnapshotArgs struct {
	Follower string
	Cursor   []byte // nil for the first page
}

type SnapshotReply struct {
	Epoch  int64
	Seq    uint64 // log position the snapshot corresponds to (first page)
	Chunk  []byte
	Cursor []byte
	Done   bool
}

// SnapshotFunc produces one page of the leader's state. The first call has
// a nil cursor; seq must be the log position at which the state the pages
// describe begins (entries after it may also be in the pages: appliers are
// idempotent). Implementations that need an exact cut can call
// Leader.Freeze.
type SnapshotFunc func(cursor []byte) (chunk, next []byte, done bool, seq uint64, err error)

type follower struct {
	acked    uint64 // follower has applied every entry with Seq < acked
	lastPull time.Time
	inSync   bool
}

// Leader holds the replication log and serves standbys.
type Leader struct {
	Epoch      int64
	Capacity   int           // ring size (entries)
	LagTimeout time.Duration // pulls older than this mark a follower lagging
	Snapshot   SnapshotFunc

	mu        sync.Mutex
	cond      chan struct{} // closed+replaced on every append/ack
	ring      []Entry
	next      uint64 // seq the next Append gets (seqs start at 1)
	followers map[string]*follower
	closed    bool
}

// NewLeader returns a leader for epoch with sensible defaults.
func NewLeader(epoch int64, snap SnapshotFunc) *Leader {
	return &Leader{Epoch: epoch, Capacity: 65536, LagTimeout: 5 * time.Second, Snapshot: snap,
		cond: make(chan struct{}), next: 1, followers: map[string]*follower{}}
}

func (l *Leader) broadcastLocked() {
	close(l.cond)
	l.cond = make(chan struct{})
}

// Append adds data to the log and returns its sequence number.
func (l *Leader) Append(data []byte) uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	seq := l.next
	l.next++
	l.ring = append(l.ring, Entry{Seq: seq, Data: data})
	if len(l.ring) > l.Capacity {
		l.ring = append([]Entry(nil), l.ring[len(l.ring)-l.Capacity:]...)
	}
	l.broadcastLocked()
	return seq
}

// Freeze runs fn with appends blocked, passing the next sequence number:
// for snapshot implementations that must capture state and its log position
// atomically (the broker's, which is small).
func (l *Leader) Freeze(fn func(seq uint64)) {
	l.mu.Lock()
	defer l.mu.Unlock()
	fn(l.next)
}

// Seq returns the next sequence number to be assigned.
func (l *Leader) Seq() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.next
}

// Close wakes waiters and refuses further RPCs (leadership lost).
func (l *Leader) Close() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.closed = true
	l.broadcastLocked()
}

// InSync returns how many followers are currently in sync.
func (l *Leader) InSync() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, f := range l.followers {
		if f.inSync {
			n++
		}
	}
	return n
}

// Await blocks until every in-sync follower has applied every entry
// appended before the call, or ctx is done. Followers that miss LagTimeout
// are marked lagging and no longer waited for.
func (l *Leader) Await(ctx context.Context) error {
	l.mu.Lock()
	target := l.next // wait until acked >= target (all entries < target applied)
	for {
		if l.closed {
			l.mu.Unlock()
			return ErrNotLeader
		}
		waiting := false
		now := time.Now()
		for id, f := range l.followers {
			if !f.inSync {
				continue
			}
			if now.Sub(f.lastPull) > l.LagTimeout {
				f.inSync = false
				slog.Warn("replication follower lagging; continuing without it until it catches up", "follower", id, "lag_timeout", l.LagTimeout)
				continue
			}
			if f.acked < target {
				waiting = true
			}
		}
		if !waiting {
			l.mu.Unlock()
			return nil
		}
		ch := l.cond
		l.mu.Unlock()
		t := time.NewTimer(l.LagTimeout / 4)
		select {
		case <-ch:
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		}
		t.Stop()
		l.mu.Lock()
	}
}

// Service exposes a Leader over net/rpc as "Replication". Get returns the
// current Leader, or nil when this node isn't leading.
type Service struct {
	Get func() *Leader
}

func (s *Service) leader() (*Leader, error) {
	l := s.Get()
	if l == nil {
		return nil, ErrNotLeader
	}
	return l, nil
}

// Pull long-polls for log entries; see the package doc.
func (s *Service) Pull(args PullArgs, reply *PullReply) error {
	l, err := s.leader()
	if err != nil {
		return err
	}
	if args.Epoch > l.Epoch {
		return ErrNotLeader // a newer leader exists: we're deposed
	}
	reply.Epoch = l.Epoch
	max := args.Max
	if max <= 0 || max > 4096 {
		max = 4096
	}
	wait := time.Duration(args.WaitMillis) * time.Millisecond
	if wait <= 0 || wait > 10*time.Second {
		wait = time.Second
	}
	deadline := time.Now().Add(wait)

	l.mu.Lock()
	defer l.mu.Unlock()
	f := l.followers[args.Follower]
	if f == nil {
		f = &follower{}
		l.followers[args.Follower] = f
	}
	for {
		if l.closed {
			return ErrNotLeader
		}
		f.lastPull = time.Now()
		oldest := l.next
		if len(l.ring) > 0 {
			oldest = l.ring[0].Seq
		}
		if args.FromSeq < oldest || args.FromSeq > l.next {
			f.inSync = false
			reply.NeedSnapshot = true
			return nil
		}
		if args.FromSeq > f.acked {
			f.acked = args.FromSeq
			l.broadcastLocked()
		}
		if !f.inSync {
			f.inSync = true
			slog.Info("replication follower in sync", "follower", args.Follower, "seq", args.FromSeq)
		}
		if args.FromSeq < l.next {
			start := int(args.FromSeq - oldest)
			end := min(len(l.ring), start+max)
			reply.Entries = append([]Entry(nil), l.ring[start:end]...)
			return nil
		}
		if time.Now().After(deadline) {
			return nil
		}
		ch := l.cond
		l.mu.Unlock()
		select {
		case <-ch:
		case <-time.After(time.Until(deadline)):
		}
		l.mu.Lock()
	}
}

// Snapshot returns one page of the leader's state.
func (s *Service) Snapshot(args SnapshotArgs, reply *SnapshotReply) error {
	l, err := s.leader()
	if err != nil {
		return err
	}
	if l.Snapshot == nil {
		return errors.New("replication: no snapshot provider")
	}
	chunk, next, done, seq, err := l.Snapshot(args.Cursor)
	if err != nil {
		return err
	}
	reply.Epoch, reply.Seq, reply.Chunk, reply.Cursor, reply.Done = l.Epoch, seq, chunk, next, done
	return nil
}
