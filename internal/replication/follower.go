package replication

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"
)

// Caller is the RPC transport a Follower uses (mq.Client satisfies it via
// CallRaw).
type Caller interface {
	CallRaw(ctx context.Context, method string, args, reply any) error
}

// Follower pulls a leader's log and applies it.
type Follower struct {
	ID string
	// Connect dials the current leader, returning the transport and a
	// closer. It's called again after any error (the leader may have
	// changed).
	Connect func(ctx context.Context) (Caller, func(), error)
	// Reset discards local replicated state before a full snapshot.
	Reset func() error
	// ApplySnapshot applies one snapshot page; Apply applies one log entry.
	// Both must be idempotent (see the package doc).
	ApplySnapshot func(chunk []byte) error
	Apply         func(data []byte) error
	// OnSynced, if set, is called each time the follower completes a
	// snapshot and catches up (e.g. to report readiness).
	OnSynced func()

	mu       sync.Mutex
	maxEpoch int64
	nextSeq  uint64
	synced   bool
	applied  uint64
	// syncedEpoch is the leader epoch this follower last completed a full
	// snapshot from. Unlike synced it survives the session ending (e.g.
	// the leader dying): it is what makes this follower *eligible* to take
	// over from that leader (ha.Config.Eligible).
	syncedEpoch int64
}

// SyncedEpoch returns the leader epoch of the last completed snapshot (0 if
// never synced).
func (f *Follower) SyncedEpoch() int64 { f.mu.Lock(); defer f.mu.Unlock(); return f.syncedEpoch }

// Synced reports whether the follower has completed a snapshot from the
// current leader and is applying its log.
func (f *Follower) Synced() bool { f.mu.Lock(); defer f.mu.Unlock(); return f.synced }

// Applied returns how many log entries have been applied (for metrics).
func (f *Follower) Applied() uint64 { f.mu.Lock(); defer f.mu.Unlock(); return f.applied }

// Run follows until ctx is done.
func (f *Follower) Run(ctx context.Context) {
	backoff := 200 * time.Millisecond
	for ctx.Err() == nil {
		err := f.session(ctx)
		if ctx.Err() != nil {
			return
		}
		f.mu.Lock()
		f.synced = false
		f.mu.Unlock()
		slog.Debug("replication session ended; reconnecting", "follower", f.ID, "err", err, "retry_in", backoff)
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		if backoff *= 2; backoff > 5*time.Second {
			backoff = 5 * time.Second
		}
	}
}

// session runs one connection to the leader: snapshot if needed, then pull.
func (f *Follower) session(ctx context.Context) error {
	c, closeFn, err := f.Connect(ctx)
	if err != nil {
		return err
	}
	defer closeFn()

	needSnap := true
	for ctx.Err() == nil {
		if needSnap {
			if err := f.snapshot(ctx, c); err != nil {
				return err
			}
			needSnap = false
		}
		f.mu.Lock()
		args := PullArgs{Follower: f.ID, Epoch: f.maxEpoch, FromSeq: f.nextSeq, Max: 4096, WaitMillis: 1000}
		f.mu.Unlock()
		var reply PullReply
		cctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := c.CallRaw(cctx, "Replication.Pull", args, &reply)
		cancel()
		if err != nil {
			return err
		}
		f.mu.Lock()
		newEpoch := reply.Epoch != f.maxEpoch
		if reply.Epoch < f.maxEpoch {
			f.mu.Unlock()
			return errors.New("replication: deposed leader")
		}
		f.mu.Unlock()
		if reply.NeedSnapshot || newEpoch {
			needSnap = true
			continue
		}
		for _, e := range reply.Entries {
			if err := f.Apply(e.Data); err != nil {
				return err
			}
			f.mu.Lock()
			f.nextSeq = e.Seq + 1
			f.applied++
			f.mu.Unlock()
		}
	}
	return ctx.Err()
}

func (f *Follower) snapshot(ctx context.Context, c Caller) error {
	if err := f.Reset(); err != nil {
		return err
	}
	var cursor []byte
	first := true
	for {
		var reply SnapshotReply
		cctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		err := c.CallRaw(cctx, "Replication.Snapshot", SnapshotArgs{Follower: f.ID, Cursor: cursor}, &reply)
		cancel()
		if err != nil {
			return err
		}
		f.mu.Lock()
		if reply.Epoch < f.maxEpoch {
			f.mu.Unlock()
			return errors.New("replication: deposed leader")
		}
		if first {
			f.maxEpoch = reply.Epoch
			f.nextSeq = reply.Seq
			first = false
		}
		f.mu.Unlock()
		if err := f.ApplySnapshot(reply.Chunk); err != nil {
			return err
		}
		if reply.Done {
			break
		}
		cursor = reply.Cursor
	}
	f.mu.Lock()
	f.synced = true
	f.syncedEpoch = f.maxEpoch
	f.mu.Unlock()
	slog.Info("replication snapshot complete", "follower", f.ID)
	if f.OnSynced != nil {
		f.OnSynced()
	}
	return nil
}
