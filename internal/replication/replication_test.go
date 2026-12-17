package replication

import (
	"context"
	"encoding/binary"
	"net"
	"net/rpc"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type rpcCaller struct{ c *rpc.Client }

func (r rpcCaller) CallRaw(ctx context.Context, method string, args, reply any) error {
	call := r.c.Go(method, args, reply, make(chan *rpc.Call, 1))
	select {
	case <-ctx.Done():
		return ctx.Err()
	case res := <-call.Done:
		return res.Error
	}
}

// node is a test "leader host": an rpc server exposing Replication for
// whichever *Leader is current, plus a simple state (ints appended).
type node struct {
	mu     sync.Mutex
	leader *Leader
	state  []uint64
	ln     net.Listener
}

func (n *node) current() *Leader { n.mu.Lock(); defer n.mu.Unlock(); return n.leader }

func startNode(t *testing.T) *node {
	t.Helper()
	n := &node{}
	srv := rpc.NewServer()
	if err := srv.RegisterName("Replication", &Service{Get: n.current}); err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	n.ln = ln
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go srv.ServeConn(c)
		}
	}()
	t.Cleanup(func() { _ = ln.Close() })
	return n
}

func enc(v uint64) []byte { b := make([]byte, 8); binary.BigEndian.PutUint64(b, v); return b }
func dec(b []byte) uint64 { return binary.BigEndian.Uint64(b) }

// lead makes n leader at epoch with a snapshot of its whole state (frozen,
// like the broker's).
func (n *node) lead(epoch int64) *Leader {
	var l *Leader
	l = NewLeader(epoch, func(cursor []byte) ([]byte, []byte, bool, uint64, error) {
		var out []byte
		var seq uint64
		l.Freeze(func(s uint64) {
			seq = s
			n.mu.Lock()
			for _, v := range n.state {
				out = append(out, enc(v)...)
			}
			n.mu.Unlock()
		})
		return out, nil, true, seq, nil
	})
	l.LagTimeout = 300 * time.Millisecond
	n.mu.Lock()
	n.leader = l
	n.mu.Unlock()
	return l
}

func (n *node) write(v uint64) uint64 {
	l := n.current()
	var seq uint64
	// State change and log append atomically w.r.t. Freeze.
	l.Freeze(func(uint64) {})
	n.mu.Lock()
	n.state = append(n.state, v)
	n.mu.Unlock()
	seq = l.Append(enc(v))
	return seq
}

type replica struct {
	mu    sync.Mutex
	vals  []uint64
	snaps atomic.Int64
}

func (r *replica) follower(id string, addr func() string) *Follower {
	return &Follower{
		ID: id,
		Connect: func(ctx context.Context) (Caller, func(), error) {
			c, err := rpc.Dial("tcp", addr())
			if err != nil {
				return nil, nil, err
			}
			return rpcCaller{c}, func() { _ = c.Close() }, nil
		},
		Reset: func() error { r.mu.Lock(); r.vals = nil; r.mu.Unlock(); r.snaps.Add(1); return nil },
		ApplySnapshot: func(chunk []byte) error {
			r.mu.Lock()
			defer r.mu.Unlock()
			for i := 0; i+8 <= len(chunk); i += 8 {
				r.vals = append(r.vals, dec(chunk[i:i+8]))
			}
			return nil
		},
		Apply: func(d []byte) error { r.mu.Lock(); r.vals = append(r.vals, dec(d)); r.mu.Unlock(); return nil },
	}
}

func (r *replica) values() []uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]uint64(nil), r.vals...)
}

func eventually(t *testing.T, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal(msg)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestAwaitMeansReplicated: after Await returns, the standby already holds
// every write - the property that makes a failover lose nothing acked.
func TestAwaitMeansReplicated(t *testing.T) {
	n := startNode(t)
	n.lead(1)
	for i := uint64(1); i <= 5; i++ {
		n.write(i) // before the follower exists: arrives via snapshot
	}
	r := &replica{}
	f := r.follower("standby", func() string { return n.ln.Addr().String() })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go f.Run(ctx)
	eventually(t, f.Synced, "never synced")
	eventually(t, func() bool { return n.current().InSync() == 1 }, "follower never in sync")

	for i := uint64(6); i <= 200; i++ {
		n.write(i)
		actx, acancel := context.WithTimeout(ctx, 2*time.Second)
		if err := n.current().Await(actx); err != nil {
			t.Fatal(err)
		}
		acancel()
		if got := r.values(); len(got) != int(i) || got[i-1] != i {
			t.Fatalf("after Await for write %d the standby has %d values", i, len(got))
		}
	}
}

// TestDeadStandbyDoesNotStallLeader: once the standby stops pulling, Await
// stops waiting for it after LagTimeout.
func TestDeadStandbyDoesNotStallLeader(t *testing.T) {
	n := startNode(t)
	n.lead(1)
	r := &replica{}
	f := r.follower("standby", func() string { return n.ln.Addr().String() })
	ctx, cancel := context.WithCancel(context.Background())
	go f.Run(ctx)
	eventually(t, func() bool { return n.current().InSync() == 1 }, "never in sync")
	cancel() // standby dies
	time.Sleep(50 * time.Millisecond)
	n.write(1)
	start := time.Now()
	if err := n.current().Await(context.Background()); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("Await stalled %v on a dead standby", d)
	}
	if n.current().InSync() != 0 {
		t.Fatal("dead standby still counted in sync")
	}
}

// TestFallingBehindTheRingForcesSnapshot.
func TestFallingBehindTheRingForcesSnapshot(t *testing.T) {
	n := startNode(t)
	l := n.lead(1)
	l.Capacity = 10
	r := &replica{}
	f := r.follower("standby", func() string { return n.ln.Addr().String() })
	ctx, cancel := context.WithCancel(context.Background())
	go f.Run(ctx)
	eventually(t, f.Synced, "never synced")
	cancel()
	time.Sleep(100 * time.Millisecond)
	for i := uint64(1); i <= 50; i++ { // far more than the ring holds
		n.write(i)
	}
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	f2 := r.follower("standby", func() string { return n.ln.Addr().String() })
	go f2.Run(ctx2)
	eventually(t, func() bool { return len(r.values()) == 50 }, "standby never caught up via snapshot")
	if r.snaps.Load() < 2 {
		t.Fatal("expected a second snapshot after falling behind the ring")
	}
}

// TestNewLeaderEpochResyncsAndOldLeaderIsFenced: a standby that has seen
// epoch 2 refuses a leader still claiming epoch 1, and re-snapshots from
// the epoch-2 leader.
func TestNewLeaderEpochResyncsAndOldLeaderIsFenced(t *testing.T) {
	oldN, newN := startNode(t), startNode(t)
	oldN.lead(1)
	newN.lead(2)
	newN.write(42)
	var addr atomic.Value
	addr.Store(newN.ln.Addr().String())
	r := &replica{}
	f := r.follower("standby", func() string { return addr.Load().(string) })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go f.Run(ctx)
	eventually(t, func() bool { v := r.values(); return len(v) == 1 && v[0] == 42 }, "did not sync from epoch-2 leader")

	// Point the follower at the stale epoch-1 leader: it must not apply.
	oldN.write(99)
	addr.Store(oldN.ln.Addr().String())
	newN.current().Close() // force a reconnect
	time.Sleep(800 * time.Millisecond)
	for _, v := range r.values() {
		if v == 99 {
			t.Fatal("applied data from a deposed (older-epoch) leader")
		}
	}
}

func TestServiceRefusesWhenNotLeading(t *testing.T) {
	s := &Service{Get: func() *Leader { return nil }}
	if err := s.Pull(PullArgs{}, &PullReply{}); err != ErrNotLeader {
		t.Fatalf("got %v", err)
	}
	if err := s.Snapshot(SnapshotArgs{}, &SnapshotReply{}); err != ErrNotLeader {
		t.Fatalf("got %v", err)
	}
}
