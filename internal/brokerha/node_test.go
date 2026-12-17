package brokerha

import (
	"context"
	"io"
	"log/slog"
	"sort"
	"sync"
	"testing"
	"time"

	"gputelemetry/internal/mq"
)

// fakeLease is a test-controlled election: the test decides who leads.
type fakeLease struct {
	mu     sync.Mutex
	holder string
	epoch  int64
	addrs  map[string]string
}

func (l *fakeLease) set(id string) { l.mu.Lock(); l.holder = id; l.epoch++; l.mu.Unlock() }

type fakeElector struct {
	l       *fakeLease
	id      string
	mu      sync.Mutex
	leading bool
	epoch   int64
}

func (e *fakeElector) Run(ctx context.Context, onLead func(int64), onLose func()) {
	t := time.NewTicker(20 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		e.l.mu.Lock()
		holder, epoch := e.l.holder, e.l.epoch
		e.l.mu.Unlock()
		e.mu.Lock()
		was := e.leading
		e.leading = holder == e.id
		if e.leading {
			e.epoch = epoch
		}
		now := e.leading
		e.mu.Unlock()
		if now && !was {
			onLead(epoch)
		} else if was && !now {
			onLose()
		}
	}
}
func (e *fakeElector) IsLeader() bool { e.mu.Lock(); defer e.mu.Unlock(); return e.leading }
func (e *fakeElector) Epoch() int64   { e.mu.Lock(); defer e.mu.Unlock(); return e.epoch }
func (e *fakeElector) Leader() (string, string) {
	e.l.mu.Lock()
	defer e.l.mu.Unlock()
	return e.l.holder, e.l.addrs[e.l.holder]
}
func (e *fakeElector) Release(context.Context) error { return nil }

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func eventually(t *testing.T, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal(msg)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func startPair(t *testing.T) (*fakeLease, *Node, *Node) {
	t.Helper()
	lease := &fakeLease{addrs: map[string]string{}}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	mk := func(id string) *Node {
		n, err := Start(ctx, Config{ListenAddr: "127.0.0.1:0", Topic: "t", Partitions: 2, BufferSize: 64,
			VisibilityTimeout: time.Hour, Elector: &fakeElector{l: lease, id: id}, Identity: id, Log: quiet()})
		if err != nil {
			t.Fatal(err)
		}
		lease.mu.Lock()
		lease.addrs[id] = n.Addr()
		lease.mu.Unlock()
		return n
	}
	a, b := mk("a"), mk("b")
	t.Cleanup(func() { _ = b.Close() })
	return lease, a, b
}

// TestFailoverKeepsEveryUnackedMessage: publishes acknowledged by the
// leader - including ones a consumer had fetched but not yet acked - are
// all served by the standby after the leader crashes; acked ones are not.
func TestFailoverKeepsEveryUnackedMessage(t *testing.T) {
	lease, a, b := startPair(t)
	lease.set("a")
	eventually(t, a.Serving, "a never served")
	eventually(t, func() bool { return a.InSyncStandbys() == 1 }, "standby never in sync")
	if b.Serving() {
		t.Fatal("standby serving")
	}

	ctx := context.Background()
	c, err := mq.Dial(a.Addr())
	if err != nil {
		t.Fatal(err)
	}
	var kv []mq.KeyValue
	for i := 0; i < 50; i++ {
		kv = append(kv, mq.KeyValue{Key: string(rune('a' + i%7)), Value: []byte{byte(i)}})
	}
	if n, err := c.PublishBatch(ctx, "t", kv); err != nil || n != 50 {
		t.Fatalf("publish: %d %v", n, err)
	}
	// Consume partition 0: ack the first 5, leave the rest of the batch in flight.
	cons := c.NewConsumer("t", 0, "c1")
	got, err := cons.NextBatch(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	acked := map[uint64]bool{}
	ackN := min(5, len(got))
	for _, m := range got[:ackN] {
		acked[m.Offset] = true
	}
	if err := cons.AckBatch(ctx, got[:ackN]); err != nil {
		t.Fatal(err)
	}
	// Give async ack replication a moment, then make sure the standby has it.
	eventually(t, func() bool {
		b.mu.Lock()
		defer b.mu.Unlock()
		return b.state.PendingMessages() == 50-ackN
	}, "standby state did not converge")

	// Crash the leader (no lease release), promote the standby.
	_ = c.Close()
	_ = a.server.Close()
	lease.set("b")
	eventually(t, b.Serving, "standby never took over")

	c2, err := mq.Dial(b.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()
	seen := map[[2]uint64]bool{}
	for p := 0; p < 2; p++ {
		cc := c2.NewConsumer("t", p, "c2")
		for {
			fctx, cancel := context.WithTimeout(ctx, 600*time.Millisecond)
			batch, err := cc.NextBatch(fctx, 100)
			cancel()
			if err != nil {
				break
			}
			for _, m := range batch {
				if p == 0 && acked[m.Offset] {
					t.Fatalf("acked message %d redelivered after failover", m.Offset)
				}
				seen[[2]uint64{uint64(p), m.Offset}] = true
			}
			_ = cc.AckBatch(ctx, batch)
		}
	}
	if len(seen) != 50-ackN {
		t.Fatalf("after failover %d unacked messages were served, want %d", len(seen), 50-ackN)
	}

	// New publishes continue the offset sequence.
	p, off, err := c2.Publish(ctx, "t", "a", []byte("x"))
	if err != nil {
		t.Fatal(err)
	}
	var maxOff uint64
	for k := range seen {
		if int(k[0]) == p && k[1] > maxOff {
			maxOff = k[1]
		}
	}
	if off <= maxOff {
		t.Fatalf("offset after failover %d does not continue past %d", off, maxOff)
	}
}

// TestStandbyRefusesClients and the leader works without a standby.
func TestStandbyRefusesClientsAndLeaderRunsAlone(t *testing.T) {
	lease, a, b := startPair(t)
	lease.set("a")
	eventually(t, a.Serving, "a never served")
	ctx := context.Background()
	cb, _ := mq.Dial(b.Addr())
	defer cb.Close()
	if _, _, err := cb.Publish(ctx, "t", "k", []byte("v")); !mq.IsConnectionLost(err) {
		t.Fatalf("standby publish should fail as not-leader (reconnect), got %v", err)
	}
	_ = b.Close() // standby gone
	ca, _ := mq.Dial(a.Addr())
	defer ca.Close()
	done := make(chan error, 1)
	go func() { _, _, err := ca.Publish(ctx, "t", "k", []byte("v")); done <- err }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("leader stalled with no standby")
	}
}

func TestStandaloneNode(t *testing.T) {
	n, err := Start(context.Background(), Config{ListenAddr: "127.0.0.1:0", Topic: "t", Partitions: 1, BufferSize: 4, Log: quiet()})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	if !n.Serving() {
		t.Fatal("standalone node not serving")
	}
	if got := n.Broker().Topics(); len(got) != 1 || got[0] != "t" {
		t.Fatalf("topics %v", got)
	}
	_ = sort.Ints
}
