package collector

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gputelemetry/internal/mq"
	"gputelemetry/internal/store"
	"gputelemetry/internal/telemetry"
)

type countingWriter struct {
	mu   sync.Mutex
	seen map[string]int
	n    atomic.Int64
}

func (w *countingWriter) Put(ctx context.Context, e store.Entry) error {
	return w.PutBatch(ctx, []store.Entry{e})
}
func (w *countingWriter) PutBatch(_ context.Context, es []store.Entry) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, e := range es {
		w.seen[e.UUID+e.Timestamp.String()]++
	}
	w.n.Add(int64(len(es)))
	return nil
}
func (w *countingWriter) distinct() int { w.mu.Lock(); defer w.mu.Unlock(); return len(w.seen) }

// TestGroupMembersShareWorkAndSurviveScaleDownAndCrash: three members of
// one group split the partitions; one leaves gracefully, one crashes (stops
// heartbeating without leaving); the survivor ends up owning everything
// and every published message is stored - none lost, despite a crash with
// a batch possibly in flight.
func TestGroupMembersShareWorkAndSurviveScaleDownAndCrash(t *testing.T) {
	broker := mq.NewBroker(mq.WithVisibilityTimeout(2 * time.Second))
	defer broker.Close()
	srv, err := mq.Listen("127.0.0.1:0", broker, 6, 256)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	topic, _ := broker.EnsureTopic("t", 6, 256)
	w := &countingWriter{seen: map[string]int{}}
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))

	type member struct {
		cancel context.CancelFunc
		client *mq.Client
		done   chan error
		parts  atomic.Value
	}
	startMember := func(name string) *member {
		c, err := mq.Dial(srv.Addr())
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		m := &member{cancel: cancel, client: c, done: make(chan error, 1)}
		m.parts.Store([]int{})
		go func() {
			m.done <- RunGroup(ctx, GroupConfig{Client: c, Group: "g", Topic: "t", Member: name, Session: 900 * time.Millisecond,
				Writer: w, Log: quiet, Stats: &Counters{}, BatchSize: 20,
				OnAssignment: func(_ int64, p []int) { m.parts.Store(p) }})
		}()
		return m
	}
	a, b, c := startMember("a"), startMember("b"), startMember("c")
	eventually := func(cond func() bool, msg string) {
		deadline := time.Now().Add(15 * time.Second)
		for !cond() {
			if time.Now().After(deadline) {
				t.Fatal(msg)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	eventually(func() bool {
		return len(a.parts.Load().([]int)) == 2 && len(b.parts.Load().([]int)) == 2 && len(c.parts.Load().([]int)) == 2
	}, "three members never split 6 partitions 2/2/2")

	publish := func(from, n int) {
		base := time.Date(2026, 12, 16, 0, 0, 0, 0, time.UTC)
		for i := from; i < from+n; i++ {
			row := telemetry.Row{Timestamp: base.Add(time.Duration(i) * time.Millisecond).Format(time.RFC3339Nano), MetricName: "m",
				UUID: "gpu-" + string(rune('a'+i%6)), Value: "1"}
			data, _ := row.Encode()
			if _, err := topic.Publish(context.Background(), row.UUID, data); err != nil {
				t.Fatal(err)
			}
		}
	}
	publish(0, 300)
	eventually(func() bool { return w.distinct() == 300 }, "first 300 not all stored")

	// b leaves gracefully; c "crashes": its connection dies without Leave.
	b.cancel()
	<-b.done
	_ = c.client.Close()
	publish(300, 300)
	eventually(func() bool { return len(a.parts.Load().([]int)) == 6 }, "survivor never took over all partitions")
	eventually(func() bool { return w.distinct() == 600 }, "messages lost across scale-down and crash")
	a.cancel()
	<-a.done
	if gi := broker.Groups(); len(gi) != 1 || len(gi[0].Assignment) != 0 {
		t.Fatalf("group not empty after all members left: %+v", gi)
	}
}
