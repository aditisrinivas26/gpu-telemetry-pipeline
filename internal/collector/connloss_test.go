package collector

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"gputelemetry/internal/mq"
	"gputelemetry/internal/store"
)

// flakyWriter fails its first failFirst PutBatch calls, running onFail
// before returning each failure.
type flakyWriter struct {
	calls, failFirst int32
	stored           atomic.Int64
	onFail           func()
}

func (f *flakyWriter) Put(ctx context.Context, e store.Entry) error {
	return f.PutBatch(ctx, []store.Entry{e})
}

func (f *flakyWriter) PutBatch(ctx context.Context, es []store.Entry) error {
	if n := atomic.AddInt32(&f.calls, 1); n <= f.failFirst {
		if f.onFail != nil {
			f.onFail()
		}
		return errors.New("api unavailable")
	}
	f.stored.Add(int64(len(es)))
	return nil
}

// fetchedBatch starts a broker holding n valid messages, fetches all of them
// with a remote consumer, and returns the batch plus a func that kills the
// broker - simulating the connection dying mid-batch, after the fetch.
func fetchedBatch(t *testing.T, n int) (*mq.RemoteConsumer, []*mq.Message, func()) {
	t.Helper()
	broker := mq.NewBroker()
	topic, _ := broker.CreateTopic("t", 1, 64)
	server, err := mq.Listen("127.0.0.1:0", broker, 1, 64)
	if err != nil {
		t.Fatal(err)
	}
	data, _ := validRow("gpu-conn").Encode()
	for i := 0; i < n; i++ {
		_, _ = topic.Publish(context.Background(), "k", data)
	}
	client, err := mq.Dial(server.Addr())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close(); _ = server.Close() })
	c := client.NewConsumer("t", 0, "c")
	msgs, err := c.NextBatch(context.Background(), n)
	if err != nil || len(msgs) != n {
		t.Fatalf("fetch: %d, %v", len(msgs), err)
	}
	return c, msgs, func() { _ = server.Close() }
}

func fastRetries(t *testing.T) {
	oldMin, oldMax, oldN := WriteBackoffMin, WriteBackoffMax, LocalWriteRetries
	WriteBackoffMin, WriteBackoffMax, LocalWriteRetries = 5*time.Millisecond, 20*time.Millisecond, 3
	t.Cleanup(func() { WriteBackoffMin, WriteBackoffMax, LocalWriteRetries = oldMin, oldMax, oldN })
}

// TestBatchSurvivesConnectionLossWhenStoreRecovers: the store write fails
// and, at that moment, the broker dies, so the Nack can't requeue the
// batch. A crashed non-HA broker has lost its copy, so the collector must
// retry the write itself (previously: the batch was silently dropped).
func TestBatchSurvivesConnectionLossWhenStoreRecovers(t *testing.T) {
	fastRetries(t)
	c, msgs, kill := fetchedBatch(t, 5)
	w := &flakyWriter{failFirst: 1, onFail: kill}
	pc := newTestPartitionConsumer(c, w)
	if ok := pc.process(msgs); !ok {
		t.Fatal("process reported failure although the local retry succeeded")
	}
	if w.stored.Load() != 5 || pc.Stats.Processed.Load() != 5 || pc.Stats.Unconfirmed.Load() != 0 {
		t.Fatalf("stored=%d processed=%d unconfirmed=%d", w.stored.Load(), pc.Stats.Processed.Load(), pc.Stats.Unconfirmed.Load())
	}
}

// TestUnstorableBatchIsCountedWhenEverythingFails: store down for longer
// than the retry budget and the broker gone - the attempt is bounded in
// time, counted in Stats.Unconfirmed, and reported (never silent).
func TestUnstorableBatchIsCountedWhenEverythingFails(t *testing.T) {
	fastRetries(t)
	c, msgs, kill := fetchedBatch(t, 4)
	w := &flakyWriter{failFirst: 1 << 30, onFail: kill}
	pc := newTestPartitionConsumer(c, w)
	start := time.Now()
	if ok := pc.process(msgs); ok {
		t.Fatal("process reported success")
	}
	if pc.Stats.Unconfirmed.Load() != 4 || w.calls != int32(1+LocalWriteRetries) {
		t.Fatalf("unconfirmed=%d write attempts=%d", pc.Stats.Unconfirmed.Load(), w.calls)
	}
	if time.Since(start) > 3*time.Second {
		t.Fatal("retry budget not bounded")
	}
}

// TestBrokerKeepsBatchWhenNackSucceeds is the normal failure path for
// contrast: store down, broker reachable - no local retry, no loss; the
// broker holds the batch for redelivery.
func TestBrokerKeepsBatchWhenNackSucceeds(t *testing.T) {
	fastRetries(t)
	c, msgs, _ := fetchedBatch(t, 3)
	w := &flakyWriter{failFirst: 1 << 30}
	pc := newTestPartitionConsumer(c, w)
	_ = pc.process(msgs)
	if w.calls != 1 || pc.Stats.Unconfirmed.Load() != 0 {
		t.Fatalf("write attempts=%d unconfirmed=%d (want 1, 0: the broker owns the retry)", w.calls, pc.Stats.Unconfirmed.Load())
	}
	again, err := c.NextBatch(context.Background(), 10)
	if err != nil || len(again) != 3 {
		t.Fatalf("batch not redelivered by the broker: %d, %v", len(again), err)
	}
}

// TestUnconfirmedBatchIsRedeliveredWhileTheBrokerLives is why "unconfirmed"
// is not "lost": only this collector's connection dies (the broker keeps
// running), and the store stays down through every local retry. The broker
// still holds the batch in flight, so after the visibility timeout a new
// consumer receives exactly the same messages.
func TestUnconfirmedBatchIsRedeliveredWhileTheBrokerLives(t *testing.T) {
	fastRetries(t)
	broker := mq.NewBroker(mq.WithVisibilityTimeout(100 * time.Millisecond))
	topic, _ := broker.CreateTopic("t", 1, 64)
	server, err := mq.Listen("127.0.0.1:0", broker, 1, 64)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Close(); _ = broker.Close() })
	data, _ := validRow("gpu-conn").Encode()
	for i := 0; i < 4; i++ {
		_, _ = topic.Publish(context.Background(), "k", data)
	}

	first, err := mq.Dial(server.Addr())
	if err != nil {
		t.Fatal(err)
	}
	c := first.NewConsumer("t", 0, "c1")
	msgs, err := c.NextBatch(context.Background(), 4)
	if err != nil || len(msgs) != 4 {
		t.Fatalf("fetch: %d, %v", len(msgs), err)
	}
	w := &flakyWriter{failFirst: 1 << 30, onFail: func() { _ = first.Close() }}
	pc := newTestPartitionConsumer(c, w)
	if ok := pc.process(msgs); ok {
		t.Fatal("process reported success")
	}
	if pc.Stats.Unconfirmed.Load() != 4 {
		t.Fatalf("unconfirmed=%d, want 4", pc.Stats.Unconfirmed.Load())
	}

	second, err := mq.Dial(server.Addr())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = second.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var got []uint64
	for len(got) < 4 {
		again, err := second.NewConsumer("t", 0, "c2").NextBatch(ctx, 10)
		if err != nil {
			t.Fatalf("redelivery: got offsets %v, then %v", got, err)
		}
		for _, m := range again {
			got = append(got, m.Offset)
		}
	}
	for i, m := range msgs {
		if got[i] != m.Offset {
			t.Fatalf("redelivered offsets %v, want those of the unconfirmed batch", got)
		}
	}
}
