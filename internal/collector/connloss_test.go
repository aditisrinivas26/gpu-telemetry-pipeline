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
// and, at that moment, the broker connection dies, so the Nack can't
// requeue the batch. The collector holds the only copy; it must retry the
// write itself (previously: the batch was silently dropped).
func TestBatchSurvivesConnectionLossWhenStoreRecovers(t *testing.T) {
	fastRetries(t)
	c, msgs, kill := fetchedBatch(t, 5)
	w := &flakyWriter{failFirst: 1, onFail: kill}
	pc := newTestPartitionConsumer(c, w)
	if ok := pc.process(msgs); !ok {
		t.Fatal("process reported failure although the local retry succeeded")
	}
	if w.stored.Load() != 5 || pc.Stats.Processed.Load() != 5 || pc.Stats.Lost.Load() != 0 {
		t.Fatalf("stored=%d processed=%d lost=%d", w.stored.Load(), pc.Stats.Processed.Load(), pc.Stats.Lost.Load())
	}
}

// TestBatchLossIsCountedWhenEverythingFails: store down for longer than the
// retry budget and the broker gone - the loss is bounded in time, counted
// in Stats.Lost, and reported (never silent).
func TestBatchLossIsCountedWhenEverythingFails(t *testing.T) {
	fastRetries(t)
	c, msgs, kill := fetchedBatch(t, 4)
	w := &flakyWriter{failFirst: 1 << 30, onFail: kill}
	pc := newTestPartitionConsumer(c, w)
	start := time.Now()
	if ok := pc.process(msgs); ok {
		t.Fatal("process reported success")
	}
	if pc.Stats.Lost.Load() != 4 || w.calls != int32(1+LocalWriteRetries) {
		t.Fatalf("lost=%d write attempts=%d", pc.Stats.Lost.Load(), w.calls)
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
	if w.calls != 1 || pc.Stats.Lost.Load() != 0 {
		t.Fatalf("write attempts=%d lost=%d (want 1, 0: the broker owns the retry)", w.calls, pc.Stats.Lost.Load())
	}
	again, err := c.NextBatch(context.Background(), 10)
	if err != nil || len(again) != 3 {
		t.Fatalf("batch not redelivered by the broker: %d, %v", len(again), err)
	}
}
