package collector

import (
	"context"
	"errors"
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

// discardLogger is a *slog.Logger that writes nowhere, for tests that
// don't care about log output and just need a non-nil *slog.Logger.
func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

type fakeWriter struct {
	mu      sync.Mutex
	entries []store.Entry
}

func (f *fakeWriter) Put(ctx context.Context, e store.Entry) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.entries = append(f.entries, e)
	return nil
}

func (f *fakeWriter) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.entries)
}

func newTestPartitionConsumer(c *mq.RemoteConsumer, w store.Writer) *PartitionConsumer {
	return &PartitionConsumer{Consumer: c, Writer: w, Log: discardLogger(), Stats: &Counters{}, BatchSize: 10}
}

func validRow(uuid string) telemetry.Row {
	return telemetry.Row{
		Timestamp:  time.Now().UTC().Format(time.RFC3339),
		MetricName: "DCGM_FI_DEV_GPU_UTIL",
		GPUID:      "0",
		Device:     "nvidia0",
		UUID:       uuid,
		ModelName:  "NVIDIA H100",
		Hostname:   "host-a",
		Value:      "42",
	}
}

// TestConsumePartitionDropsMalformedWithoutRedelivery is the regression
// test for the Ack/Nack livelock bug: a row that fails to parse (here, a
// missing UUID) must be permanently dropped (Acked, counted as malformed),
// not redelivered. Before the fix, the consume loop Nacked malformed rows,
// which best-effort-requeued them straight back onto the (now-empty)
// partition buffer - the same message would be refetched and fail
// identically forever.
func TestConsumePartitionDropsMalformedWithoutRedelivery(t *testing.T) {
	broker := mq.NewBroker()
	server, err := mq.Listen("127.0.0.1:0", broker, 1, 8)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer server.Close()

	producer, err := mq.Dial(server.Addr())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer producer.Close()

	ctx := context.Background()
	if _, err := producer.EnsureTopic(ctx, "t", 1, 8); err != nil {
		t.Fatalf("ensure topic: %v", err)
	}

	malformed := validRow("") // missing UUID -> store.ParseEntry rejects it
	malformedData, err := malformed.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := producer.Publish(ctx, "t", "bad", malformedData); err != nil {
		t.Fatalf("publish malformed: %v", err)
	}

	good := validRow("gpu-ok")
	goodData, err := good.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := producer.Publish(ctx, "t", "good", goodData); err != nil {
		t.Fatalf("publish good: %v", err)
	}

	consumerClient, err := mq.Dial(server.Addr())
	if err != nil {
		t.Fatalf("dial consumer: %v", err)
	}
	defer consumerClient.Close()
	consumer := consumerClient.NewConsumer("t", 0, "test-collector-p0")

	writer := &fakeWriter{}
	pc := newTestPartitionConsumer(consumer, writer)

	drainCtx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	_ = pc.Run(drainCtx)

	if got := pc.Stats.Malformed.Load(); got != 1 {
		t.Fatalf("want 1 malformed row counted, got %d", got)
	}
	if got := pc.Stats.Processed.Load(); got != 1 || writer.count() != 1 {
		t.Fatalf("want exactly 1 valid row processed, got processed=%d written=%d", got, writer.count())
	}

	// The critical assertion: the malformed message must not come back.
	// With the bug, it would already have been redelivered (and re-failed)
	// many times during the 2s drain above; this just double-checks the
	// partition is empty, not stuck replaying it.
	shortCtx, shortCancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer shortCancel()
	if _, err := consumer.Next(shortCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("want no further messages (partition should be drained, not looping on the malformed one), got err=%v", err)
	}
}

// TestConsumePartitionReturnsOnConnectionLoss is the regression test for
// the busy-loop found live on a real Kubernetes cluster (see
// docs/K8S_E2E_REPORT_2.md): once a broker connection dies, every
// subsequent consumer.Next fails identically and instantly with
// mq.IsConnectionLost(err) == true, so a collector that just logs and
// retries spins as fast as the CPU allows (283,662 log lines observed in
// a 5-second window). PartitionConsumer.Run must instead return that error
// promptly so runCollector's outer loop can reconnect, rather than
// looping on it itself.
func TestConsumePartitionReturnsOnConnectionLoss(t *testing.T) {
	broker := mq.NewBroker()
	server, err := mq.Listen("127.0.0.1:0", broker, 1, 8)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	if _, err := broker.CreateTopic("t", 1, 8); err != nil {
		t.Fatalf("create topic: %v", err)
	}

	consumerClient, err := mq.Dial(server.Addr())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer consumerClient.Close()
	consumer := consumerClient.NewConsumer("t", 0, "test-collector-p0")

	if err := server.Close(); err != nil {
		t.Fatalf("server close: %v", err)
	}

	pc := newTestPartitionConsumer(consumer, &fakeWriter{})

	done := make(chan error, 1)
	go func() {
		done <- pc.Run(context.Background())
	}()

	select {
	case err := <-done:
		if err == nil || !mq.IsConnectionLost(err) {
			t.Fatalf("want PartitionConsumer.Run to return a connection-lost error, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("PartitionConsumer.Run did not return promptly after the connection died - it would spin forever instead")
	}
}

// batchWriter is a store.BatchWriter that records batch sizes and can be
// told to fail or to block.
type batchWriter struct {
	mu      sync.Mutex
	batches []int
	total   int
	fail    atomic.Bool
	block   chan struct{} // if non-nil, PutBatch waits on it
	entered chan struct{}
}

func (b *batchWriter) Put(ctx context.Context, e store.Entry) error {
	return b.PutBatch(ctx, []store.Entry{e})
}

func (b *batchWriter) PutBatch(ctx context.Context, entries []store.Entry) error {
	if b.entered != nil {
		select {
		case b.entered <- struct{}{}:
		default:
		}
	}
	if b.block != nil {
		<-b.block
	}
	if b.fail.Load() {
		return errors.New("api unavailable")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.batches = append(b.batches, len(entries))
	b.total += len(entries)
	return nil
}

func (b *batchWriter) snapshot() (int, []int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.total, append([]int(nil), b.batches...)
}

// setupPartition starts a broker with one partition holding n valid rows and
// returns a remote consumer for it plus the broker's topic for stats.
func setupPartition(t *testing.T, n int) (*mq.RemoteConsumer, *mq.Topic) {
	t.Helper()
	broker := mq.NewBroker()
	topic, err := broker.CreateTopic("t", 1, 256)
	if err != nil {
		t.Fatal(err)
	}
	server, err := mq.Listen("127.0.0.1:0", broker, 1, 256)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Close() })
	data, err := validRow("gpu-batch").Encode()
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n; i++ {
		// Distinct timestamps aren't needed: the writer here is a fake.
		if _, err := topic.Publish(context.Background(), "k", data); err != nil {
			t.Fatal(err)
		}
	}
	client, err := mq.Dial(server.Addr())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client.NewConsumer("t", 0, "c-p0"), topic
}

func waitFor(t *testing.T, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal(msg)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestPartitionConsumerWritesAndAcksInBatches(t *testing.T) {
	consumer, topic := setupPartition(t, 25)
	w := &batchWriter{}
	pc := newTestPartitionConsumer(consumer, w)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- pc.Run(ctx) }()
	waitFor(t, func() bool { n, _ := w.snapshot(); return n == 25 }, "not all messages written")
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}

	_, batches := w.snapshot()
	if len(batches) > 5 {
		t.Fatalf("25 buffered messages at batch-size 10 took %d writes (%v); batching isn't happening", len(batches), batches)
	}
	for _, b := range batches {
		if b > 10 {
			t.Fatalf("batch of %d exceeds batch-size 10", b)
		}
	}
	st := topic.Stats()[0]
	if st.Acked != 25 || st.Buffered != 0 || pc.Stats.Processed.Load() != 25 {
		t.Fatalf("stats: %+v processed=%d", st, pc.Stats.Processed.Load())
	}
}

// TestPartitionConsumerBacksOffAndRedeliversOnWriteFailure: a failing store
// write Nacks the batch (so nothing is lost) and backs off exponentially
// instead of hot-looping on redeliveries; once the store recovers, every
// message lands.
func TestPartitionConsumerBacksOffAndRedeliversOnWriteFailure(t *testing.T) {
	oldMin, oldMax := WriteBackoffMin, WriteBackoffMax
	WriteBackoffMin, WriteBackoffMax = 20*time.Millisecond, 80*time.Millisecond
	defer func() { WriteBackoffMin, WriteBackoffMax = oldMin, oldMax }()

	consumer, topic := setupPartition(t, 5)
	w := &batchWriter{}
	w.fail.Store(true)
	pc := newTestPartitionConsumer(consumer, w)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- pc.Run(ctx) }()

	time.Sleep(400 * time.Millisecond)
	attempts := topic.Stats()[0].Nacked / 5
	// Without backoff this is thousands of attempts; with 20->80ms capped
	// backoff it's about 400/80 + a few.
	if attempts < 2 || attempts > 15 {
		t.Fatalf("%d failed write attempts in 400ms: backoff not applied (or not retrying)", attempts)
	}
	if topic.Stats()[0].Dropped != 0 {
		t.Fatal("nacked messages were dropped")
	}

	w.fail.Store(false)
	waitFor(t, func() bool { n, _ := w.snapshot(); return n == 5 }, "messages not redelivered after the store recovered")
	cancel()
	<-done
	if pc.backoff != 0 {
		t.Fatalf("backoff not reset after success: %v", pc.backoff)
	}
}

// TestPartitionConsumerFinishesInFlightBatchOnShutdown: SIGTERM (ctx
// cancel) arriving while a batch is being written must not abandon it -
// run waits for the write and acks it before returning.
func TestPartitionConsumerFinishesInFlightBatchOnShutdown(t *testing.T) {
	consumer, topic := setupPartition(t, 3)
	w := &batchWriter{block: make(chan struct{}), entered: make(chan struct{}, 1)}
	pc := newTestPartitionConsumer(consumer, w)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- pc.Run(ctx) }()
	<-w.entered
	cancel()
	select {
	case <-done:
		t.Fatal("run returned while a batch was still being written")
	case <-time.After(100 * time.Millisecond):
	}
	close(w.block)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	st := topic.Stats()[0]
	if st.Acked != 3 || st.Buffered != 0 {
		t.Fatalf("in-flight batch not acked on shutdown: %+v", st)
	}
}

func TestPartitionConsumerStopsPromptlyWhenIdle(t *testing.T) {
	consumer, _ := setupPartition(t, 0)
	pc := newTestPartitionConsumer(consumer, &batchWriter{})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- pc.Run(ctx) }()
	time.Sleep(50 * time.Millisecond)
	start := time.Now()
	cancel()
	<-done
	if d := time.Since(start); d > FetchWindow+500*time.Millisecond {
		t.Fatalf("idle consumer took %v to stop (bound: FetchWindow=%v)", d, FetchWindow)
	}
}

func TestClampBatchSize(t *testing.T) {
	for in, want := range map[int]int{-5: 1, 0: 1, 1: 1, 100: 100, store.MaxIngestBatch + 1: store.MaxIngestBatch} {
		if got := ClampBatchSize(in); got != want {
			t.Errorf("ClampBatchSize(%d) = %d, want %d", in, got, want)
		}
	}
}
