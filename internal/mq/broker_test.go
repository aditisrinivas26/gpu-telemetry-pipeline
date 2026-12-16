package mq

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"testing"
	"time"
)

func TestCreateTopicValidation(t *testing.T) {
	b := NewBroker()
	if _, err := b.CreateTopic("t", 0, 10); !errors.Is(err, ErrNoPartitions) {
		t.Fatalf("want ErrNoPartitions, got %v", err)
	}
	if _, err := b.CreateTopic("t", 2, 10); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if _, err := b.CreateTopic("t", 2, 10); !errors.Is(err, ErrTopicExists) {
		t.Fatalf("want ErrTopicExists, got %v", err)
	}
}

func TestCreateTopicRejectsNegativeBufferSize(t *testing.T) {
	b := NewBroker()
	if _, err := b.CreateTopic("t", 2, -1); !errors.Is(err, ErrInvalidBufferSize) {
		t.Fatalf("want ErrInvalidBufferSize, got %v", err)
	}
}

func TestEnsureTopicFallsBackToDefaultsOnInvalidConfig(t *testing.T) {
	b := NewBroker()
	// Zero/negative partitions and a negative buffer size must not panic
	// inside make(); EnsureTopic should fall back to the package defaults.
	topic, err := b.EnsureTopic("auto", 0, -5)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if topic.NumPartitions() != DefaultPartitions {
		t.Fatalf("want %d partitions (default), got %d", DefaultPartitions, topic.NumPartitions())
	}
}

func TestTopicNotFound(t *testing.T) {
	b := NewBroker()
	if _, err := b.Topic("missing"); !errors.Is(err, ErrTopicNotFound) {
		t.Fatalf("want ErrTopicNotFound, got %v", err)
	}
}

func TestPublishSubscribeRoundTrip(t *testing.T) {
	b := NewBroker()
	topic, err := b.CreateTopic("telemetry", 4, 10)
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	msg, err := topic.Publish(ctx, "gpu-0", []byte("hello"))
	if err != nil {
		t.Fatal(err)
	}

	consumer, err := topic.Subscribe(msg.Partition, "c1")
	if err != nil {
		t.Fatal(err)
	}
	got, err := consumer.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if string(got.Value) != "hello" || got.Key != "gpu-0" {
		t.Fatalf("unexpected message: %+v", got)
	}
	consumer.Ack(got)
}

func TestKeyedPartitioningIsStable(t *testing.T) {
	b := NewBroker()
	topic, err := b.CreateTopic("telemetry", 8, 10)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	var firstPartition int
	for i := 0; i < 5; i++ {
		msg, err := topic.Publish(ctx, "host-a/0", []byte("x"))
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			firstPartition = msg.Partition
		} else if msg.Partition != firstPartition {
			t.Fatalf("expected stable partition for same key, got %d want %d", msg.Partition, firstPartition)
		}
	}
}

func TestInvalidPartition(t *testing.T) {
	b := NewBroker()
	topic, err := b.CreateTopic("t", 2, 10)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := topic.PublishToPartition(context.Background(), 5, "k", []byte("v")); !errors.Is(err, ErrInvalidPartition) {
		t.Fatalf("want ErrInvalidPartition, got %v", err)
	}
	if _, err := topic.Subscribe(5, "c"); !errors.Is(err, ErrInvalidPartition) {
		t.Fatalf("want ErrInvalidPartition, got %v", err)
	}
}

func TestBackpressureBlocksUntilContextCancelled(t *testing.T) {
	b := NewBroker()
	topic, err := b.CreateTopic("t", 1, 1) // buffer of exactly one message
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := topic.PublishToPartition(ctx, 0, "k", []byte("1")); err != nil {
		t.Fatal(err)
	}

	// Buffer is now full; a second publish must block until the deadline.
	deadlineCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err = topic.PublishToPartition(deadlineCtx, 0, "k", []byte("2"))
	elapsed := time.Since(start)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("want DeadlineExceeded, got %v", err)
	}
	if elapsed < 40*time.Millisecond {
		t.Fatalf("publish returned too early (%s), backpressure not applied", elapsed)
	}
}

func TestBackpressureUnblocksOnceConsumed(t *testing.T) {
	b := NewBroker()
	topic, err := b.CreateTopic("t", 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := topic.PublishToPartition(ctx, 0, "k", []byte("1")); err != nil {
		t.Fatal(err)
	}

	consumer, err := topic.Subscribe(0, "c")
	if err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() {
		_, err := topic.PublishToPartition(ctx, 0, "k", []byte("2"))
		done <- err
	}()

	// Give the publisher a moment to actually block before draining.
	time.Sleep(20 * time.Millisecond)
	if _, err := consumer.Next(ctx); err != nil {
		t.Fatal(err)
	}

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("unexpected publish error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("publish did not unblock after consumer drained the buffer")
	}
}

func TestCloseUnblocksPublishAndNext(t *testing.T) {
	b := NewBroker()
	topic, err := b.CreateTopic("t", 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	consumer, err := topic.Subscribe(0, "c")
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	wg.Add(1)
	var nextErr error
	go func() {
		defer wg.Done()
		_, nextErr = consumer.Next(ctx)
	}()

	time.Sleep(20 * time.Millisecond)
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	if !errors.Is(nextErr, ErrClosed) {
		t.Fatalf("want ErrClosed, got %v", nextErr)
	}

	if _, err := topic.PublishToPartition(ctx, 0, "k", []byte("x")); !errors.Is(err, ErrClosed) {
		t.Fatalf("want ErrClosed, got %v", err)
	}
}

func TestNackRequeuesBestEffort(t *testing.T) {
	b := NewBroker()
	topic, err := b.CreateTopic("t", 1, 2)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := topic.PublishToPartition(ctx, 0, "k", []byte("v")); err != nil {
		t.Fatal(err)
	}

	consumer, err := topic.Subscribe(0, "c")
	if err != nil {
		t.Fatal(err)
	}
	msg, err := consumer.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	consumer.Nack(msg, errors.New("boom"))

	redelivered, err := consumer.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if string(redelivered.Value) != "v" {
		t.Fatalf("expected requeued message to be redelivered, got %+v", redelivered)
	}

	stats := topic.Stats()[0]
	if stats.Nacked != 1 {
		t.Fatalf("want 1 nack recorded, got %d", stats.Nacked)
	}
}

func TestAssignPartitions(t *testing.T) {
	cases := []struct {
		numPartitions, index, total int
		want                        []int
	}{
		{10, 0, 1, []int{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}},
		{10, 0, 2, []int{0, 2, 4, 6, 8}},
		{10, 1, 2, []int{1, 3, 5, 7, 9}},
		{3, 0, 10, []int{0}},
		{3, 5, 10, nil}, // shard index beyond the partition count owns nothing, not a crash
	}
	for _, c := range cases {
		got := AssignPartitions(c.numPartitions, c.index, c.total)
		if !equalInts(got, c.want) {
			t.Fatalf("AssignPartitions(%d,%d,%d) = %v, want %v", c.numPartitions, c.index, c.total, got, c.want)
		}
	}
}

// TestNextRespectsExplicitCancellation covers the cancelled (not just
// timed-out) path: Next must return promptly with ctx.Err() the moment the
// caller cancels, even though the broker itself stays open the whole time.
func TestNextRespectsExplicitCancellation(t *testing.T) {
	b := NewBroker()
	topic, err := b.CreateTopic("t", 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	consumer, err := topic.Subscribe(0, "c")
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() {
		_, err := consumer.Next(ctx)
		errc <- err
	}()

	time.Sleep(20 * time.Millisecond) // let the goroutine actually block
	start := time.Now()
	cancel()

	select {
	case err := <-errc:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("want context.Canceled, got %v", err)
		}
		if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
			t.Fatalf("Next took too long to observe cancellation: %s", elapsed)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Next did not return after context cancellation")
	}

	// The broker itself must remain usable - cancellation of one caller's
	// context must not have touched broker/topic state.
	if _, err := topic.PublishToPartition(context.Background(), 0, "k", []byte("v")); err != nil {
		t.Fatalf("broker unusable after an unrelated context was cancelled: %v", err)
	}
}

// TestPublishRespectsExplicitCancellation is the Publish-side counterpart:
// a full buffer plus a cancelled (not timed-out) context must unblock
// Publish promptly with ctx.Err().
func TestPublishRespectsExplicitCancellation(t *testing.T) {
	b := NewBroker()
	topic, err := b.CreateTopic("t", 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := topic.PublishToPartition(context.Background(), 0, "k", []byte("1")); err != nil {
		t.Fatal(err) // fill the one-slot buffer
	}

	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() {
		_, err := topic.PublishToPartition(ctx, 0, "k", []byte("2"))
		errc <- err
	}()

	time.Sleep(20 * time.Millisecond)
	cancel()

	select {
	case err := <-errc:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("want context.Canceled, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Publish did not return after context cancellation")
	}
}

// TestBrokerCloseLeavesNoGoroutinesInMemory exercises the pure in-memory
// path (no network transport involved): many goroutines blocked on Next
// across several topics/partitions with a background context must all
// return once Broker.Close() is called, and the process's goroutine count
// must return to baseline - i.e. the broker itself leaks nothing even
// though it spawns no goroutines of its own.
func TestBrokerCloseLeavesNoGoroutinesInMemory(t *testing.T) {
	before := runtime.NumGoroutine()

	b := NewBroker()
	const topics, partitionsPerTopic = 3, 2
	var consumers []*Consumer
	for i := 0; i < topics; i++ {
		topic, err := b.CreateTopic(string(rune('a'+i)), partitionsPerTopic, 4)
		if err != nil {
			t.Fatal(err)
		}
		for p := 0; p < partitionsPerTopic; p++ {
			c, err := topic.Subscribe(p, "c")
			if err != nil {
				t.Fatal(err)
			}
			consumers = append(consumers, c)
		}
	}

	var wg sync.WaitGroup
	for _, c := range consumers {
		wg.Add(1)
		go func(c *Consumer) {
			defer wg.Done()
			_, _ = c.Next(context.Background())
		}(c)
	}

	time.Sleep(50 * time.Millisecond)
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("consumers did not unblock after Broker.Close()")
	}

	deadline := time.Now().Add(2 * time.Second)
	for {
		after := runtime.NumGoroutine()
		if after <= before {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("goroutine leak: before=%d after=%d", before, after)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func equalInts(a, b []int) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
