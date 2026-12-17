package mq

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

// TestOffsetsMatchDeliveryOrderUnderConcurrentPublishers pins the
// per-partition FIFO contract: with many goroutines publishing to one
// partition at once, consumers must see offsets 1, 2, 3, ... in exactly
// that order. Before pubLock, offset assignment and the channel send were
// two separate steps, so two publishers could enqueue in the opposite
// order from the offsets they'd been given.
func TestOffsetsMatchDeliveryOrderUnderConcurrentPublishers(t *testing.T) {
	b := NewBroker()
	defer b.Close()
	topic, err := b.CreateTopic("t", 1, 64)
	if err != nil {
		t.Fatal(err)
	}
	const producers, perProducer = 16, 500
	total := producers * perProducer

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	for p := 0; p < producers; p++ {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			for i := 0; i < perProducer; i++ {
				if _, err := topic.PublishToPartition(ctx, 0, fmt.Sprintf("k%d", p), []byte("v")); err != nil {
					t.Errorf("publish: %v", err)
					return
				}
			}
		}(p)
	}

	c, _ := topic.Subscribe(0, "c")
	for want := uint64(1); want <= uint64(total); want++ {
		msg, err := c.Next(ctx)
		if err != nil {
			t.Fatalf("next: %v", err)
		}
		if msg.Offset != want {
			t.Fatalf("delivery order broke offset sequence: got offset %d, want %d", msg.Offset, want)
		}
	}
	wg.Wait()
	if got := topic.Stats()[0].Published; got != uint64(total) {
		t.Fatalf("Published = %d, want %d", got, total)
	}
}

// TestAbandonedPublishLeavesNoOffsetGap: a publish that gives up on a full
// buffer must not consume an offset.
func TestAbandonedPublishLeavesNoOffsetGap(t *testing.T) {
	b := NewBroker()
	defer b.Close()
	topic, _ := b.CreateTopic("t", 1, 1)
	bg := context.Background()
	if _, err := topic.PublishToPartition(bg, 0, "k", []byte("1")); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(bg, 20*time.Millisecond)
	defer cancel()
	if _, err := topic.PublishToPartition(ctx, 0, "k", []byte("lost")); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected deadline exceeded on full buffer, got %v", err)
	}
	c, _ := topic.Subscribe(0, "c")
	if m, _ := c.Next(bg); m.Offset != 1 {
		t.Fatalf("first offset = %d", m.Offset)
	}
	if _, err := topic.PublishToPartition(bg, 0, "k", []byte("2")); err != nil {
		t.Fatal(err)
	}
	if m, _ := c.Next(bg); m.Offset != 2 || string(m.Value) != "2" {
		t.Fatalf("expected offset 2 with no gap, got %d (%q)", m.Offset, m.Value)
	}
}

func TestNextBatchReturnsBufferedWithoutWaiting(t *testing.T) {
	b := NewBroker()
	defer b.Close()
	topic, _ := b.CreateTopic("t", 1, 32)
	bg := context.Background()
	for i := 0; i < 5; i++ {
		_, _ = topic.PublishToPartition(bg, 0, "k", []byte{byte(i)})
	}
	c, _ := topic.Subscribe(0, "c")

	start := time.Now()
	batch, err := c.NextBatch(bg, 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(batch) != 5 {
		t.Fatalf("batch len = %d, want 5 (all buffered)", len(batch))
	}
	if time.Since(start) > 500*time.Millisecond {
		t.Fatal("NextBatch waited for the batch to fill")
	}
	for i, m := range batch {
		if m.Offset != uint64(i+1) {
			t.Fatalf("batch out of order at %d: offset %d", i, m.Offset)
		}
	}

	for i := 0; i < 3; i++ {
		_, _ = topic.PublishToPartition(bg, 0, "k", []byte{byte(i)})
	}
	if batch, _ = c.NextBatch(bg, 2); len(batch) != 2 {
		t.Fatalf("max not honored: %d", len(batch))
	}
	if batch, _ = c.NextBatch(bg, 0); len(batch) != 1 {
		t.Fatalf("max<=1 should behave like Next: %d", len(batch))
	}
	if st := topic.Stats()[0]; st.Delivered != 8 {
		t.Fatalf("Delivered = %d, want 8", st.Delivered)
	}
}

func TestRemoteBatchRoundTrip(t *testing.T) {
	server, broker := startTestServer(t)
	client, err := Dial(server.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := client.EnsureTopic(ctx, "bt", 1, 64); err != nil {
		t.Fatal(err)
	}

	msgs := make([]KeyValue, 10)
	for i := range msgs {
		msgs[i] = KeyValue{Key: "host/gpu", Value: []byte(fmt.Sprint(i))}
	}
	n, err := client.PublishBatch(ctx, "bt", msgs)
	if err != nil || n != 10 {
		t.Fatalf("PublishBatch = %d, %v", n, err)
	}

	consumer := client.NewConsumer("bt", 0, "c")
	got, err := consumer.NextBatch(ctx, 4)
	if err != nil || len(got) != 4 {
		t.Fatalf("NextBatch = %d, %v", len(got), err)
	}
	for i, m := range got {
		if string(m.Value) != fmt.Sprint(i) || m.Offset != uint64(i+1) || m.Partition != 0 {
			t.Fatalf("unexpected message %d: %+v", i, m)
		}
	}
	if err := consumer.AckBatch(ctx, got); err != nil {
		t.Fatal(err)
	}
	rest, err := consumer.NextBatch(ctx, 100)
	if err != nil || len(rest) != 6 {
		t.Fatalf("second NextBatch = %d, %v", len(rest), err)
	}
	if err := consumer.NackBatch(ctx, rest[:2], errors.New("store down")); err != nil {
		t.Fatal(err)
	}
	redelivered, err := consumer.NextBatch(ctx, 100)
	if err != nil || len(redelivered) != 2 || redelivered[0].Offset != 5 || redelivered[1].Offset != 6 {
		t.Fatalf("redelivery should keep original offsets 5,6: %+v, %v", redelivered, err)
	}

	topic, _ := broker.Topic("bt")
	st := topic.Stats()[0]
	if st.Acked != 4 || st.Nacked != 2 || st.Published != 10 || st.Delivered != 12 {
		t.Fatalf("unexpected stats: %+v", st)
	}

	// An empty long poll returns DeadlineExceeded, not an empty batch.
	short, cancelShort := context.WithTimeout(ctx, 400*time.Millisecond)
	defer cancelShort()
	if _, err := consumer.NextBatch(short, 10); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected deadline exceeded on empty partition, got %v", err)
	}
}

func TestDrainingRejectsPublishesAndWaitDrained(t *testing.T) {
	server, broker := startTestServer(t)
	client, err := Dial(server.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := client.EnsureTopic(ctx, "d", 2, 16); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if _, _, err := client.Publish(ctx, "d", fmt.Sprint(i), []byte("x")); err != nil {
			t.Fatal(err)
		}
	}
	if broker.Buffered() != 3 {
		t.Fatalf("Buffered = %d", broker.Buffered())
	}

	broker.StartDraining()
	_, _, err = client.Publish(ctx, "d", "late", []byte("x"))
	if !IsDraining(err) {
		t.Fatalf("Publish during drain: want IsDraining, got %v", err)
	}
	if _, err := client.PublishBatch(ctx, "d", []KeyValue{{Key: "late"}}); !IsDraining(err) {
		t.Fatalf("PublishBatch during drain: want IsDraining, got %v", err)
	}
	if IsConnectionLost(err) {
		t.Fatal("draining must not look like a lost connection (producers would reconnect-loop)")
	}

	// Still not drained: WaitDrained must honor its ctx.
	short, cancelShort := context.WithTimeout(ctx, 60*time.Millisecond)
	defer cancelShort()
	if err := broker.WaitDrained(short, 10*time.Millisecond); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("WaitDrained before consumption: %v", err)
	}

	// Consumers keep working during a drain; once they empty it, it's drained.
	done := make(chan error, 1)
	go func() { done <- broker.WaitDrained(ctx, 10*time.Millisecond) }()
	for p := 0; p < 2; p++ {
		c := client.NewConsumer("d", p, "c")
		for {
			fctx, fcancel := context.WithTimeout(ctx, 400*time.Millisecond)
			batch, err := c.NextBatch(fctx, 10)
			fcancel()
			if errors.Is(err, context.DeadlineExceeded) {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
			_ = c.AckBatch(ctx, batch)
		}
	}
	if err := <-done; err != nil {
		t.Fatalf("WaitDrained after consumption: %v", err)
	}
	if IsDraining(nil) || IsDraining(errors.New("other")) {
		t.Fatal("IsDraining false positives")
	}
}

func TestPollTimeoutLeavesReplyGrace(t *testing.T) {
	if d, ok := pollTimeout(context.Background()); !ok || d != defaultPollTimeout {
		t.Fatalf("no deadline: %v %v", d, ok)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	d, ok := pollTimeout(ctx)
	if !ok {
		t.Fatal("1s deadline should allow a fetch")
	}
	dl, _ := ctx.Deadline()
	if time.Until(dl)-d < fetchReplyGrace-10*time.Millisecond {
		t.Fatalf("server poll %v leaves less than %v grace before the client deadline", d, fetchReplyGrace)
	}
	tight, cancel2 := context.WithTimeout(context.Background(), fetchReplyGrace/2)
	defer cancel2()
	if _, ok := pollTimeout(tight); ok {
		t.Fatal("a deadline inside the grace window must not issue a fetch")
	}
	long, cancel3 := context.WithTimeout(context.Background(), time.Hour)
	defer cancel3()
	if d, _ := pollTimeout(long); d != defaultPollTimeout {
		t.Fatalf("long deadline should cap at default: %v", d)
	}
}

// TestCancelledFetchLosesMessageButDeadlineFetchDoesNot pins down, in a
// deterministic way, the shutdown hazard cmd/collector's fetch loop is built
// around. Cancelling the ctx of an in-flight long poll abandons it on the
// client, but the broker keeps polling on the call's behalf and dequeues
// the next message into a reply nobody reads: that message is counted as
// delivered and is gone. Stopping by deadline instead (server poll timeout
// strictly shorter than the client deadline, see pollTimeout) means the
// broker always answers before the client stops listening, so a message
// published after the fetch returned stays buffered for the next fetch.
func TestCancelledFetchLosesMessageButDeadlineFetchDoesNot(t *testing.T) {
	server, broker := startTestServer(t)
	client, err := Dial(server.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	bg := context.Background()
	if _, err := client.EnsureTopic(bg, "s", 1, 16); err != nil {
		t.Fatal(err)
	}
	topic, _ := broker.Topic("s")
	c := client.NewConsumer("s", 0, "c")

	// Hazard: cancel mid-poll, then publish.
	ctx, cancel := context.WithCancel(bg)
	errc := make(chan error, 1)
	go func() { _, err := c.NextBatch(ctx, 10); errc <- err }()
	time.Sleep(100 * time.Millisecond)
	cancel()
	if err := <-errc; !errors.Is(err, context.Canceled) {
		t.Fatalf("expected Canceled, got %v", err)
	}
	if _, _, err := client.Publish(bg, "s", "k", []byte("lost")); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	probe, cancelProbe := context.WithTimeout(bg, 600*time.Millisecond)
	_, err = c.NextBatch(probe, 10)
	cancelProbe()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected the message to have been swallowed by the abandoned poll, got %v", err)
	}
	if st := topic.Stats()[0]; st.Delivered != 1 || st.Buffered != 0 {
		t.Fatalf("expected 1 delivered-into-the-void, 0 buffered: %+v", st)
	}

	// Safe pattern: deadline-bounded fetch, then publish, then fetch again.
	dctx, dcancel := context.WithTimeout(bg, fetchReplyGrace+150*time.Millisecond)
	_, err = c.NextBatch(dctx, 10)
	dcancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded on empty partition, got %v", err)
	}
	if _, _, err := client.Publish(bg, "s", "k", []byte("kept")); err != nil {
		t.Fatal(err)
	}
	got, err := c.NextBatch(bg, 10)
	if err != nil || len(got) != 1 || string(got[0].Value) != "kept" {
		t.Fatalf("message published after a deadline-bounded fetch must be delivered next: %+v, %v", got, err)
	}
}

// TestCrashedConsumerBatchIsRedelivered: a consumer fetches a batch and
// dies without Ack or Nack. Once the visibility timeout passes, the broker
// redelivers the batch to another consumer - same offsets, nothing lost.
// (Before in-flight tracking existed, this batch was simply gone.)
func TestCrashedConsumerBatchIsRedelivered(t *testing.T) {
	broker := NewBroker(WithVisibilityTimeout(300 * time.Millisecond))
	server, err := Listen("127.0.0.1:0", broker, 1, 16)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	defer broker.Close()
	bg := context.Background()
	topic, _ := broker.EnsureTopic("crash", 1, 16)
	for i := 0; i < 3; i++ {
		_, _ = topic.PublishToPartition(bg, 0, "k", []byte("x"))
	}
	crashing, err := Dial(server.Addr())
	if err != nil {
		t.Fatal(err)
	}
	if got, err := crashing.NewConsumer("crash", 0, "c1").NextBatch(bg, 10); err != nil || len(got) != 3 {
		t.Fatalf("fetch: %d %v", len(got), err)
	}
	_ = crashing.Close() // "crash": no Ack, no Nack
	if st := topic.Stats()[0]; st.InFlight != 3 || st.Buffered != 0 {
		t.Fatalf("after crash: %+v", st)
	}

	survivor, err := Dial(server.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer survivor.Close()
	c2 := survivor.NewConsumer("crash", 0, "c2")
	ctx, cancel := context.WithTimeout(bg, 3*time.Second)
	defer cancel()
	got, err := c2.NextBatch(ctx, 10)
	if err != nil || len(got) != 3 {
		t.Fatalf("expected the crashed consumer's batch to be redelivered: %d, %v", len(got), err)
	}
	for i, m := range got {
		if m.Offset != uint64(i+1) {
			t.Fatalf("redelivered out of order: %+v", got)
		}
	}
	if err := c2.AckBatch(bg, got); err != nil {
		t.Fatal(err)
	}
	if st := topic.Stats()[0]; st.Redelivered != 3 || st.Acked != 3 || st.InFlight != 0 || st.Buffered != 0 {
		t.Fatalf("stats: %+v", st)
	}
}

// TestLateAckAfterRedeliveryIsHarmless: at-least-once means a slow consumer
// can ack after its message was already redelivered and acked by someone
// else; the late ack must be a no-op, not an error or a double count.
func TestLateAckAfterRedeliveryIsHarmless(t *testing.T) {
	b := NewBroker(WithVisibilityTimeout(50 * time.Millisecond))
	defer b.Close()
	topic, _ := b.CreateTopic("t", 1, 4)
	bg := context.Background()
	_, _ = topic.PublishToPartition(bg, 0, "k", []byte("v"))
	slow, _ := topic.Subscribe(0, "slow")
	m1, _ := slow.Next(bg)
	fast, _ := topic.Subscribe(0, "fast")
	ctx, cancel := context.WithTimeout(bg, 2*time.Second)
	defer cancel()
	m2, err := fast.Next(ctx) // waits for the redelivery
	if err != nil || m2.Offset != m1.Offset {
		t.Fatalf("redelivery: %+v %v", m2, err)
	}
	fast.Ack(m2)
	slow.Ack(m1) // late
	if st := topic.Stats()[0]; st.Acked != 1 || st.InFlight != 0 {
		t.Fatalf("late ack miscounted: %+v", st)
	}
}

// TestNackRedeliversAtFrontInOrder: a Nacked batch goes back ahead of newer
// messages, in offset order, so a retry isn't overtaken.
func TestNackRedeliversAtFrontInOrder(t *testing.T) {
	b := NewBroker()
	defer b.Close()
	topic, _ := b.CreateTopic("t", 1, 16)
	bg := context.Background()
	for i := 0; i < 3; i++ {
		_, _ = topic.PublishToPartition(bg, 0, "k", []byte{byte(i)})
	}
	c, _ := topic.Subscribe(0, "c")
	first, _ := c.NextBatch(bg, 2)                         // offsets 1,2
	_, _ = topic.PublishToPartition(bg, 0, "k", []byte{9}) // offset 4
	c.Nack(first[1], nil)
	c.Nack(first[0], nil)
	got, _ := c.NextBatch(bg, 10)
	var offs []uint64
	for _, m := range got {
		offs = append(offs, m.Offset)
	}
	if fmt.Sprint(offs) != "[1 2 3 4]" {
		t.Fatalf("delivery order after nack = %v, want [1 2 3 4]", offs)
	}
}
