package mq

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

// TestTenProducersTenConsumersNoDuplicatesNoLoss is the explicit "up to 10
// Streamer producers and 10 Collector consumers operate concurrently"
// scale test: 10 producer goroutines each publish a batch of uniquely
// keyed messages concurrently, 10 consumer goroutines (one per partition,
// via AssignPartitions with a 1:1 shard/partition mapping) drain and Ack
// them concurrently, and every message must be observed by exactly one
// consumer - no message lost, none delivered twice.
func TestTenProducersTenConsumersNoDuplicatesNoLoss(t *testing.T) {
	const (
		numPartitions   = 10
		numProducers    = 10
		numConsumers    = 10
		messagesPerProd = 50
		totalMessages   = numProducers * messagesPerProd
	)

	b := NewBroker()
	topic, err := b.CreateTopic("telemetry", numPartitions, 32)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Producers: each publishes messagesPerProd uniquely-keyed messages,
	// spread across partitions by varying the key.
	var producerWG sync.WaitGroup
	for p := 0; p < numProducers; p++ {
		producerWG.Add(1)
		go func(p int) {
			defer producerWG.Done()
			for i := 0; i < messagesPerProd; i++ {
				key := fmt.Sprintf("producer-%d/%d", p, i)
				if _, err := topic.Publish(ctx, key, []byte(key)); err != nil {
					t.Errorf("producer %d: publish %d: %v", p, i, err)
					return
				}
			}
		}(p)
	}

	// Consumers: one per partition (numConsumers == numPartitions here, the
	// natural "fully scaled out" case), each recording every payload it
	// sees and Acking it.
	var mu sync.Mutex
	seen := make(map[string]int) // payload -> delivery count
	var consumerWG sync.WaitGroup
	for c := 0; c < numConsumers; c++ {
		for _, partition := range AssignPartitions(numPartitions, c, numConsumers) {
			consumerWG.Add(1)
			go consumeAllFromPartition(t, topic, partition, &consumerWG, &mu, seen, totalMessages)
		}
	}

	producerWG.Wait()

	done := make(chan struct{})
	go func() {
		consumerWG.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(8 * time.Second):
		t.Fatal("consumers did not finish draining within the deadline")
	}

	mu.Lock()
	defer mu.Unlock()
	if len(seen) != totalMessages {
		t.Fatalf("want %d distinct messages delivered, got %d", totalMessages, len(seen))
	}
	for payload, count := range seen {
		if count != 1 {
			t.Fatalf("message %q delivered %d times, want exactly 1 (no duplicates)", payload, count)
		}
	}
}

// consumeAllFromPartition drains partition until the shared seen map
// reaches totalMessages or a short per-fetch timeout is hit repeatedly,
// recording and Acking every message.
func consumeAllFromPartition(t *testing.T, topic *Topic, partition int, wg *sync.WaitGroup, mu *sync.Mutex, seen map[string]int, totalMessages int) {
	defer wg.Done()

	consumer, err := topic.Subscribe(partition, fmt.Sprintf("consumer-p%d", partition))
	if err != nil {
		t.Errorf("subscribe partition %d: %v", partition, err)
		return
	}

	idleDeadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(idleDeadline) {
		mu.Lock()
		done := len(seen) >= totalMessages
		mu.Unlock()
		if done {
			return
		}

		fetchCtx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		msg, err := consumer.Next(fetchCtx)
		cancel()
		if err != nil {
			continue // timed out waiting for this partition; other partitions may still have work
		}

		mu.Lock()
		seen[string(msg.Value)]++
		mu.Unlock()
		consumer.Ack(msg)
		idleDeadline = time.Now().Add(3 * time.Second) // reset: this partition is still productive
	}
}
