package mq

import (
	"context"
	"sync"
	"time"
)

// Topic is a named stream split into a fixed number of partitions. Keyed
// messages (Key != "") always land on the same partition, which preserves
// per-key (e.g. per-GPU) ordering even though the topic as a whole is
// consumed concurrently by up to 10 collector instances.
type Topic struct {
	name       string
	partitions []*partition

	mu       sync.Mutex
	closed   chan struct{}
	closeErr error
}

func newTopic(name string, numPartitions, bufferSize int) *Topic {
	t := &Topic{name: name, closed: make(chan struct{})}
	t.partitions = make([]*partition, numPartitions)
	for i := range t.partitions {
		t.partitions[i] = newPartition(i, bufferSize)
	}
	return t
}

// Name returns the topic name.
func (t *Topic) Name() string { return t.name }

// NumPartitions returns the number of partitions the topic was created with.
func (t *Topic) NumPartitions() int { return len(t.partitions) }

// Publish enqueues value under key, routing deterministically to one of the
// topic's partitions. It blocks until the partition has room, ctx is done,
// or the topic/broker is closed.
func (t *Topic) Publish(ctx context.Context, key string, value []byte) (*Message, error) {
	return t.PublishToPartition(ctx, partitionFor(key, len(t.partitions)), key, value)
}

// PublishToPartition is like Publish but targets an explicit partition,
// which callers that want to control routing themselves (e.g. the RPC
// server, which partitions on behalf of remote producers) can use.
func (t *Topic) PublishToPartition(ctx context.Context, partition int, key string, value []byte) (*Message, error) {
	if partition < 0 || partition >= len(t.partitions) {
		return nil, ErrInvalidPartition
	}
	msg := &Message{
		Topic:     t.name,
		Partition: partition,
		Key:       key,
		Value:     value,
		Timestamp: time.Now().UTC(),
	}
	if err := t.partitions[partition].publish(ctx, msg, t.closed); err != nil {
		return nil, err
	}
	return msg, nil
}

// Subscribe returns a Consumer bound to a single partition of this topic.
// consumerID is used only for logging/observability.
func (t *Topic) Subscribe(partitionID int, consumerID string) (*Consumer, error) {
	if partitionID < 0 || partitionID >= len(t.partitions) {
		return nil, ErrInvalidPartition
	}
	return &Consumer{
		topic:      t,
		partition:  t.partitions[partitionID],
		consumerID: consumerID,
	}, nil
}

// Stats returns a snapshot of every partition's counters.
func (t *Topic) Stats() []Stats {
	out := make([]Stats, len(t.partitions))
	for i, p := range t.partitions {
		out[i] = p.stats()
	}
	return out
}

// close shuts the topic down, unblocking any Publish/Next calls currently
// in flight. Safe to call more than once and concurrently.
func (t *Topic) close() {
	t.mu.Lock()
	defer t.mu.Unlock()
	select {
	case <-t.closed:
	default:
		close(t.closed)
	}
}
