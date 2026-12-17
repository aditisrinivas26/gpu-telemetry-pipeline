package mq

import (
	"context"
	"sync"
	"time"
)

// Topic is a named stream split into a fixed number of partitions. Keyed
// messages (Key != "") always land on the same partition, which preserves
// per-key (e.g. per-GPU) ordering even though the topic as a whole is
// consumed concurrently by many collector instances.
type Topic struct {
	name       string
	partitions []*partition
	bufferSize int
	visibility time.Duration

	mu     sync.Mutex
	closed chan struct{}
	wg     sync.WaitGroup
	hook   func(Op) // replication hook; nil when not replicating
}

func newTopic(name string, numPartitions, bufferSize int, visibility time.Duration) *Topic {
	if visibility <= 0 {
		visibility = DefaultVisibilityTimeout
	}
	t := &Topic{name: name, bufferSize: bufferSize, visibility: visibility, closed: make(chan struct{})}
	t.partitions = make([]*partition, numPartitions)
	for i := range t.partitions {
		t.partitions[i] = newPartition(i, bufferSize)
	}
	t.wg.Add(1)
	go t.reapLoop()
	return t
}

// reapLoop redelivers expired in-flight messages. It runs at a quarter of
// the visibility timeout (bounded to [10ms, 5s]), so a message is
// redelivered at most ~25% later than its deadline.
func (t *Topic) reapLoop() {
	defer t.wg.Done()
	every := t.visibility / 4
	if every < 10*time.Millisecond {
		every = 10 * time.Millisecond
	}
	if every > 5*time.Second {
		every = 5 * time.Second
	}
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for {
		select {
		case <-t.closed:
			return
		case now := <-ticker.C:
			for _, p := range t.partitions {
				p.expire(now)
			}
		}
	}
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

// PublishToPartition is like Publish but targets an explicit partition.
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
	var onPublished func(*Message)
	if t.currentHook() != nil {
		onPublished = func(m *Message) {
			t.emit(Op{Kind: OpPublish, Topic: t.name, Partition: partition, Offset: m.Offset, Key: key, Value: value})
		}
	}
	if err := t.partitions[partition].publish(ctx, msg, t.closed, onPublished); err != nil {
		return nil, err
	}
	return msg, nil
}

// Subscribe returns a Consumer bound to a single partition of this topic.
// consumerID identifies the consumer for in-flight tracking and logging.
func (t *Topic) Subscribe(partitionID int, consumerID string) (*Consumer, error) {
	if partitionID < 0 || partitionID >= len(t.partitions) {
		return nil, ErrInvalidPartition
	}
	return &Consumer{topic: t, partition: t.partitions[partitionID], consumerID: consumerID}, nil
}

// ack/nack by offset on one partition, emitting replication ops for acks.
func (t *Topic) ack(partition int, offsets []uint64) int {
	if partition < 0 || partition >= len(t.partitions) || len(offsets) == 0 {
		return 0
	}
	n := t.partitions[partition].ack(offsets)
	if n > 0 {
		t.emit(Op{Kind: OpAck, Topic: t.name, Partition: partition, Offsets: offsets})
	}
	return n
}

func (t *Topic) nack(partition int, offsets []uint64) int {
	if partition < 0 || partition >= len(t.partitions) {
		return 0
	}
	return t.partitions[partition].nack(offsets)
}

// releaseConsumer redelivers everything consumer holds in flight, on every
// partition.
func (t *Topic) releaseConsumer(consumer string) int {
	n := 0
	for _, p := range t.partitions {
		n += p.releaseConsumer(consumer)
	}
	return n
}

func (t *Topic) emit(op Op) {
	t.mu.Lock()
	h := t.hook
	t.mu.Unlock()
	if h != nil {
		h(op)
	}
}

func (t *Topic) currentHook() func(Op) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.hook
}

func (t *Topic) setHook(h func(Op)) {
	t.mu.Lock()
	t.hook = h
	t.mu.Unlock()
}

// Stats returns a snapshot of every partition's counters.
func (t *Topic) Stats() []Stats {
	out := make([]Stats, len(t.partitions))
	for i, p := range t.partitions {
		out[i] = p.stats()
	}
	return out
}

// pendingTotal is buffered + in flight across all partitions.
func (t *Topic) pendingTotal() int {
	n := 0
	for _, p := range t.partitions {
		s := p.stats()
		n += s.Buffered + s.InFlight
	}
	return n
}

// close shuts the topic down, unblocking any Publish/Next calls in flight,
// and stops (and joins) the reaper. Safe to call more than once.
func (t *Topic) close() {
	t.mu.Lock()
	select {
	case <-t.closed:
		t.mu.Unlock()
		return
	default:
		close(t.closed)
	}
	t.mu.Unlock()
	t.wg.Wait()
}
