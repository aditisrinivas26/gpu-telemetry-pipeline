package mq

import (
	"context"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// Broker owns a set of named topics. It is the root object of the in-memory
// queue: create one Broker per process that should host the queue (for this
// project that's the collector instance started with --role=broker), create
// topics on it, and either use it directly (same-process producers/
// consumers) or wrap it with Listen to let producers/consumers in other
// processes reach it over the network.
//
// Each topic runs one background goroutine (the visibility-timeout reaper);
// Close stops and joins them all, so a closed Broker leaves nothing behind.
type Broker struct {
	mu         sync.RWMutex
	topics     map[string]*Topic
	closed     bool
	draining   atomic.Bool
	visibility time.Duration
	hook       func(Op)
	groups     *groupCoordinator
}

// BrokerOption configures a Broker.
type BrokerOption func(*Broker)

// WithVisibilityTimeout sets how long a delivered message may stay
// unacknowledged before it is redelivered (default
// DefaultVisibilityTimeout). It must comfortably exceed a consumer's
// worst-case processing time for one batch, or healthy-but-slow consumers
// will see duplicates (harmless for this pipeline - the store dedupes - but
// wasted work).
func WithVisibilityTimeout(d time.Duration) BrokerOption {
	return func(b *Broker) {
		if d > 0 {
			b.visibility = d
		}
	}
}

// NewBroker returns an empty, ready-to-use Broker.
func NewBroker(opts ...BrokerOption) *Broker {
	b := &Broker{topics: make(map[string]*Topic), visibility: DefaultVisibilityTimeout}
	for _, o := range opts {
		o(b)
	}
	b.groups = newGroupCoordinator(b)
	return b
}

// VisibilityTimeout returns the broker's in-flight redelivery timeout.
func (b *Broker) VisibilityTimeout() time.Duration { return b.visibility }

// CreateTopic registers a new topic with the given number of partitions and
// per-partition buffer size (buffer size is what makes the queue "bounded":
// once a partition holds bufferSize undelivered messages, Publish blocks).
func (b *Broker) CreateTopic(name string, numPartitions, bufferSize int) (*Topic, error) {
	if numPartitions <= 0 {
		return nil, ErrNoPartitions
	}
	if bufferSize < 0 {
		return nil, ErrInvalidBufferSize
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, ErrClosed
	}
	if _, ok := b.topics[name]; ok {
		return nil, ErrTopicExists
	}
	return b.addTopicLocked(name, numPartitions, bufferSize), nil
}

func (b *Broker) addTopicLocked(name string, numPartitions, bufferSize int) *Topic {
	t := newTopic(name, numPartitions, bufferSize, b.visibility)
	t.setHook(b.hook)
	b.topics[name] = t
	if b.hook != nil {
		b.hook(Op{Kind: OpCreate, Topic: name, NumPartitions: numPartitions, BufferSize: bufferSize})
	}
	return t
}

// Topic returns a previously created topic, or ErrTopicNotFound.
func (b *Broker) Topic(name string) (*Topic, error) {
	b.mu.RLock()
	t, ok := b.topics[name]
	b.mu.RUnlock()
	if ok {
		return t, nil
	}
	return nil, ErrTopicNotFound
}

// EnsureTopic is like Topic but creates the topic with the given defaults if
// it is missing, atomically with respect to other EnsureTopic/CreateTopic
// callers. An invalid defaultPartitions (<= 0) or defaultBufferSize (< 0) -
// e.g. from a misconfigured collector/streamer flag - falls back to the
// package defaults rather than failing.
func (b *Broker) EnsureTopic(name string, defaultPartitions, defaultBufferSize int) (*Topic, error) {
	if defaultPartitions <= 0 {
		defaultPartitions = DefaultPartitions
	}
	if defaultBufferSize < 0 {
		defaultBufferSize = DefaultBufferSize
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, ErrClosed
	}
	if t, ok := b.topics[name]; ok {
		return t, nil
	}
	return b.addTopicLocked(name, defaultPartitions, defaultBufferSize), nil
}

// Topics returns the names of all registered topics, sorted.
func (b *Broker) Topics() []string {
	b.mu.RLock()
	defer b.mu.RUnlock()
	names := make([]string, 0, len(b.topics))
	for name := range b.topics {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// SetReplicationHook installs h to observe every state change that a
// standby must apply to stay able to take over: topic creation, each
// publish (with its assigned offset) and each ack. h is called
// synchronously after the change, outside partition locks. Deliveries and
// nacks are deliberately not replicated - a standby treats every
// unacknowledged message as ready, which is exactly right after a failover
// (anything that was in flight on the old leader must be redelivered).
func (b *Broker) SetReplicationHook(h func(Op)) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.hook = h
	for _, t := range b.topics {
		t.setHook(h)
	}
}

// Snapshot returns the broker's complete replicable state: every topic and
// every unacknowledged message with its offset.
func (b *Broker) Snapshot() Snapshot {
	b.mu.RLock()
	defer b.mu.RUnlock()
	var snap Snapshot
	for _, name := range sortedKeys(b.topics) {
		t := b.topics[name]
		ts := TopicSnapshot{Name: name, BufferSize: t.bufferSize}
		for _, p := range t.partitions {
			msgs, last := p.pending()
			ps := PartitionSnapshot{LastOffset: last}
			for _, m := range msgs {
				ps.Messages = append(ps.Messages, StoredMessage{Offset: m.Offset, Key: m.Key, Value: m.Value})
			}
			ts.Partitions = append(ts.Partitions, ps)
		}
		snap.Topics = append(snap.Topics, ts)
	}
	return snap
}

// Restore loads snap into an empty broker: what a standby does when it is
// promoted to leader. Every restored message becomes ready for (re)delivery.
func (b *Broker) Restore(snap Snapshot) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return ErrClosed
	}
	for _, ts := range snap.Topics {
		t, ok := b.topics[ts.Name]
		if !ok {
			t = b.addTopicLocked(ts.Name, len(ts.Partitions), ts.BufferSize)
		}
		for i, ps := range ts.Partitions {
			if i >= len(t.partitions) {
				break
			}
			msgs := make([]*Message, len(ps.Messages))
			for j, m := range ps.Messages {
				msgs[j] = &Message{Topic: ts.Name, Partition: i, Key: m.Key, Value: m.Value, Offset: m.Offset, Timestamp: time.Now().UTC()}
			}
			t.partitions[i].restore(msgs, ps.LastOffset)
		}
	}
	return nil
}

func sortedKeys(m map[string]*Topic) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// StartDraining puts the broker into drain mode, the first half of a
// graceful shutdown: BrokerService's Publish/PublishBatch reject new
// messages with ErrDraining from now on, while Fetch/Ack/Nack keep working
// so collectors can empty what is already buffered. Idempotent.
func (b *Broker) StartDraining() { b.draining.Store(true) }

// Draining reports whether StartDraining has been called.
func (b *Broker) Draining() bool { return b.draining.Load() }

// Buffered returns the total number of ready (undelivered) messages across
// every partition of every topic - the broker-wide queue depth.
func (b *Broker) Buffered() int {
	b.mu.RLock()
	defer b.mu.RUnlock()
	n := 0
	for _, t := range b.topics {
		for _, s := range t.Stats() {
			n += s.Buffered
		}
	}
	return n
}

// Pending returns buffered + in-flight messages across the broker: what
// would be lost if this process disappeared without a standby.
func (b *Broker) Pending() int {
	b.mu.RLock()
	defer b.mu.RUnlock()
	n := 0
	for _, t := range b.topics {
		n += t.pendingTotal()
	}
	return n
}

// WaitDrained polls until no message is buffered *or in flight* - i.e. every
// message has been delivered and acknowledged - returning nil, or until ctx
// is done, returning ctx.Err() (the caller then closes anyway: a drain
// timeout bounds shutdown time). Call StartDraining first, or producers can
// keep the queue from ever emptying.
func (b *Broker) WaitDrained(ctx context.Context, poll time.Duration) error {
	if poll <= 0 {
		poll = 50 * time.Millisecond
	}
	ticker := time.NewTicker(poll)
	defer ticker.Stop()
	for {
		if b.Pending() == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// Close shuts down every topic (unblocking in-flight Publish/Next calls with
// ErrClosed and joining their reapers) and the group coordinator. Safe to
// call multiple times.
func (b *Broker) Close() error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true
	topics := make([]*Topic, 0, len(b.topics))
	for _, t := range b.topics {
		topics = append(topics, t)
	}
	b.mu.Unlock()
	b.groups.close()
	for _, t := range topics {
		t.close()
	}
	return nil
}

// AssignPartitions statically distributes numPartitions partitions among
// totalInstances consumer instances as evenly as possible and returns the
// partitions owned by instanceIndex (0-based). It is used by the collector
// to decide, given its shard index and the total collector count (both
// supplied via config, up to 10), which partitions of the telemetry topic it
// should subscribe to.
func AssignPartitions(numPartitions, instanceIndex, totalInstances int) []int {
	if totalInstances <= 0 {
		totalInstances = 1
	}
	if instanceIndex < 0 || instanceIndex >= totalInstances {
		return nil
	}
	var assigned []int
	for p := 0; p < numPartitions; p++ {
		if p%totalInstances == instanceIndex {
			assigned = append(assigned, p)
		}
	}
	return assigned
}
