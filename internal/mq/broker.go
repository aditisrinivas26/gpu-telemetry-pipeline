package mq

import (
	"sync"
)

// Broker owns a set of named topics. It is the root object of the in-memory
// queue: create one Broker per process that should host the queue (for this
// project that's the collector instance started with --role=broker), create
// topics on it, and either use it directly (same-process producers/
// consumers) or wrap it with ListenAndServe to let producers/consumers in
// other processes reach it over the network.
//
// Broker holds no background goroutines of its own, so Close is immediate
// and there is nothing for it to leak: all the concurrency lives in the
// producer/consumer goroutines supplied by callers, which unblock as soon as
// Close fires the shared "closed" signal.
type Broker struct {
	mu     sync.RWMutex
	topics map[string]*Topic
	closed bool
}

// NewBroker returns an empty, ready-to-use Broker.
func NewBroker() *Broker {
	return &Broker{topics: make(map[string]*Topic)}
}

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
	t := newTopic(name, numPartitions, bufferSize)
	b.topics[name] = t
	return t, nil
}

// Topic returns a previously created topic, creating it on demand with
// defaultPartitions/defaultBufferSize if it does not exist yet. This keeps
// producers and consumers from having to race over who creates the topic
// first.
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
// package defaults rather than panicking inside make().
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
	t := newTopic(name, defaultPartitions, defaultBufferSize)
	b.topics[name] = t
	return t, nil
}

// Topics returns the names of all registered topics.
func (b *Broker) Topics() []string {
	b.mu.RLock()
	defer b.mu.RUnlock()
	names := make([]string, 0, len(b.topics))
	for name := range b.topics {
		names = append(names, name)
	}
	return names
}

// Close shuts down every topic, unblocking any in-flight Publish/Next calls
// with ErrClosed. Safe to call multiple times.
func (b *Broker) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil
	}
	b.closed = true
	for _, t := range b.topics {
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
