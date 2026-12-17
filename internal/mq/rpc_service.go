package mq

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// DefaultPartitions and DefaultBufferSize are used when a topic is
// auto-created on first use (by either a Publish or a Fetch against a topic
// name the broker hasn't seen yet).
const (
	DefaultPartitions = 10
	DefaultBufferSize = 256
)

// BrokerService adapts a Broker to the net/rpc calling convention so it can
// be exposed over the network by Server. Method signatures are dictated by
// net/rpc: func (T) Name(args A, reply *R) error.
type BrokerService struct {
	broker            *Broker
	defaultPartitions int
	defaultBufferSize int

	mu        sync.Mutex
	consumers map[string]*Consumer // keyed by topic|partition|consumerID
}

// NewBrokerService wraps broker for RPC exposure. defaultPartitions/
// defaultBufferSize control auto-created topics; pass 0 to use the package
// defaults.
func NewBrokerService(broker *Broker, defaultPartitions, defaultBufferSize int) *BrokerService {
	if defaultPartitions <= 0 {
		defaultPartitions = DefaultPartitions
	}
	if defaultBufferSize <= 0 {
		defaultBufferSize = DefaultBufferSize
	}
	return &BrokerService{
		broker:            broker,
		defaultPartitions: defaultPartitions,
		defaultBufferSize: defaultBufferSize,
		consumers:         make(map[string]*Consumer),
	}
}

func (s *BrokerService) topic(name string) (*Topic, error) {
	return s.broker.EnsureTopic(name, s.defaultPartitions, s.defaultBufferSize)
}

// MaxBatchMessages caps FetchBatch/PublishBatch sizes the broker will
// honor in one call, bounding the memory a single RPC can pin (gob decodes
// the whole request/reply into memory at once).
const MaxBatchMessages = 4096

// Publish is the RPC entry point producers call.
func (s *BrokerService) Publish(args PublishArgs, reply *PublishReply) error {
	if s.broker.Draining() {
		return ErrDraining
	}
	t, err := s.topic(args.Topic)
	if err != nil {
		return err
	}
	msg, err := t.Publish(context.Background(), args.Key, args.Value)
	if err != nil {
		return err
	}
	reply.Partition = msg.Partition
	reply.Offset = msg.Offset
	return nil
}

// PublishBatch publishes args.Messages in order, each routed by its own
// key, in one round trip - the producer-side half of amortizing per-call
// RPC overhead at high message rates. It stops at the first failure,
// reporting how many were enqueued before it.
func (s *BrokerService) PublishBatch(args PublishBatchArgs, reply *PublishBatchReply) error {
	if s.broker.Draining() {
		return ErrDraining
	}
	if len(args.Messages) > MaxBatchMessages {
		return fmt.Errorf("mq: batch of %d exceeds MaxBatchMessages (%d)", len(args.Messages), MaxBatchMessages)
	}
	t, err := s.topic(args.Topic)
	if err != nil {
		return err
	}
	for _, kv := range args.Messages {
		if _, err := t.Publish(context.Background(), kv.Key, kv.Value); err != nil {
			return err
		}
		reply.Published++
	}
	return nil
}

// Info is the RPC entry point clients use to discover (or create) a topic's
// partition count.
func (s *BrokerService) Info(args InfoArgs, reply *InfoReply) error {
	partitions, bufferSize := s.defaultPartitions, s.defaultBufferSize
	if args.EnsurePartitions > 0 {
		partitions = args.EnsurePartitions
	}
	if args.EnsureBufferSize > 0 {
		bufferSize = args.EnsureBufferSize
	}
	t, err := s.broker.EnsureTopic(args.Topic, partitions, bufferSize)
	if err != nil {
		return err
	}
	reply.NumPartitions = t.NumPartitions()
	return nil
}

func (s *BrokerService) consumerFor(topicName string, partition int, consumerID string) (*Consumer, error) {
	key := fmt.Sprintf("%s|%d|%s", topicName, partition, consumerID)

	s.mu.Lock()
	defer s.mu.Unlock()
	if c, ok := s.consumers[key]; ok {
		return c, nil
	}
	t, err := s.topic(topicName)
	if err != nil {
		return nil, err
	}
	c, err := t.Subscribe(partition, consumerID)
	if err != nil {
		return nil, err
	}
	s.consumers[key] = c
	return c, nil
}

// Fetch is the RPC entry point consumers call; it long-polls up to
// TimeoutMillis for a message before returning FetchReply{Empty: true}.
func (s *BrokerService) Fetch(args FetchArgs, reply *FetchReply) error {
	c, err := s.consumerFor(args.Topic, args.Partition, args.ConsumerID)
	if err != nil {
		return err
	}
	timeout := time.Duration(args.TimeoutMillis) * time.Millisecond
	if timeout <= 0 {
		timeout = time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	msg, err := c.Next(ctx)
	if err != nil {
		if err == context.DeadlineExceeded {
			reply.Empty = true
			return nil
		}
		return err
	}
	reply.Key = msg.Key
	reply.Value = msg.Value
	reply.Offset = msg.Offset
	reply.Partition = msg.Partition
	return nil
}

// FetchBatch is Fetch for up to args.MaxMessages messages at once (see
// FetchBatchArgs). An empty reply.Messages means the long poll timed out.
func (s *BrokerService) FetchBatch(args FetchBatchArgs, reply *FetchBatchReply) error {
	c, err := s.consumerFor(args.Topic, args.Partition, args.ConsumerID)
	if err != nil {
		return err
	}
	timeout := time.Duration(args.TimeoutMillis) * time.Millisecond
	if timeout <= 0 {
		timeout = time.Second
	}
	max := args.MaxMessages
	if max <= 0 {
		max = 1
	}
	if max > MaxBatchMessages {
		max = MaxBatchMessages
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	reply.Partition = args.Partition
	msgs, err := c.NextBatch(ctx, max)
	if err != nil {
		if err == context.DeadlineExceeded {
			return nil
		}
		return err
	}
	reply.Messages = make([]FetchedMessage, len(msgs))
	for i, m := range msgs {
		reply.Messages[i] = FetchedMessage{Key: m.Key, Value: m.Value, Offset: m.Offset}
	}
	return nil
}

// AckBatch acknowledges args.Count messages of one partition at once.
func (s *BrokerService) AckBatch(args AckBatchArgs, reply *AckReply) error {
	c, err := s.consumerFor(args.Topic, args.Partition, "")
	if err != nil {
		return err
	}
	c.AckN(args.Count)
	return nil
}

// NackBatch requeues every message in args.Messages (best effort, see
// Nack), in order.
func (s *BrokerService) NackBatch(args NackBatchArgs, reply *NackReply) error {
	c, err := s.consumerFor(args.Topic, args.Partition, "")
	if err != nil {
		return err
	}
	cause := fmt.Errorf("%s", args.Reason)
	for _, m := range args.Messages {
		c.Nack(&Message{Topic: args.Topic, Partition: args.Partition, Key: m.Key, Value: m.Value, Offset: m.Offset}, cause)
	}
	return nil
}

// Ack is the RPC entry point consumers call after successfully processing a
// fetched message.
func (s *BrokerService) Ack(args AckArgs, reply *AckReply) error {
	c, err := s.consumerFor(args.Topic, args.Partition, "")
	if err != nil {
		return err
	}
	c.Ack(&Message{Topic: args.Topic, Partition: args.Partition, Offset: args.Offset})
	return nil
}

// Nack is the RPC entry point consumers call when processing fails; the
// message is best-effort requeued for redelivery.
func (s *BrokerService) Nack(args NackArgs, reply *NackReply) error {
	c, err := s.consumerFor(args.Topic, args.Partition, "")
	if err != nil {
		return err
	}
	c.Nack(&Message{Topic: args.Topic, Partition: args.Partition, Key: args.Key, Value: args.Value, Offset: args.Offset}, fmt.Errorf("%s", args.Reason))
	return nil
}
