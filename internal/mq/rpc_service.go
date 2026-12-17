package mq

import (
	"context"
	"fmt"
	"time"
)

// DefaultPartitions and DefaultBufferSize are used when a topic is
// auto-created on first use.
const (
	DefaultPartitions = 10
	DefaultBufferSize = 256
)

// MaxBatchMessages caps FetchBatch/PublishBatch sizes the broker will honor
// in one call, bounding the memory a single RPC can pin.
const MaxBatchMessages = 4096

// Gate decides whether this broker may serve client RPCs right now (it is
// the leader) and, after a publish, waits until the publish is safely
// replicated. The zero Gate (nil funcs) serves everything with no
// replication - a standalone broker.
type Gate struct {
	// IsLeader reports whether client RPCs may be served.
	IsLeader func() bool
	// AwaitReplicated blocks until every change made so far is held by the
	// standby (or the standby is declared lagging), returning an error if
	// this broker lost leadership meanwhile.
	AwaitReplicated func(ctx context.Context) error
}

// BrokerService adapts a Broker to the net/rpc calling convention so it can
// be exposed over the network by Server.
type BrokerService struct {
	broker            *Broker
	defaultPartitions int
	defaultBufferSize int
	gate              Gate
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
	return &BrokerService{broker: broker, defaultPartitions: defaultPartitions, defaultBufferSize: defaultBufferSize}
}

func (s *BrokerService) leader() error {
	if s.gate.IsLeader != nil && !s.gate.IsLeader() {
		return ErrNotLeader
	}
	return nil
}

func (s *BrokerService) replicated() error {
	if s.gate.AwaitReplicated == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return s.gate.AwaitReplicated(ctx)
}

func (s *BrokerService) topic(name string) (*Topic, error) {
	return s.broker.EnsureTopic(name, s.defaultPartitions, s.defaultBufferSize)
}

// Publish is the RPC entry point producers call. It replies only after the
// message is replicated to the standby (when one is configured), so an
// acknowledged publish survives a broker failover.
func (s *BrokerService) Publish(args PublishArgs, reply *PublishReply) error {
	if err := s.leader(); err != nil {
		return err
	}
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
	if err := s.replicated(); err != nil {
		return err
	}
	reply.Partition, reply.Offset = msg.Partition, msg.Offset
	return nil
}

// PublishBatch publishes args.Messages in order in one round trip,
// replicating once for the whole batch. It stops at the first failure,
// reporting how many were enqueued before it.
func (s *BrokerService) PublishBatch(args PublishBatchArgs, reply *PublishBatchReply) error {
	if err := s.leader(); err != nil {
		return err
	}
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
	return s.replicated()
}

// Info discovers (or creates) a topic and returns its partition count.
func (s *BrokerService) Info(args InfoArgs, reply *InfoReply) error {
	if err := s.leader(); err != nil {
		return err
	}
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

// fetch is the shared body of Fetch/FetchBatch.
func (s *BrokerService) fetch(topicName string, partition int, consumerID, group string, generation, timeoutMillis int64, max int) (*Topic, []*Message, error) {
	if err := s.leader(); err != nil {
		return nil, nil, err
	}
	if group != "" {
		if err := s.broker.groups.owns(group, consumerID, generation, partition); err != nil {
			return nil, nil, err
		}
	}
	t, err := s.topic(topicName)
	if err != nil {
		return nil, nil, err
	}
	c, err := t.Subscribe(partition, consumerID)
	if err != nil {
		return nil, nil, err
	}
	timeout := time.Duration(timeoutMillis) * time.Millisecond
	if timeout <= 0 {
		timeout = time.Second
	}
	if max <= 0 {
		max = 1
	}
	if max > MaxBatchMessages {
		max = MaxBatchMessages
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	msgs, err := c.NextBatch(ctx, max)
	if err == context.DeadlineExceeded {
		return t, nil, nil
	}
	return t, msgs, err
}

// Fetch long-polls up to TimeoutMillis for one message.
func (s *BrokerService) Fetch(args FetchArgs, reply *FetchReply) error {
	_, msgs, err := s.fetch(args.Topic, args.Partition, args.ConsumerID, args.Group, args.Generation, args.TimeoutMillis, 1)
	if err != nil {
		return err
	}
	if len(msgs) == 0 {
		reply.Empty = true
		return nil
	}
	m := msgs[0]
	reply.Key, reply.Value, reply.Offset, reply.Partition = m.Key, m.Value, m.Offset, m.Partition
	return nil
}

// FetchBatch long-polls for at least one message, then returns up to
// MaxMessages already-ready ones.
func (s *BrokerService) FetchBatch(args FetchBatchArgs, reply *FetchBatchReply) error {
	_, msgs, err := s.fetch(args.Topic, args.Partition, args.ConsumerID, args.Group, args.Generation, args.TimeoutMillis, args.MaxMessages)
	if err != nil {
		return err
	}
	reply.Partition = args.Partition
	reply.Messages = make([]FetchedMessage, len(msgs))
	for i, m := range msgs {
		reply.Messages[i] = FetchedMessage{Key: m.Key, Value: m.Value, Offset: m.Offset}
	}
	return nil
}

func (s *BrokerService) existing(topic string) (*Topic, error) {
	if err := s.leader(); err != nil {
		return nil, err
	}
	return s.broker.Topic(topic)
}

// Ack acknowledges one message.
func (s *BrokerService) Ack(args AckArgs, reply *AckReply) error {
	t, err := s.existing(args.Topic)
	if err != nil {
		return err
	}
	t.ack(args.Partition, []uint64{args.Offset})
	return nil
}

// AckBatch acknowledges messages of one partition by offset.
func (s *BrokerService) AckBatch(args AckBatchArgs, reply *AckReply) error {
	t, err := s.existing(args.Topic)
	if err != nil {
		return err
	}
	t.ack(args.Partition, args.Offsets)
	return nil
}

// Nack returns one in-flight message for immediate redelivery.
func (s *BrokerService) Nack(args NackArgs, reply *NackReply) error {
	t, err := s.existing(args.Topic)
	if err != nil {
		return err
	}
	t.nack(args.Partition, []uint64{args.Offset})
	return nil
}

// NackBatch returns in-flight messages of one partition for redelivery.
func (s *BrokerService) NackBatch(args NackBatchArgs, reply *NackReply) error {
	t, err := s.existing(args.Topic)
	if err != nil {
		return err
	}
	t.nack(args.Partition, args.Offsets)
	return nil
}

// JoinGroup joins (or refreshes membership in) a consumer group.
func (s *BrokerService) JoinGroup(args JoinArgs, reply *GroupReply) error {
	if err := s.leader(); err != nil {
		return err
	}
	if _, err := s.topic(args.Topic); err != nil {
		return err
	}
	gen, parts, err := s.broker.groups.Join(args.Group, args.Topic, args.Member, time.Duration(args.SessionMillis)*time.Millisecond)
	reply.Generation, reply.Partitions = gen, parts
	return err
}

// Heartbeat renews a member's lease and returns its assignment.
func (s *BrokerService) Heartbeat(args HeartbeatArgs, reply *GroupReply) error {
	if err := s.leader(); err != nil {
		return err
	}
	gen, parts, err := s.broker.groups.Heartbeat(args.Group, args.Member)
	reply.Generation, reply.Partitions = gen, parts
	return err
}

// LeaveGroup removes a member; its in-flight messages are redelivered.
func (s *BrokerService) LeaveGroup(args LeaveArgs, reply *AckReply) error {
	if err := s.leader(); err != nil {
		return err
	}
	s.broker.groups.Leave(args.Group, args.Member)
	return nil
}
