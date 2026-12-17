package mq

// These Args/Reply pairs are the wire contract between Client and
// BrokerService (see client.go / rpc_service.go). They are plain data so
// they round-trip cleanly through net/rpc's gob codec.

// PublishArgs requests that Value be appended to Topic, routed to a
// partition by hashing Key.
type PublishArgs struct {
	Topic string
	Key   string
	Value []byte
}

// PublishReply reports where the message landed.
type PublishReply struct {
	Partition int
	Offset    uint64
}

// PublishBatchArgs publishes several keyed messages to Topic in one round
// trip; each is routed by its own Key, in slice order.
type PublishBatchArgs struct {
	Topic    string
	Messages []KeyValue
}

// KeyValue is one message of a PublishBatchArgs.
type KeyValue struct {
	Key   string
	Value []byte
}

// PublishBatchReply reports how many of the batch's messages were enqueued
// (a prefix: publishing stops at the first failure).
type PublishBatchReply struct {
	Published int
}

// FetchArgs requests the next message for a (Topic, Partition), long-polling
// server-side for up to TimeoutMillis before replying with Empty=true.
// Group/Generation, if Group is set, fence the fetch to the member's current
// consumer-group assignment (ConsumerID is then the member ID).
type FetchArgs struct {
	Topic         string
	Partition     int
	ConsumerID    string
	TimeoutMillis int64
	Group         string
	Generation    int64
}

// FetchReply carries the delivered message, or Empty=true if TimeoutMillis
// elapsed with nothing to deliver.
type FetchReply struct {
	Empty     bool
	Key       string
	Value     []byte
	Offset    uint64
	Partition int
}

// FetchBatchArgs is FetchArgs plus MaxMessages.
type FetchBatchArgs struct {
	Topic         string
	Partition     int
	ConsumerID    string
	TimeoutMillis int64
	MaxMessages   int
	Group         string
	Generation    int64
}

// FetchedMessage is one message of a FetchBatchReply.
type FetchedMessage struct {
	Key    string
	Value  []byte
	Offset uint64
}

// FetchBatchReply carries up to MaxMessages messages in partition order;
// empty Messages means the long poll timed out.
type FetchBatchReply struct {
	Partition int
	Messages  []FetchedMessage
}

// AckArgs acknowledges one message by (Topic, Partition, Offset).
type AckArgs struct {
	Topic     string
	Partition int
	Offset    uint64
}

type AckReply struct{}

// AckBatchArgs acknowledges messages of one partition by offset.
type AckBatchArgs struct {
	Topic     string
	Partition int
	Offsets   []uint64
}

// NackArgs reports one message as failed; it is redelivered first.
type NackArgs struct {
	Topic     string
	Partition int
	Offset    uint64
	Reason    string
}

type NackReply struct{}

// NackBatchArgs reports several messages of one partition as failed.
type NackBatchArgs struct {
	Topic     string
	Partition int
	Offsets   []uint64
	Reason    string
}

// InfoArgs/InfoReply let a client discover a topic's partition count.
type InfoArgs struct {
	Topic            string
	EnsurePartitions int
	EnsureBufferSize int
}

type InfoReply struct {
	NumPartitions int
}

// JoinArgs joins (or rejoins) a consumer group.
type JoinArgs struct {
	Group         string
	Topic         string
	Member        string
	SessionMillis int64
}

// GroupReply carries a member's current assignment.
type GroupReply struct {
	Generation int64
	Partitions []int
}

// HeartbeatArgs renews a member's lease; LeaveArgs leaves the group.
type HeartbeatArgs struct {
	Group  string
	Member string
}

type LeaveArgs struct {
	Group  string
	Member string
}
