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

// FetchArgs requests the next message for a (Topic, Partition), long-polling
// server-side for up to TimeoutMillis before replying with Empty=true.
type FetchArgs struct {
	Topic         string
	Partition     int
	ConsumerID    string
	TimeoutMillis int64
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

// AckArgs/NackArgs identify a previously fetched message by its partition +
// offset so the broker can update the right counters / requeue it.
type AckArgs struct {
	Topic     string
	Partition int
	Offset    uint64
	Key       string
	Value     []byte
}

type AckReply struct{}

type NackArgs struct {
	Topic     string
	Partition int
	Offset    uint64
	Key       string
	Value     []byte
	Reason    string
}

type NackReply struct{}

// InfoArgs/InfoReply let a client discover a topic's partition count instead
// of having it baked into every deployment's config.
type InfoArgs struct {
	Topic            string
	EnsurePartitions int
	EnsureBufferSize int
}

type InfoReply struct {
	NumPartitions int
}

// PublishBatchArgs publishes several keyed messages to Topic in one round
// trip. Each message is routed by its own Key, exactly as Publish would;
// messages that land on the same partition are enqueued in slice order.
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
// (a prefix of Messages: publishing stops at the first failure, whose
// error is the RPC's error).
type PublishBatchReply struct {
	Published int
}

// FetchBatchArgs is FetchArgs plus MaxMessages: the broker long-polls for
// the first message exactly like Fetch, then returns it together with up to
// MaxMessages-1 more that are already buffered, without waiting for more.
type FetchBatchArgs struct {
	Topic         string
	Partition     int
	ConsumerID    string
	TimeoutMillis int64
	MaxMessages   int
}

// FetchedMessage is one message of a FetchBatchReply.
type FetchedMessage struct {
	Key    string
	Value  []byte
	Offset uint64
}

// FetchBatchReply carries up to MaxMessages messages in partition order;
// an empty Messages slice means TimeoutMillis elapsed with nothing to
// deliver.
type FetchBatchReply struct {
	Partition int
	Messages  []FetchedMessage
}

// AckBatchArgs acknowledges Count messages of (Topic, Partition) at once.
type AckBatchArgs struct {
	Topic     string
	Partition int
	Count     int
}

// NackBatchArgs reports several messages of (Topic, Partition) as failed;
// each is best-effort requeued, keeping its original offset.
type NackBatchArgs struct {
	Topic     string
	Partition int
	Messages  []FetchedMessage
	Reason    string
}
