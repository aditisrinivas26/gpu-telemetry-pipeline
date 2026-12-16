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
