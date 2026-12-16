package mq

import (
	"hash/fnv"
	"time"
)

// Message is the unit of data exchanged over the queue. Value carries the
// caller-supplied payload (the streamer encodes a telemetry row into it);
// the mq package itself never inspects Value's contents.
type Message struct {
	Topic     string
	Partition int
	Key       string
	Value     []byte
	Timestamp time.Time

	// Offset is a monotonically increasing, per-partition sequence number
	// assigned by the broker at publish time. It is useful for logging and
	// for deduplicating redeliveries.
	Offset uint64
}

// partitionFor deterministically maps a key to one of n partitions. Empty
// keys are not hashed (caller should round-robin in that case) since a
// constant key would pin every unkeyed message to partition 0.
func partitionFor(key string, n int) int {
	if n <= 1 {
		return 0
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return int(h.Sum32() % uint32(n))
}
