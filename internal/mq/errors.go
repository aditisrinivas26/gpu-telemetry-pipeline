// Package mq implements a small, dependency-free message queue used to
// connect telemetry Streamers (producers) with Collectors (consumers).
//
// Core concepts mirror well known log-based queues (topics split into
// partitions, each partition an ordered, bounded buffer) but the
// implementation is intentionally minimal: everything lives in memory,
// partition assignment is static, and delivery is at-least-once via an
// explicit Ack/Nack protocol.
package mq

import "errors"

var (
	// ErrClosed is returned by Publish/Next/Fetch once the broker, topic
	// or consumer they were called on has been closed.
	ErrClosed = errors.New("mq: closed")
	// ErrTopicNotFound is returned when referencing a topic that was
	// never created on the broker.
	ErrTopicNotFound = errors.New("mq: topic not found")
	// ErrTopicExists is returned by CreateTopic when the topic already exists.
	ErrTopicExists = errors.New("mq: topic already exists")
	// ErrInvalidPartition is returned when a partition index is out of range.
	ErrInvalidPartition = errors.New("mq: invalid partition")
	// ErrNoPartitions is returned by CreateTopic when asked for zero or
	// fewer partitions.
	ErrNoPartitions = errors.New("mq: topic must have at least one partition")
	// ErrInvalidBufferSize is returned by CreateTopic when asked for a
	// negative per-partition buffer size (make(chan, n) panics on n < 0,
	// so this is rejected explicitly instead of crashing the broker).
	ErrInvalidBufferSize = errors.New("mq: buffer size must not be negative")
	// ErrDraining is returned to producers by the broker's RPC Publish/
	// PublishBatch once a graceful shutdown has begun (Broker.StartDraining):
	// the broker stops accepting new messages so collectors can empty the
	// buffers before the process exits. Over net/rpc it arrives as an
	// rpc.ServerError carrying this text; use IsDraining to detect it.
	ErrDraining = errors.New("mq: broker is draining for shutdown")
	// ErrNotLeader is returned by a broker that is a standby (or has just
	// lost its leader lease) for every client RPC. Clients treat it like a
	// lost connection - close and redial - which, through the broker
	// Service (whose readiness only the leader passes), reaches the leader.
	ErrNotLeader = errors.New("mq: broker is not the leader")
)
