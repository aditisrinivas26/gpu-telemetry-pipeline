package mq

import "context"

// Consumer reads messages from a single topic partition and reports back
// success/failure via Ack/Nack. A Consumer is not safe for concurrent use by
// multiple goroutines (mirroring typical consumer-group semantics: one
// reader per partition at a time).
type Consumer struct {
	topic      *Topic
	partition  *partition
	consumerID string
}

// ConsumerID returns the identifier the consumer was created with.
func (c *Consumer) ConsumerID() string { return c.consumerID }

// Partition returns the partition index this consumer is bound to.
func (c *Consumer) Partition() int { return c.partition.id }

// Next blocks until a message is available, ctx is cancelled, or the topic
// is closed.
func (c *Consumer) Next(ctx context.Context) (*Message, error) {
	return c.partition.next(ctx, c.topic.closed)
}

// NextBatch blocks until at least one message is available (or ctx/close),
// then returns it together with up to max-1 more already-buffered messages,
// in partition order. It never waits for a batch to fill.
func (c *Consumer) NextBatch(ctx context.Context, max int) ([]*Message, error) {
	return c.partition.nextBatch(ctx, c.topic.closed, max)
}

// Ack confirms successful processing of msg.
func (c *Consumer) Ack(msg *Message) {
	c.partition.ack(1)
}

// AckN confirms successful processing of n messages at once.
func (c *Consumer) AckN(n int) {
	if n > 0 {
		c.partition.ack(n)
	}
}

// Nack reports that msg failed processing. The message is requeued on a
// best-effort basis; cause is accepted for logging/observability callers.
func (c *Consumer) Nack(msg *Message, cause error) {
	c.partition.nack(msg)
}

// Close releases the consumer. It does not close the underlying topic -
// other consumers/producers may still be using it.
func (c *Consumer) Close() error { return nil }
