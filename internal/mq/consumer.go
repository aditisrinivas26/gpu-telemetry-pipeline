package mq

import (
	"context"
	"time"
)

// Consumer reads messages from a single topic partition in-process and
// reports back via Ack/Nack. A message that is neither acked nor nacked
// within the broker's visibility timeout is redelivered.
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
	b, err := c.NextBatch(ctx, 1)
	if err != nil {
		return nil, err
	}
	return b[0], nil
}

// NextBatch blocks until at least one message is ready, then returns up to
// max already-ready messages in partition order. It never waits for a batch
// to fill.
func (c *Consumer) NextBatch(ctx context.Context, max int) ([]*Message, error) {
	return c.partition.nextBatch(ctx, c.topic.closed, max, c.consumerID, c.visibility())
}

func (c *Consumer) visibility() time.Duration { return c.topic.visibility }

// Ack confirms successful processing of msg.
func (c *Consumer) Ack(msg *Message) { c.topic.ack(c.partition.id, []uint64{msg.Offset}) }

// AckBatch confirms successful processing of msgs.
func (c *Consumer) AckBatch(msgs []*Message) {
	c.topic.ack(c.partition.id, offsetsOf(msgs))
}

// Nack reports that msg failed processing; it is redelivered first.
func (c *Consumer) Nack(msg *Message, cause error) {
	c.topic.nack(c.partition.id, []uint64{msg.Offset})
}

// Close releases the consumer. It does not close the underlying topic.
func (c *Consumer) Close() error { return nil }

func offsetsOf(msgs []*Message) []uint64 {
	out := make([]uint64, len(msgs))
	for i, m := range msgs {
		out[i] = m.Offset
	}
	return out
}
