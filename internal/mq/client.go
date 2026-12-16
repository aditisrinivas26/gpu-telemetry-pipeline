package mq

import (
	"context"
	"net/rpc"
	"time"
)

// Client is the producer/consumer-side handle to a remote Broker exposed by
// Server. One Client can be shared by multiple goroutines (net/rpc
// multiplexes calls over the connection), but RemoteConsumers created from
// it follow the same single-reader convention as the in-process Consumer.
type Client struct {
	rpc *rpc.Client
}

// Dial connects to a Server listening at addr.
func Dial(addr string) (*Client, error) {
	c, err := rpc.Dial("tcp", addr)
	if err != nil {
		return nil, err
	}
	return &Client{rpc: c}, nil
}

// Close closes the underlying connection. Any blocked Fetch/Publish calls
// unblock with an error once this returns.
func (c *Client) Close() error { return c.rpc.Close() }

// call bridges net/rpc's Go()/Call-channel API to context cancellation: if
// ctx is done before the server replies, call returns ctx.Err() immediately
// without blocking further (the in-flight RPC is abandoned, not leaked -
// net/rpc's own client dispatcher goroutine, which Client.Close ultimately
// stops, reaps the reply).
func (c *Client) call(ctx context.Context, method string, args, reply any) error {
	done := make(chan *rpc.Call, 1)
	call := c.rpc.Go(method, args, reply, done)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case res := <-done:
		return res.Error
	case <-call.Done:
		return call.Error
	}
}

// Publish sends value under key to topic on the remote broker.
func (c *Client) Publish(ctx context.Context, topic, key string, value []byte) (partition int, offset uint64, err error) {
	var reply PublishReply
	if err = c.call(ctx, "Broker.Publish", PublishArgs{Topic: topic, Key: key, Value: value}, &reply); err != nil {
		return 0, 0, err
	}
	return reply.Partition, reply.Offset, nil
}

// EnsureTopic discovers (creating if necessary) a topic's partition count.
func (c *Client) EnsureTopic(ctx context.Context, topic string, partitions, bufferSize int) (int, error) {
	var reply InfoReply
	args := InfoArgs{Topic: topic, EnsurePartitions: partitions, EnsureBufferSize: bufferSize}
	if err := c.call(ctx, "Broker.Info", args, &reply); err != nil {
		return 0, err
	}
	return reply.NumPartitions, nil
}

// NewConsumer returns a handle for consuming a single partition of topic
// from the remote broker.
func (c *Client) NewConsumer(topic string, partition int, consumerID string) *RemoteConsumer {
	return &RemoteConsumer{
		client:     c,
		topic:      topic,
		partition:  partition,
		consumerID: consumerID,
	}
}

// RemoteConsumer is the network-backed counterpart to Consumer.
type RemoteConsumer struct {
	client     *Client
	topic      string
	partition  int
	consumerID string
}

// Partition returns the partition index this consumer is bound to.
func (rc *RemoteConsumer) Partition() int { return rc.partition }

// ConsumerID returns the identifier the consumer was created with.
func (rc *RemoteConsumer) ConsumerID() string { return rc.consumerID }

// Next long-polls the broker for the next message on this partition,
// honoring ctx's deadline/cancellation in addition to the server-side poll
// timeout.
func (rc *RemoteConsumer) Next(ctx context.Context) (*Message, error) {
	timeoutMillis := int64(5000)
	if dl, ok := ctx.Deadline(); ok {
		if ms := time.Until(dl).Milliseconds(); ms > 0 && ms < timeoutMillis {
			timeoutMillis = ms
		}
	}
	for {
		var reply FetchReply
		args := FetchArgs{Topic: rc.topic, Partition: rc.partition, ConsumerID: rc.consumerID, TimeoutMillis: timeoutMillis}
		if err := rc.client.call(ctx, "Broker.Fetch", args, &reply); err != nil {
			return nil, err
		}
		if reply.Empty {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			default:
				continue
			}
		}
		return &Message{
			Topic:     rc.topic,
			Partition: reply.Partition,
			Key:       reply.Key,
			Value:     reply.Value,
			Offset:    reply.Offset,
		}, nil
	}
}

// Ack confirms successful processing of msg.
func (rc *RemoteConsumer) Ack(ctx context.Context, msg *Message) error {
	var reply AckReply
	args := AckArgs{Topic: rc.topic, Partition: msg.Partition, Offset: msg.Offset}
	return rc.client.call(ctx, "Broker.Ack", args, &reply)
}

// Nack reports that msg failed processing; the broker makes a best-effort
// attempt to requeue it.
func (rc *RemoteConsumer) Nack(ctx context.Context, msg *Message, cause error) error {
	reason := ""
	if cause != nil {
		reason = cause.Error()
	}
	var reply NackReply
	args := NackArgs{Topic: rc.topic, Partition: msg.Partition, Offset: msg.Offset, Key: msg.Key, Value: msg.Value, Reason: reason}
	return rc.client.call(ctx, "Broker.Nack", args, &reply)
}
