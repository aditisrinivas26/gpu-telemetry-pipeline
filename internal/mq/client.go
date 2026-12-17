package mq

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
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
	return DialTLS(addr, nil)
}

// DialTLS connects over TLS when cfg is non-nil (plain TCP otherwise), with
// a 5s connect timeout.
func DialTLS(addr string, cfg *tls.Config) (*Client, error) {
	d := &net.Dialer{Timeout: 5 * time.Second}
	var conn net.Conn
	var err error
	if cfg != nil {
		conn, err = tls.DialWithDialer(d, "tcp", addr, cfg)
	} else {
		conn, err = d.Dial("tcp", addr)
	}
	if err != nil {
		return nil, err
	}
	return &Client{rpc: rpc.NewClient(conn)}, nil
}

// CallRaw invokes an arbitrary RPC method on the server (used by the
// replication follower for the "Replication.*" service).
func (c *Client) CallRaw(ctx context.Context, method string, args, reply any) error {
	return c.call(ctx, method, args, reply)
}

// Close closes the underlying connection. Any blocked Fetch/Publish calls
// unblock with an error once this returns.
func (c *Client) Close() error { return c.rpc.Close() }

// IsConnectionLost reports whether err means this Client's underlying
// connection has died (e.g. the broker process was restarted) rather than
// an ordinary per-call failure (a bad request, a timeout, a cancelled
// ctx), so a caller knows to Close this Client and dial a new one (see
// cmd/streamer's and cmd/collector's dialBrokerWithRetry) instead of
// retrying calls on it, which would otherwise fail identically forever.
//
// Several distinct errors can surface depending on which side of the
// connection notices first and exactly when, and all must be checked:
// net/rpc permanently marks a Client as shut down the moment its read
// loop notices the connection failed, and every call made afterward -
// pending or new - fails with rpc.ErrShutdown; but the call made right as
// the connection breaks can instead fail synchronously with a raw
// *net.OpError from the write itself (e.g. "broken pipe") on the
// producer side, or with io.EOF/io.ErrUnexpectedEOF from gob decoding a
// response that the connection closed mid-read on the consumer side -
// both observed live from the two sides of this exact race (see
// docs/K8S_E2E_REPORT_2.md). Treating only rpc.ErrShutdown as the signal -
// which net/rpc's own naming suggests, and which is what this function
// originally did - misses all of those first-failure cases.
func IsConnectionLost(err error) bool {
	if errors.Is(err, rpc.ErrShutdown) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	// A standby (or a leader that just lost its lease) answers every client
	// call with ErrNotLeader: the connection is alive but pointless, and
	// the only fix is the same as for a dead one - redial through the
	// Service, which routes to the current leader.
	if isServerErr(err, ErrNotLeader) {
		return true
	}
	var opErr *net.OpError
	return errors.As(err, &opErr)
}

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

// PublishBatch sends msgs to topic in one round trip, each routed by its
// own key. It returns how many were enqueued (a prefix of msgs) and the
// error that stopped it, if any.
func (c *Client) PublishBatch(ctx context.Context, topic string, msgs []KeyValue) (int, error) {
	var reply PublishBatchReply
	err := c.call(ctx, "Broker.PublishBatch", PublishBatchArgs{Topic: topic, Messages: msgs}, &reply)
	return reply.Published, err
}

// IsDraining reports whether err is the broker refusing a publish because
// it is shutting down (ErrDraining).
func IsDraining(err error) bool { return isServerErr(err, ErrDraining) }

// IsNotAssigned reports a group fetch for a partition the member no longer
// owns (refresh the assignment via Heartbeat).
func IsNotAssigned(err error) bool { return isServerErr(err, ErrNotAssigned) }

// IsUnknownMember reports that the member must rejoin its group.
func IsUnknownMember(err error) bool { return isServerErr(err, ErrUnknownMember) }

// isServerErr matches target either directly or as the rpc.ServerError
// string net/rpc flattens server-side errors into.
func isServerErr(err, target error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, target) {
		return true
	}
	var se rpc.ServerError
	return errors.As(err, &se) && string(se) == target.Error()
}

// JoinGroup joins (or rejoins) a consumer group for topic and returns the
// member's assignment. session is how long the member may go without a
// Heartbeat before the broker reassigns its partitions.
func (c *Client) JoinGroup(ctx context.Context, group, topic, member string, session time.Duration) (int64, []int, error) {
	var reply GroupReply
	err := c.call(ctx, "Broker.JoinGroup", JoinArgs{Group: group, Topic: topic, Member: member, SessionMillis: session.Milliseconds()}, &reply)
	return reply.Generation, reply.Partitions, err
}

// Heartbeat renews the member's lease and returns its current assignment.
func (c *Client) Heartbeat(ctx context.Context, group, member string) (int64, []int, error) {
	var reply GroupReply
	err := c.call(ctx, "Broker.Heartbeat", HeartbeatArgs{Group: group, Member: member}, &reply)
	return reply.Generation, reply.Partitions, err
}

// LeaveGroup leaves the group; the broker redelivers anything the member
// still had in flight.
func (c *Client) LeaveGroup(ctx context.Context, group, member string) error {
	var reply AckReply
	return c.call(ctx, "Broker.LeaveGroup", LeaveArgs{Group: group, Member: member}, &reply)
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
	group      string
	generation int64
}

// NewGroupConsumer returns a consumer for one partition of topic on behalf
// of group member (as assigned in generation); its fetches are fenced to
// that assignment.
func (c *Client) NewGroupConsumer(topic string, partition int, group, member string, generation int64) *RemoteConsumer {
	return &RemoteConsumer{client: c, topic: topic, partition: partition, consumerID: member, group: group, generation: generation}
}

// Partition returns the partition index this consumer is bound to.
func (rc *RemoteConsumer) Partition() int { return rc.partition }

// ConsumerID returns the identifier the consumer was created with.
func (rc *RemoteConsumer) ConsumerID() string { return rc.consumerID }

// defaultPollTimeout is how long one Fetch long-poll waits server-side when
// the caller's ctx has no (nearer) deadline.
const defaultPollTimeout = 5 * time.Second

// fetchReplyGrace is how much earlier than the caller's ctx deadline the
// broker is told to give up a long poll. Without it, the server-side poll
// and the client-side deadline expire at the same instant, and a message
// the broker dequeues in the last moment is sent in a reply nobody is
// waiting for any more - dequeued (counted as delivered), never processed,
// never redelivered: silently lost. With it, the broker always answers
// (with a message or Empty) while the client is still listening.
const fetchReplyGrace = 250 * time.Millisecond

// pollTimeout returns the server-side long-poll timeout to request for a
// call made under ctx, and false if ctx's deadline is too close to safely
// issue a fetch at all (the caller should then just report
// context.DeadlineExceeded without dequeuing anything).
func pollTimeout(ctx context.Context) (time.Duration, bool) {
	dl, ok := ctx.Deadline()
	if !ok {
		return defaultPollTimeout, true
	}
	remaining := time.Until(dl) - fetchReplyGrace
	if remaining < time.Millisecond {
		return 0, false
	}
	if remaining > defaultPollTimeout {
		remaining = defaultPollTimeout
	}
	return remaining, true
}

// Next long-polls the broker for the next message on this partition,
// honoring ctx's deadline/cancellation in addition to the server-side poll
// timeout.
//
// Cancelling ctx (as opposed to letting a deadline expire) abandons any
// in-flight fetch immediately, and the broker may already have dequeued a
// message for it, which is then lost. A consumer that must not lose
// messages on shutdown should fetch under a ctx that is never cancelled,
// only given a deadline, and check its own stop signal between fetches -
// which is what cmd/collector does (see fetchCtx there).
func (rc *RemoteConsumer) Next(ctx context.Context) (*Message, error) {
	for {
		timeout, ok := pollTimeout(ctx)
		if !ok {
			return nil, context.DeadlineExceeded
		}
		var reply FetchReply
		args := FetchArgs{Topic: rc.topic, Partition: rc.partition, ConsumerID: rc.consumerID, TimeoutMillis: timeout.Milliseconds(), Group: rc.group, Generation: rc.generation}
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

// NextBatch long-polls for at least one message, returning it with up to
// max-1 more already-buffered ones in partition order (see
// BrokerService.FetchBatch). Same ctx semantics as Next.
func (rc *RemoteConsumer) NextBatch(ctx context.Context, max int) ([]*Message, error) {
	for {
		timeout, ok := pollTimeout(ctx)
		if !ok {
			return nil, context.DeadlineExceeded
		}
		var reply FetchBatchReply
		args := FetchBatchArgs{Topic: rc.topic, Partition: rc.partition, ConsumerID: rc.consumerID, TimeoutMillis: timeout.Milliseconds(), MaxMessages: max, Group: rc.group, Generation: rc.generation}
		if err := rc.client.call(ctx, "Broker.FetchBatch", args, &reply); err != nil {
			return nil, err
		}
		if len(reply.Messages) == 0 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			default:
				continue
			}
		}
		out := make([]*Message, len(reply.Messages))
		for i, m := range reply.Messages {
			out[i] = &Message{Topic: rc.topic, Partition: reply.Partition, Key: m.Key, Value: m.Value, Offset: m.Offset}
		}
		return out, nil
	}
}

// AckBatch confirms successful processing of every message in msgs (all of
// which must come from this consumer's partition) in one round trip.
func (rc *RemoteConsumer) AckBatch(ctx context.Context, msgs []*Message) error {
	if len(msgs) == 0 {
		return nil
	}
	var reply AckReply
	return rc.client.call(ctx, "Broker.AckBatch", AckBatchArgs{Topic: rc.topic, Partition: rc.partition, Offsets: offsetsOf(msgs)}, &reply)
}

// NackBatch reports every message in msgs as failed in one round trip; the
// broker best-effort requeues each, keeping its offset.
func (rc *RemoteConsumer) NackBatch(ctx context.Context, msgs []*Message, cause error) error {
	if len(msgs) == 0 {
		return nil
	}
	reason := ""
	if cause != nil {
		reason = cause.Error()
	}
	var reply NackReply
	return rc.client.call(ctx, "Broker.NackBatch", NackBatchArgs{Topic: rc.topic, Partition: rc.partition, Offsets: offsetsOf(msgs), Reason: reason}, &reply)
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
	args := NackArgs{Topic: rc.topic, Partition: msg.Partition, Offset: msg.Offset, Reason: reason}
	return rc.client.call(ctx, "Broker.Nack", args, &reply)
}
