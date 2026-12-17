package mq

import (
	"context"
	"sort"
	"sync"
	"time"
)

// DefaultVisibilityTimeout is how long a delivered message may stay
// unacknowledged before the broker redelivers it (see partition).
const DefaultVisibilityTimeout = 30 * time.Second

// partition is a single ordered, bounded queue with at-least-once delivery.
//
// Every message is in exactly one of two places until it is acknowledged:
//
//   - ready: waiting for delivery, FIFO. Its length is what "buffered" and
//     the capacity bound apply to; Publish blocks while it is full, which is
//     how backpressure reaches producers.
//   - inflight: handed to a consumer, waiting for Ack/Nack. If neither
//     arrives within the visibility timeout - the consumer crashed, hung, or
//     lost its connection - the message moves back to the *front* of ready
//     and is redelivered. Before this existed, a consumer that crashed after
//     fetching a batch lost that batch outright (delivery removed it from the
//     queue for good).
//
// Ordering: first deliveries are strictly FIFO and offsets are assigned in
// delivery order (both under mu). Redeliveries (Nack or timeout) go to the
// front of ready, in offset order, so a retried message is not overtaken by
// newer ones from the same partition - see docs/DESIGN_ANALYSIS.md "FIFO
// ordering". Delivery is at-least-once: a message whose Ack is lost (e.g.
// the consumer acked just after the timeout) is delivered twice, which the
// store's (uuid, metric, timestamp) dedup absorbs.
//
// The queue is a mutex-guarded slice rather than a Go channel because its
// contents must be inspectable without consuming them: replication
// snapshots and failover need the full set of pending (ready + inflight)
// messages.
type partition struct {
	id       int
	capacity int // max ready messages before Publish blocks (>= 1)

	mu       sync.Mutex
	ready    []*Message
	inflight map[uint64]*inflightMsg
	offset   uint64 // last assigned offset
	notEmpty chan struct{}
	notFull  chan struct{}

	delivered, acked, nacked, redelivered int64
}

type inflightMsg struct {
	msg      *Message
	consumer string
	deadline time.Time
}

func newPartition(id, capacity int) *partition {
	if capacity < 1 {
		// A capacity-0 queue would block every publish forever (there is
		// no rendezvous with a waiting consumer as with an unbuffered
		// channel), so the minimum is 1.
		capacity = 1
	}
	return &partition{
		id:       id,
		capacity: capacity,
		inflight: make(map[uint64]*inflightMsg),
		notEmpty: make(chan struct{}),
		notFull:  make(chan struct{}),
	}
}

// signal wakes every waiter on *ch by closing it and installing a fresh one.
// Callers hold p.mu.
func signal(ch *chan struct{}) {
	close(*ch)
	*ch = make(chan struct{})
}

// publish appends msg (assigning its offset), blocking while ready is full,
// until ctx is done or closed fires. onPublished, if non-nil, runs while
// the partition lock is still held: replication relies on this so a
// message's publish op is always sequenced before any ack of it (an ack
// needs a delivery, which needs this lock).
func (p *partition) publish(ctx context.Context, msg *Message, closed <-chan struct{}, onPublished func(*Message)) error {
	p.mu.Lock()
	for {
		select {
		case <-closed:
			p.mu.Unlock()
			return ErrClosed
		default:
		}
		if len(p.ready) < p.capacity {
			p.offset++
			msg.Offset = p.offset
			p.ready = append(p.ready, msg)
			if onPublished != nil {
				onPublished(msg)
			}
			signal(&p.notEmpty)
			p.mu.Unlock()
			return nil
		}
		wait := p.notFull
		p.mu.Unlock()
		select {
		case <-wait:
		case <-ctx.Done():
			return ctx.Err()
		case <-closed:
			return ErrClosed
		}
		p.mu.Lock()
	}
}

// restore inserts already-offset messages (from a replication snapshot or a
// failover promotion) into ready, ignoring capacity, and advances offset.
func (p *partition) restore(msgs []*Message, lastOffset uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	sort.Slice(msgs, func(i, j int) bool { return msgs[i].Offset < msgs[j].Offset })
	p.ready = append(p.ready, msgs...)
	if lastOffset > p.offset {
		p.offset = lastOffset
	}
	if len(msgs) > 0 {
		signal(&p.notEmpty)
	}
}

// nextBatch blocks until at least one message is ready (or ctx/closed), then
// delivers up to max of them - without waiting for more to arrive - and
// records each as in flight to consumer until now+visibility.
func (p *partition) nextBatch(ctx context.Context, closed <-chan struct{}, max int, consumer string, visibility time.Duration) ([]*Message, error) {
	if max < 1 {
		max = 1
	}
	p.mu.Lock()
	for len(p.ready) == 0 {
		wait := p.notEmpty
		p.mu.Unlock()
		select {
		case <-wait:
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-closed:
			return nil, ErrClosed
		}
		p.mu.Lock()
	}
	n := min(max, len(p.ready))
	batch := make([]*Message, n)
	copy(batch, p.ready[:n])
	// Re-slice from a copy so the backing array doesn't pin delivered
	// messages forever.
	p.ready = append([]*Message(nil), p.ready[n:]...)
	deadline := time.Now().Add(visibility)
	for _, m := range batch {
		p.inflight[m.Offset] = &inflightMsg{msg: m, consumer: consumer, deadline: deadline}
	}
	p.delivered += int64(n)
	signal(&p.notFull)
	p.mu.Unlock()
	return batch, nil
}

// ack completes the given in-flight offsets. Offsets that aren't in flight
// (already acked, or redelivered and acked by someone else) are ignored:
// at-least-once delivery means a late ack is normal, not an error. It
// returns how many were actually completed.
func (p *partition) ack(offsets []uint64) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := 0
	for _, o := range offsets {
		if _, ok := p.inflight[o]; ok {
			delete(p.inflight, o)
			n++
		}
	}
	p.acked += int64(n)
	return n
}

// nack returns the given in-flight offsets to the front of ready for
// immediate redelivery. Unknown offsets are ignored.
func (p *partition) nack(offsets []uint64) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	var back []*Message
	for _, o := range offsets {
		if f, ok := p.inflight[o]; ok {
			delete(p.inflight, o)
			back = append(back, f.msg)
		}
	}
	p.nacked += int64(len(back))
	p.requeueFrontLocked(back)
	return len(back)
}

// expire redelivers every in-flight message whose deadline has passed.
func (p *partition) expire(now time.Time) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	var back []*Message
	for o, f := range p.inflight {
		if now.After(f.deadline) {
			delete(p.inflight, o)
			back = append(back, f.msg)
		}
	}
	p.redelivered += int64(len(back))
	p.requeueFrontLocked(back)
	return len(back)
}

// releaseConsumer immediately redelivers everything in flight to consumer -
// used when a consumer-group member leaves or its lease expires, so its
// batch doesn't wait out the full visibility timeout.
func (p *partition) releaseConsumer(consumer string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	var back []*Message
	for o, f := range p.inflight {
		if f.consumer == consumer {
			delete(p.inflight, o)
			back = append(back, f.msg)
		}
	}
	p.redelivered += int64(len(back))
	p.requeueFrontLocked(back)
	return len(back)
}

func (p *partition) requeueFrontLocked(back []*Message) {
	if len(back) == 0 {
		return
	}
	sort.Slice(back, func(i, j int) bool { return back[i].Offset < back[j].Offset })
	p.ready = append(back, p.ready...)
	signal(&p.notEmpty)
}

// pending returns every unacknowledged message (ready + in flight) in offset
// order, plus the last assigned offset: exactly the state a standby needs to
// take over without losing anything.
func (p *partition) pending() ([]*Message, uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]*Message, 0, len(p.ready)+len(p.inflight))
	out = append(out, p.ready...)
	for _, f := range p.inflight {
		out = append(out, f.msg)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Offset < out[j].Offset })
	return out, p.offset
}

// Stats is a point-in-time snapshot of a partition's counters, useful for
// observability - and the queue-depth signal (Buffered) an autoscaler keys
// off (see docs/DESIGN_ANALYSIS.md "Dynamic scaling").
type Stats struct {
	Partition   int
	Buffered    int    // ready, not yet delivered (includes redeliveries)
	InFlight    int    // delivered, awaiting Ack/Nack
	Capacity    int    // max Buffered before publishers block
	Published   uint64 // highest offset assigned (offsets are gapless)
	Delivered   int64  // deliveries, including redeliveries
	Acked       int64
	Nacked      int64
	Redelivered int64 // visibility-timeout or consumer-release redeliveries
	Dropped     int64 // always 0 since in-flight tracking; kept for compatibility
}

func (p *partition) stats() Stats {
	p.mu.Lock()
	defer p.mu.Unlock()
	return Stats{
		Partition:   p.id,
		Buffered:    len(p.ready),
		InFlight:    len(p.inflight),
		Capacity:    p.capacity,
		Published:   p.offset,
		Delivered:   p.delivered,
		Acked:       p.acked,
		Nacked:      p.nacked,
		Redelivered: p.redelivered,
	}
}
