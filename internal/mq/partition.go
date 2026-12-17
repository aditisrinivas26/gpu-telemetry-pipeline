package mq

import (
	"context"
	"sync/atomic"
)

// partition is a single ordered, bounded buffer. Publish blocks (subject to
// ctx) when the buffer is full, which is how backpressure is applied to
// producers; there is no unbounded queueing anywhere in the system.
//
// Ordering: a partition is FIFO for first deliveries - messages are handed
// to consumers in exactly the order publish enqueued them, and offsets are
// assigned in that same order (see pubLock). A Nack'd message is requeued
// at the *tail*, behind anything published since, so redeliveries are the
// one exception to FIFO; see docs/DESIGN_ANALYSIS.md "FIFO ordering".
type partition struct {
	id int
	ch chan *Message

	// pubLock is a 1-slot semaphore serializing "assign offset, then
	// enqueue" across concurrent publishers to this partition. Without it,
	// two publishers could take offsets 5 and 6 and then race on the
	// channel send, enqueueing 6 before 5 - offsets would then no longer
	// match delivery order, which breaks the "offset is a per-partition
	// sequence number" contract Message.Offset documents (and anything
	// that dedupes or detects gaps by offset). A channel rather than a
	// sync.Mutex so a publisher waiting for its turn still honors ctx
	// cancellation and broker close. Contention costs little: concurrent
	// sends to one channel already serialize on the channel's own lock.
	pubLock chan struct{}
	offset  uint64 // guarded by pubLock; read atomically by stats()

	delivered int64 // messages handed to a consumer via Next/Fetch
	acked     int64
	nacked    int64
	dropped   int64 // nacked messages that could not be requeued (buffer full)
}

func newPartition(id, bufferSize int) *partition {
	return &partition{id: id, ch: make(chan *Message, bufferSize), pubLock: make(chan struct{}, 1)}
}

// publish enqueues msg, blocking until there is room, ctx is cancelled, or
// closed fires.
func (p *partition) publish(ctx context.Context, msg *Message, closed <-chan struct{}) error {
	// A plain multi-way select would let a send that happens to find room in
	// the buffer race against (and sometimes win over) an already-closed
	// signal, since Go picks pseudo-randomly among ready cases. Checking
	// closed first, non-blockingly, guarantees that once Close() has
	// returned, every subsequent publish deterministically observes it.
	select {
	case <-closed:
		return ErrClosed
	default:
	}

	select {
	case p.pubLock <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	case <-closed:
		return ErrClosed
	}
	defer func() { <-p.pubLock }()

	next := atomic.LoadUint64(&p.offset) + 1
	msg.Offset = next
	select {
	case p.ch <- msg:
		// Only commit the offset once the message is actually enqueued, so
		// a publish abandoned on ctx/close leaves no gap in the sequence.
		atomic.StoreUint64(&p.offset, next)
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-closed:
		return ErrClosed
	}
}

// next dequeues the next message for a consumer, blocking until one is
// available, ctx is cancelled, or closed fires.
func (p *partition) next(ctx context.Context, closed <-chan struct{}) (*Message, error) {
	select {
	case msg := <-p.ch:
		atomic.AddInt64(&p.delivered, 1)
		return msg, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-closed:
		return nil, ErrClosed
	}
}

// nextBatch blocks like next for the first message, then drains up to
// max-1 more that are *already* buffered without waiting for any of them.
// It never holds a batch open waiting for it to fill: latency at low rates
// is exactly that of next, while at high rates one call amortizes the
// per-call cost (an RPC round trip, for a remote consumer) over up to max
// messages. max <= 1 behaves exactly like next.
func (p *partition) nextBatch(ctx context.Context, closed <-chan struct{}, max int) ([]*Message, error) {
	first, err := p.next(ctx, closed)
	if err != nil {
		return nil, err
	}
	if max <= 1 {
		return []*Message{first}, nil
	}
	batch := make([]*Message, 1, min(max, 1+len(p.ch)))
	batch[0] = first
	for len(batch) < max {
		select {
		case msg := <-p.ch:
			batch = append(batch, msg)
		default:
			atomic.AddInt64(&p.delivered, int64(len(batch)-1))
			return batch, nil
		}
	}
	atomic.AddInt64(&p.delivered, int64(len(batch)-1))
	return batch, nil
}

func (p *partition) ack(n int) {
	atomic.AddInt64(&p.acked, int64(n))
}

// nack records a failed delivery and makes a best-effort attempt to requeue
// the message for redelivery. If the buffer is full the message is counted
// as dropped rather than blocking indefinitely (a nack must never be able to
// deadlock the caller). The requeued message keeps its original Offset, so
// a consumer can recognize it as a redelivery.
func (p *partition) nack(msg *Message) {
	atomic.AddInt64(&p.nacked, 1)
	select {
	case p.ch <- msg:
	default:
		atomic.AddInt64(&p.dropped, 1)
	}
}

// Stats is a point-in-time snapshot of a partition's counters, useful for
// observability/debugging - and the queue-depth signal (Buffered) an
// autoscaler would key off (see docs/DESIGN_ANALYSIS.md "Dynamic scaling").
type Stats struct {
	Partition int
	Buffered  int
	Capacity  int
	Published uint64 // highest offset enqueued (offsets are gapless, so = count)
	Delivered int64
	Acked     int64
	Nacked    int64
	Dropped   int64
}

func (p *partition) stats() Stats {
	return Stats{
		Partition: p.id,
		Buffered:  len(p.ch),
		Capacity:  cap(p.ch),
		Published: atomic.LoadUint64(&p.offset),
		Delivered: atomic.LoadInt64(&p.delivered),
		Acked:     atomic.LoadInt64(&p.acked),
		Nacked:    atomic.LoadInt64(&p.nacked),
		Dropped:   atomic.LoadInt64(&p.dropped),
	}
}
