package mq

import (
	"context"
	"sync/atomic"
)

// partition is a single ordered, bounded buffer. Publish blocks (subject to
// ctx) when the buffer is full, which is how backpressure is applied to
// producers; there is no unbounded queueing anywhere in the system.
type partition struct {
	id     int
	ch     chan *Message
	offset uint64 // atomically incremented per published message

	delivered int64 // messages handed to a consumer via Next/Fetch
	acked     int64
	nacked    int64
	dropped   int64 // nacked messages that could not be requeued (buffer full)
}

func newPartition(id, bufferSize int) *partition {
	return &partition{id: id, ch: make(chan *Message, bufferSize)}
}

// publish enqueues msg, blocking until there is room, ctx is cancelled, or
// closed fires.
func (p *partition) publish(ctx context.Context, msg *Message, closed <-chan struct{}) error {
	// A plain 3-way select would let a send that happens to find room in
	// the buffer race against (and sometimes win over) an already-closed
	// signal, since Go picks pseudo-randomly among ready cases. Checking
	// closed first, non-blockingly, guarantees that once Close() has
	// returned, every subsequent publish deterministically observes it.
	select {
	case <-closed:
		return ErrClosed
	default:
	}

	msg.Offset = atomic.AddUint64(&p.offset, 1)
	select {
	case p.ch <- msg:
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

func (p *partition) ack() {
	atomic.AddInt64(&p.acked, 1)
}

// nack records a failed delivery and makes a best-effort attempt to requeue
// the message for redelivery. If the buffer is full the message is counted
// as dropped rather than blocking indefinitely (a nack must never be able to
// deadlock the caller).
func (p *partition) nack(msg *Message) {
	atomic.AddInt64(&p.nacked, 1)
	select {
	case p.ch <- msg:
	default:
		atomic.AddInt64(&p.dropped, 1)
	}
}

// Stats is a point-in-time snapshot of a partition's counters, useful for
// observability/debugging.
type Stats struct {
	Partition int
	Buffered  int
	Capacity  int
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
		Delivered: atomic.LoadInt64(&p.delivered),
		Acked:     atomic.LoadInt64(&p.acked),
		Nacked:    atomic.LoadInt64(&p.nacked),
		Dropped:   atomic.LoadInt64(&p.dropped),
	}
}
