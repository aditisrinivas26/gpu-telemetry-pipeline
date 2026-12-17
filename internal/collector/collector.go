// Package collector holds the collector's per-partition consume loop:
// fetch a batch from the broker, decode and validate it, write it to the
// API store, and Ack/Nack it. It lives outside cmd/collector so that
// cmd/loadgen's self-contained pipeline benchmark drives exactly the same
// code path production does, rather than a copy of it.
package collector

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	"gputelemetry/internal/healthz"
	"gputelemetry/internal/mq"
	"gputelemetry/internal/store"
	"gputelemetry/internal/telemetry"
)

// Counters are a collector's lifetime totals, shared by its partition
// goroutines and read by the progress logger.
type Counters struct {
	Processed, Malformed, WriteErrors, Batches atomic.Int64
}

// ClampBatchSize bounds --batch-size to [1, store.MaxIngestBatch]: the API
// rejects larger ingest arrays, and a batch below 1 is meaningless.
func ClampBatchSize(n int) int {
	if n < 1 {
		return 1
	}
	if n > store.MaxIngestBatch {
		return store.MaxIngestBatch
	}
	return n
}

// Tunables for PartitionConsumer, overridable in tests.
var (
	// FetchWindow bounds one fetch call. It is also the worst-case delay
	// between SIGTERM and a partition goroutine noticing it (fetches are
	// never cancelled mid-flight - see run's doc comment).
	FetchWindow = time.Second
	// WriteBackoffMin/Max bound the pause after a failed store write before
	// fetching again, so a down API isn't hammered with immediate
	// redeliveries (previously observed at ~57k retries in 10s).
	WriteBackoffMin = 100 * time.Millisecond
	WriteBackoffMax = 5 * time.Second
)

// PartitionConsumer drains one partition in batches and forwards them to
// the API store.
type PartitionConsumer struct {
	Consumer  *mq.RemoteConsumer
	Writer    store.Writer
	Log       *slog.Logger    // should already carry partition/collector fields
	Health    *healthz.Server // may be nil
	Stats     *Counters
	BatchSize int // see ClampBatchSize

	backoff time.Duration // current write-failure backoff, 0 after a success
}

// Run consumes until ctx is cancelled (returns nil) or the broker
// connection dies (returns the error, so the caller (cmd/collector's runCollector) reconnects rather
// than letting every partition goroutine spin on a dead connection).
//
// Shutdown is graceful by construction: fetches run under a ctx that has a
// deadline (FetchWindow) but is never cancelled, so SIGTERM never abandons
// a fetch whose message the broker has already dequeued (see
// mq.RemoteConsumer.Next and TestCancelledFetchLosesMessageButDeadlineFetchDoesNot),
// and a batch already fetched is always written and Acked/Nacked to
// completion before run returns. ctx is checked only between batches.
func (pc *PartitionConsumer) Run(ctx context.Context) error {
	fetchBase := context.WithoutCancel(ctx)
	for {
		if ctx.Err() != nil {
			return nil
		}
		pc.Health.Beat() // every fetch attempt, success or not, is forward progress

		fetchCtx, cancel := context.WithTimeout(fetchBase, FetchWindow)
		msgs, err := pc.Consumer.NextBatch(fetchCtx, pc.BatchSize)
		cancel()
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				continue // idle partition; loop re-checks ctx
			}
			if mq.IsConnectionLost(err) {
				return err
			}
			pc.Log.Warn("fetch failed", "err", err)
			if !sleepCtx(ctx, WriteBackoffMin) {
				return nil
			}
			continue
		}

		if ok := pc.process(msgs); !ok {
			if !sleepCtx(ctx, pc.nextBackoff()) {
				return nil
			}
		} else {
			pc.backoff = 0
		}
	}
}

// process decodes, validates, writes and acks one fetched batch, returning
// false if the store write failed (the valid part of the batch was Nacked
// for redelivery).
//
// Malformed rows are logged and Acked - deliberately NOT Nacked: a row that
// fails to decode or validate will fail the exact same way every time it's
// redelivered, so Nack-ing it would requeue it straight back and the same
// consumer would pick it up again immediately, spinning forever on a
// message that can never succeed. Nack is reserved for genuinely transient
// failures (a store write that might succeed on retry).
func (pc *PartitionConsumer) process(msgs []*mq.Message) bool {
	debug := pc.Log.Enabled(context.Background(), slog.LevelDebug)
	entries := make([]store.Entry, 0, len(msgs))
	valid := make([]*mq.Message, 0, len(msgs))
	var bad []*mq.Message

	for _, msg := range msgs {
		if debug {
			pc.Log.Debug("consumed", "offset", msg.Offset, "key", msg.Key, "bytes", len(msg.Value))
		}
		row, err := telemetry.DecodeRow(msg.Value)
		if err != nil {
			pc.Log.Warn("dropping malformed message", "offset", msg.Offset, "err", err)
			bad = append(bad, msg)
			continue
		}
		entry, err := store.ParseEntry(row)
		if err != nil {
			pc.Log.Warn("dropping malformed row", "offset", msg.Offset, "gpu_id", row.GPUID, "err", err)
			bad = append(bad, msg)
			continue
		}
		entries = append(entries, entry)
		valid = append(valid, msg)
	}

	// Write and ack under fresh, bounded contexts rather than the run ctx:
	// a batch already taken off the broker must be finished (stored+Acked
	// or Nacked) even if SIGTERM arrived meanwhile.
	ok := true
	if len(entries) > 0 {
		writeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		putErr := store.PutAll(writeCtx, pc.Writer, entries)
		cancel()

		ackCtx, ackCancel := context.WithTimeout(context.Background(), 2*time.Second)
		if putErr != nil {
			ok = false
			pc.Stats.WriteErrors.Add(int64(len(entries)))
			pc.Log.Warn("store write failed; nacking batch for redelivery", "entries", len(entries), "first_offset", valid[0].Offset, "err", putErr)
			if err := pc.Consumer.NackBatch(ackCtx, valid, putErr); err != nil {
				pc.Log.Warn("nack failed", "err", err)
			}
		} else {
			pc.Stats.Processed.Add(int64(len(entries)))
			if err := pc.Consumer.AckBatch(ackCtx, valid); err != nil {
				pc.Log.Warn("ack failed", "err", err)
			}
			if debug {
				pc.Log.Debug("stored batch", "entries", len(entries), "first_offset", valid[0].Offset, "last_offset", valid[len(valid)-1].Offset)
			}
		}
		ackCancel()
	}
	if len(bad) > 0 {
		pc.Stats.Malformed.Add(int64(len(bad)))
		ackCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = pc.Consumer.AckBatch(ackCtx, bad)
		cancel()
	}
	pc.Stats.Batches.Add(1)
	return ok
}

func (pc *PartitionConsumer) nextBackoff() time.Duration {
	if pc.backoff == 0 {
		pc.backoff = WriteBackoffMin
	} else {
		pc.backoff *= 2
		if pc.backoff > WriteBackoffMax {
			pc.backoff = WriteBackoffMax
		}
	}
	return pc.backoff
}

// sleepCtx sleeps for d, returning false early if ctx is cancelled.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
