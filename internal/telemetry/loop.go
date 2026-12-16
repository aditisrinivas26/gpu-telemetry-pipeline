package telemetry

import (
	"context"
	"errors"
	"time"
)

// ErrNoRows is returned by Loop when given an empty row set (e.g. a
// streamer shard that ended up owning zero rows).
var ErrNoRows = errors.New("telemetry: no rows to stream")

// PublishFunc is called once per streamed row. The row's Timestamp has
// already been replaced with the current time; every other column is
// unchanged from the source CSV.
type PublishFunc func(ctx context.Context, row Row) error

// Loop streams rows: it replaces each row's Timestamp with time.Now().UTC()
// formatted as RFC3339Nano, hands the row to publish, then waits interval
// before moving to the next row. RFC3339Nano (not plain RFC3339, which
// truncates to whole seconds) matters here specifically because
// store.MemoryStore.Put dedupes retries by an exact (uuid, metric_name,
// timestamp) match: at a sub-second --interval (routine in this project's
// own testing, e.g. 20-50ms), a second-resolution timestamp would make two
// genuinely distinct samples of the same metric collide onto an identical
// stored string whenever they land in the same wall-clock second, which
// Put would then silently collapse as if the second one were a duplicate
// retry of the first - every sample in that second lost, not just the
// "second loop onward" shape the risk is usually described as.
// time.Parse(time.RFC3339, ...) - used by store.ParseEntry and the API's
// start_time/end_time query parsing - already parses an RFC3339Nano string
// correctly (Go's time.Parse recognizes a fractional-second suffix
// regardless of whether the layout spells one out), so this is a
// formatting-side-only change; nothing downstream needed to change to stay
// compatible. When loop is true it wraps back to the
// start once it reaches the end, so a finite CSV simulates an unending
// stream (the default, and the only mode that ever returns nil - it keeps
// going until ctx is cancelled or publish fails). When loop is false it
// makes exactly one pass over rows and returns nil, for one-shot/batch
// runs. It returns when ctx is cancelled (returning ctx.Err()) or publish
// returns a non-nil error.
func Loop(ctx context.Context, rows []Row, interval time.Duration, loop bool, publish PublishFunc) error {
	if len(rows) == 0 {
		return ErrNoRows
	}
	if interval <= 0 {
		interval = time.Second
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for i := 0; ; i++ {
		if !loop && i >= len(rows) {
			return nil
		}
		row := rows[i%len(rows)]
		row.Timestamp = time.Now().UTC().Format(time.RFC3339Nano)

		if err := publish(ctx, row); err != nil {
			return err
		}

		if !loop && i == len(rows)-1 {
			return nil
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
