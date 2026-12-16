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
// formatted as RFC3339, hands the row to publish, then waits interval
// before moving to the next row. When loop is true it wraps back to the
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
		row.Timestamp = time.Now().UTC().Format(time.RFC3339)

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
