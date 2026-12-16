package telemetry

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestLoopNoRows(t *testing.T) {
	err := Loop(context.Background(), nil, time.Millisecond, true, func(context.Context, Row) error { return nil })
	if !errors.Is(err, ErrNoRows) {
		t.Fatalf("want ErrNoRows, got %v", err)
	}
}

func TestLoopWrapsAroundAndStampsTimestamp(t *testing.T) {
	rows := []Row{{GPUID: "0", Timestamp: "stale"}, {GPUID: "1", Timestamp: "stale"}}

	ctx, cancel := context.WithCancel(context.Background())
	var seen []Row
	before := time.Now().UTC()

	err := Loop(ctx, rows, time.Millisecond, true, func(_ context.Context, row Row) error {
		seen = append(seen, row)
		if len(seen) == 5 {
			cancel()
		}
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("want context.Canceled, got %v", err)
	}
	if len(seen) != 5 {
		t.Fatalf("want 5 rows streamed before cancel, got %d", len(seen))
	}

	wantOrder := []string{"0", "1", "0", "1", "0"}
	for i, row := range seen {
		if row.GPUID != wantOrder[i] {
			t.Fatalf("row %d: got gpu_id %s, want %s (loop should wrap)", i, row.GPUID, wantOrder[i])
		}
		ts, err := time.Parse(time.RFC3339, row.Timestamp)
		if err != nil {
			t.Fatalf("row %d: timestamp %q not RFC3339: %v", i, row.Timestamp, err)
		}
		if ts.Before(before) {
			t.Fatalf("row %d: timestamp %s predates loop start %s", i, ts, before)
		}
	}
}

// TestLoopReplacesOnlyTimestamp is the explicit "continuous timestamp
// replacement without mutating other fields" check: every non-Timestamp
// field of every streamed row must be byte-identical to the source row,
// across many iterations (including wrap-around), and the timestamp must
// change release-over-release (never reused) and always be RFC3339.
func TestLoopReplacesOnlyTimestamp(t *testing.T) {
	original := Row{
		MetricName: "DCGM_FI_DEV_GPU_UTIL",
		GPUID:      "3",
		Device:     "nvidia3",
		UUID:       "GPU-aaa",
		ModelName:  "NVIDIA H100 80GB HBM3",
		Hostname:   "host-a",
		Container:  "c",
		Pod:        "p",
		Namespace:  "ns",
		Value:      "42.0",
		LabelsRaw:  `k="v"`,
		Timestamp:  "this-should-never-survive",
	}
	rows := []Row{original}

	ctx, cancel := context.WithCancel(context.Background())
	var seen []Row
	err := Loop(ctx, rows, time.Millisecond, true, func(_ context.Context, row Row) error {
		seen = append(seen, row)
		if len(seen) == 10 {
			cancel()
		}
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("want context.Canceled, got %v", err)
	}
	if len(seen) != 10 {
		t.Fatalf("want 10 rows, got %d", len(seen))
	}

	for i, row := range seen {
		want := original
		want.Timestamp = row.Timestamp // the only field allowed to differ
		if row != want {
			t.Fatalf("row %d: non-timestamp field mutated:\n got  %+v\n want %+v", i, row, want)
		}
		if row.Timestamp == original.Timestamp {
			t.Fatalf("row %d: timestamp was not replaced", i)
		}
		if _, err := time.Parse(time.RFC3339, row.Timestamp); err != nil {
			t.Fatalf("row %d: timestamp %q not RFC3339: %v", i, row.Timestamp, err)
		}
	}
}

// TestLoopTimestampsAreSubSecondDistinguishable is the regression test for
// a real dedup-collapsing bug: store.MemoryStore.Put treats an incoming
// entry as a duplicate retry - overwriting rather than accumulating -
// whenever its (uuid, metric_name, timestamp) exactly matches one already
// stored. Loop previously formatted with plain RFC3339, which truncates
// to whole seconds; at any sub-second --interval (this project's own
// testing routinely uses 20-50ms), two distinct samples landing in the
// same wall-clock second would stamp identical timestamp strings, so the
// second would silently collapse onto the first instead of being stored
// as a new time-series point. Formatting with RFC3339Nano instead fixes
// this: every stamped timestamp in a tight loop must be unique.
func TestLoopTimestampsAreSubSecondDistinguishable(t *testing.T) {
	rows := []Row{{GPUID: "0"}}

	ctx, cancel := context.WithCancel(context.Background())
	var seen []string
	err := Loop(ctx, rows, time.Millisecond, true, func(_ context.Context, row Row) error {
		seen = append(seen, row.Timestamp)
		if len(seen) == 20 {
			cancel()
		}
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("want context.Canceled, got %v", err)
	}

	seenBefore := make(map[string]bool, len(seen))
	for i, ts := range seen {
		if seenBefore[ts] {
			t.Fatalf("row %d: timestamp %q repeats an earlier row's timestamp - insufficient resolution would let store.Put's (uuid, metric_name, timestamp) dedup key silently collapse two distinct samples", i, ts)
		}
		seenBefore[ts] = true
		if _, err := time.Parse(time.RFC3339, ts); err != nil {
			t.Fatalf("row %d: timestamp %q not RFC3339(Nano)-parseable: %v", i, ts, err)
		}
	}
}

func TestLoopStopsOnPublishError(t *testing.T) {
	rows := []Row{{GPUID: "0"}}
	boom := errors.New("boom")
	err := Loop(context.Background(), rows, time.Millisecond, true, func(context.Context, Row) error {
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("want boom, got %v", err)
	}
}

// TestLoopFalseMakesExactlyOnePass covers the --loop=false mode: every row
// is streamed exactly once, in order, and Loop returns nil (not an error)
// without waiting for cancellation.
func TestLoopFalseMakesExactlyOnePass(t *testing.T) {
	rows := []Row{{GPUID: "0"}, {GPUID: "1"}, {GPUID: "2"}}

	var seen []Row
	done := make(chan error, 1)
	go func() {
		done <- Loop(context.Background(), rows, time.Millisecond, false, func(_ context.Context, row Row) error {
			seen = append(seen, row)
			return nil
		})
	}()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("want nil error for a completed one-shot pass, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Loop(loop=false) did not return after exhausting rows - it's still wrapping")
	}

	if len(seen) != len(rows) {
		t.Fatalf("want exactly %d rows (one pass, no wrap), got %d", len(rows), len(seen))
	}
	for i, row := range seen {
		if row.GPUID != rows[i].GPUID {
			t.Fatalf("row %d: got gpu_id %s, want %s (rows must stream in order)", i, row.GPUID, rows[i].GPUID)
		}
	}
}

func TestLoopFalseStillStopsOnContextCancellation(t *testing.T) {
	rows := []Row{{GPUID: "0"}, {GPUID: "1"}, {GPUID: "2"}}

	ctx, cancel := context.WithCancel(context.Background())
	seen := 0
	err := Loop(ctx, rows, 50*time.Millisecond, false, func(_ context.Context, _ Row) error {
		seen++
		if seen == 1 {
			cancel()
		}
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("want context.Canceled, got %v", err)
	}
	if seen != 1 {
		t.Fatalf("want exactly 1 row before cancellation stopped the pass, got %d", seen)
	}
}
