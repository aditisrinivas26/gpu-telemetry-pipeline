package store

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"gputelemetry/internal/telemetry"
)

func entryAt(uuid string, t time.Time, value float64) Entry {
	return Entry{Timestamp: t, MetricName: "DCGM_FI_DEV_GPU_UTIL", UUID: uuid, GPUID: "0", Hostname: "host-a", Value: value}
}

func TestPutAndListGPUs(t *testing.T) {
	s := NewMemoryStore()
	ctx := context.Background()
	base := time.Date(2026, 12, 16, 20, 0, 0, 0, time.UTC)

	if err := s.Put(ctx, entryAt("gpu-1", base, 1)); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(ctx, entryAt("gpu-1", base.Add(time.Minute), 2)); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(ctx, entryAt("gpu-2", base, 10)); err != nil {
		t.Fatal(err)
	}

	gpus, err := s.ListGPUs(ctx, ListFilter{})
	if err != nil {
		t.Fatal(err)
	}
	if len(gpus) != 2 {
		t.Fatalf("want 2 gpus, got %d", len(gpus))
	}
	if gpus[0].UUID != "gpu-1" || gpus[0].SampleCount != 2 {
		t.Fatalf("unexpected gpu-1 summary: %+v", gpus[0])
	}
	if !gpus[0].FirstSeen.Equal(base) || !gpus[0].LastSeen.Equal(base.Add(time.Minute)) {
		t.Fatalf("unexpected first/last seen: %+v", gpus[0])
	}
}

func TestPutRejectsMissingUUID(t *testing.T) {
	s := NewMemoryStore()
	if err := s.Put(context.Background(), Entry{}); err == nil {
		t.Fatal("expected error for missing uuid")
	}
}

func TestQueryOrderedByTimeWithInclusiveBounds(t *testing.T) {
	s := NewMemoryStore()
	ctx := context.Background()
	base := time.Date(2026, 12, 16, 20, 0, 0, 0, time.UTC)

	// Insert out of order to prove Query sorts by time regardless of
	// insertion order (as happens when multiple collectors write
	// concurrently).
	times := []int{3, 1, 4, 0, 2}
	for _, m := range times {
		if err := s.Put(ctx, entryAt("gpu-1", base.Add(time.Duration(m)*time.Minute), float64(m))); err != nil {
			t.Fatal(err)
		}
	}

	all, err := s.Query(ctx, "gpu-1", QueryFilter{})
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 5 {
		t.Fatalf("want 5 entries, got %d", len(all))
	}
	for i := 0; i < len(all)-1; i++ {
		if all[i].Timestamp.After(all[i+1].Timestamp) {
			t.Fatalf("entries not ordered by time: %+v", all)
		}
	}

	start := base.Add(1 * time.Minute)
	end := base.Add(3 * time.Minute)
	windowed, err := s.Query(ctx, "gpu-1", QueryFilter{Start: &start, End: &end})
	if err != nil {
		t.Fatal(err)
	}
	if len(windowed) != 3 {
		t.Fatalf("want 3 entries in [1,3] minutes inclusive, got %d: %+v", len(windowed), windowed)
	}
	if !windowed[0].Timestamp.Equal(start) || !windowed[len(windowed)-1].Timestamp.Equal(end) {
		t.Fatalf("inclusive bounds not respected: %+v", windowed)
	}
}

func TestQueryUnknownGPU(t *testing.T) {
	s := NewMemoryStore()
	if _, err := s.Query(context.Background(), "nope", QueryFilter{}); !errors.Is(err, ErrGPUNotFound) {
		t.Fatalf("want ErrGPUNotFound, got %v", err)
	}
}

func TestErrGPUNotFoundMessageIsBare(t *testing.T) {
	// The message is surfaced verbatim in the API's JSON error body, so it
	// must not carry an internal "store:" prefix.
	if ErrGPUNotFound.Error() != "gpu not found" {
		t.Fatalf("want exact message %q, got %q", "gpu not found", ErrGPUNotFound.Error())
	}
}

func TestPutSetsIDEqualToUUID(t *testing.T) {
	s := NewMemoryStore()
	ctx := context.Background()
	if err := s.Put(ctx, entryAt("gpu-1", time.Now().UTC(), 1)); err != nil {
		t.Fatal(err)
	}
	gpus, err := s.ListGPUs(ctx, ListFilter{})
	if err != nil {
		t.Fatal(err)
	}
	if len(gpus) != 1 || gpus[0].ID != "gpu-1" || gpus[0].ID != gpus[0].UUID {
		t.Fatalf("want ID == UUID == %q, got %+v", "gpu-1", gpus)
	}
}

func TestQueryResolvesUnambiguousGPUID(t *testing.T) {
	s := NewMemoryStore()
	ctx := context.Background()
	base := time.Now().UTC()

	// Two different hosts, but only one of them has gpu_id "7".
	e1 := Entry{Timestamp: base, MetricName: "m", UUID: "gpu-aaa", GPUID: "7", Hostname: "host-a", Value: 1}
	e2 := Entry{Timestamp: base, MetricName: "m", UUID: "gpu-bbb", GPUID: "9", Hostname: "host-b", Value: 2}
	if err := s.Put(ctx, e1); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(ctx, e2); err != nil {
		t.Fatal(err)
	}

	entries, err := s.Query(ctx, "7", QueryFilter{})
	if err != nil {
		t.Fatalf("want gpu_id \"7\" to resolve unambiguously, got error: %v", err)
	}
	if len(entries) != 1 || entries[0].UUID != "gpu-aaa" {
		t.Fatalf("resolved to the wrong GPU: %+v", entries)
	}
}

func TestQueryAmbiguousGPUIDReturnsError(t *testing.T) {
	s := NewMemoryStore()
	ctx := context.Background()
	base := time.Now().UTC()

	// Two different hosts both reporting gpu_id "0" - realistic, since
	// gpu_id is only unique per host.
	e1 := Entry{Timestamp: base, MetricName: "m", UUID: "gpu-aaa", GPUID: "0", Hostname: "host-a", Value: 1}
	e2 := Entry{Timestamp: base, MetricName: "m", UUID: "gpu-bbb", GPUID: "0", Hostname: "host-b", Value: 2}
	if err := s.Put(ctx, e1); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(ctx, e2); err != nil {
		t.Fatal(err)
	}

	if _, err := s.Query(ctx, "0", QueryFilter{}); !errors.Is(err, ErrAmbiguousGPUID) {
		t.Fatalf("want ErrAmbiguousGPUID, got %v", err)
	}
}

func TestQueryPrefersDirectUUIDMatchOverGPUID(t *testing.T) {
	s := NewMemoryStore()
	ctx := context.Background()
	base := time.Now().UTC()

	// A GPU whose uuid happens to equal another GPU's gpu_id - the direct
	// uuid match must win, not trigger ambiguity resolution.
	e1 := Entry{Timestamp: base, MetricName: "m", UUID: "7", GPUID: "0", Hostname: "host-a", Value: 1}
	e2 := Entry{Timestamp: base, MetricName: "m", UUID: "gpu-bbb", GPUID: "7", Hostname: "host-b", Value: 2}
	if err := s.Put(ctx, e1); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(ctx, e2); err != nil {
		t.Fatal(err)
	}

	entries, err := s.Query(ctx, "7", QueryFilter{})
	if err != nil {
		t.Fatalf("direct uuid match should not error: %v", err)
	}
	if len(entries) != 1 || entries[0].UUID != "7" {
		t.Fatalf("want the direct uuid match, got %+v", entries)
	}
}

func TestConcurrentPutIsRace(t *testing.T) {
	s := NewMemoryStore()
	ctx := context.Background()
	base := time.Now().UTC()

	var wg sync.WaitGroup
	for g := 0; g < 5; g++ {
		for w := 0; w < 20; w++ {
			wg.Add(1)
			go func(g, w int) {
				defer wg.Done()
				uuid := "gpu-" + string(rune('a'+g))
				_ = s.Put(ctx, entryAt(uuid, base.Add(time.Duration(w)*time.Millisecond), float64(w)))
			}(g, w)
		}
	}
	wg.Wait()

	gpus, err := s.ListGPUs(ctx, ListFilter{})
	if err != nil {
		t.Fatal(err)
	}
	if len(gpus) != 5 {
		t.Fatalf("want 5 gpus, got %d", len(gpus))
	}
	for _, gpu := range gpus {
		if gpu.SampleCount != 20 {
			t.Fatalf("gpu %s: want 20 samples, got %d", gpu.UUID, gpu.SampleCount)
		}
	}
}

// TestConcurrentReadWriteIsRace exercises the API gateway's actual access
// pattern under -race: collectors concurrently Put-ing new entries (write
// lock) while the API concurrently serves ListGPUs and Query (read lock)
// against the same store, continuously, for the whole duration. Unlike
// TestConcurrentPutIsRace (writes only), this is what would catch a bug in
// the RWMutex's read-side critical sections (e.g. a read that mutates a
// slice it only meant to inspect).
func TestConcurrentReadWriteIsRace(t *testing.T) {
	s := NewMemoryStore()
	ctx := context.Background()
	base := time.Now().UTC()

	var writers sync.WaitGroup
	for g := 0; g < 5; g++ {
		writers.Add(1)
		go func(g int) {
			defer writers.Done()
			uuid := fmt.Sprintf("gpu-%d", g)
			for w := 0; w < 100; w++ {
				_ = s.Put(ctx, entryAt(uuid, base.Add(time.Duration(w)*time.Millisecond), float64(w)))
			}
		}(g)
	}

	stop := make(chan struct{})
	var readers sync.WaitGroup
	for r := 0; r < 5; r++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				gpus, err := s.ListGPUs(ctx, ListFilter{})
				if err != nil {
					t.Errorf("ListGPUs: %v", err)
					return
				}
				for _, gpu := range gpus {
					if _, err := s.Query(ctx, gpu.UUID, QueryFilter{}); err != nil {
						t.Errorf("Query(%s): %v", gpu.UUID, err)
						return
					}
				}
			}
		}()
	}

	writers.Wait() // all writes landed
	close(stop)    // let readers make one more pass against the final state, then exit
	readers.Wait()
}

func TestPutIsIdempotentOnRetry(t *testing.T) {
	s := NewMemoryStore()
	ctx := context.Background()
	ts := time.Date(2026, 12, 16, 20, 0, 0, 0, time.UTC)

	e := Entry{Timestamp: ts, MetricName: "DCGM_FI_DEV_GPU_UTIL", UUID: "gpu-1", GPUID: "0", Hostname: "host-a", Value: 1}
	if err := s.Put(ctx, e); err != nil {
		t.Fatal(err)
	}
	// A collector retrying the exact same (uuid, metric_name, timestamp)
	// sample - e.g. after an ack that got lost - must update the existing
	// entry in place, not append a duplicate or double-count SampleCount.
	retry := e
	retry.Value = 99
	if err := s.Put(ctx, retry); err != nil {
		t.Fatal(err)
	}

	entries, err := s.Query(ctx, "gpu-1", QueryFilter{})
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("want 1 entry after a duplicate retry, got %d: %+v", len(entries), entries)
	}
	if entries[0].Value != 99 {
		t.Fatalf("want the retried value (99) to win, got %v", entries[0].Value)
	}

	gpus, err := s.ListGPUs(ctx, ListFilter{})
	if err != nil {
		t.Fatal(err)
	}
	if len(gpus) != 1 || gpus[0].SampleCount != 1 {
		t.Fatalf("want SampleCount 1 (not double-counted), got %+v", gpus)
	}
}

func TestPutDistinctMetricsAtSameTimestampBothKept(t *testing.T) {
	s := NewMemoryStore()
	ctx := context.Background()
	ts := time.Now().UTC()

	e1 := Entry{Timestamp: ts, MetricName: "DCGM_FI_DEV_GPU_UTIL", UUID: "gpu-1", GPUID: "0", Hostname: "host-a", Value: 1}
	e2 := Entry{Timestamp: ts, MetricName: "DCGM_FI_DEV_GPU_TEMP", UUID: "gpu-1", GPUID: "0", Hostname: "host-a", Value: 2}
	if err := s.Put(ctx, e1); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(ctx, e2); err != nil {
		t.Fatal(err)
	}

	entries, err := s.Query(ctx, "gpu-1", QueryFilter{})
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 2 {
		t.Fatalf("two distinct metrics sampled at the same instant must both be kept, got %d: %+v", len(entries), entries)
	}
}

// TestPutKeepsDistinctSamplesFormattedSubSecondApart is the end-to-end
// regression test for a real dedup-collapsing bug in the
// streamer-to-store pipeline: two genuinely distinct samples of the same
// (uuid, metric_name) 500ms apart must stay distinct after being
// formatted the way internal/telemetry.Loop actually stamps them
// (RFC3339Nano), parsed back the way store.ParseEntry actually parses
// them, and Put into the store - at any whole-second-truncating format
// (the historical plain RFC3339 this project used before the fix), both
// would format to the identical string and Put's exact (uuid,
// metric_name, timestamp) dedup key would silently collapse the second
// onto the first as if it were a duplicate retry.
func TestPutKeepsDistinctSamplesFormattedSubSecondApart(t *testing.T) {
	base := time.Date(2026, 12, 16, 20, 0, 0, 0, time.UTC)
	t1 := base
	t2 := base.Add(500 * time.Millisecond) // same wall-clock second as t1

	row1 := telemetry.Row{Timestamp: t1.Format(time.RFC3339Nano), MetricName: "DCGM_FI_DEV_GPU_UTIL", UUID: "gpu-1", GPUID: "0", Hostname: "host-a", Value: "1"}
	row2 := telemetry.Row{Timestamp: t2.Format(time.RFC3339Nano), MetricName: "DCGM_FI_DEV_GPU_UTIL", UUID: "gpu-1", GPUID: "0", Hostname: "host-a", Value: "2"}

	e1, err := ParseEntry(row1)
	if err != nil {
		t.Fatal(err)
	}
	e2, err := ParseEntry(row2)
	if err != nil {
		t.Fatal(err)
	}
	if e1.Timestamp.Equal(e2.Timestamp) {
		t.Fatalf("test setup: t1 and t2 must differ after the format/parse round-trip, both parsed to %s", e1.Timestamp)
	}

	s := NewMemoryStore()
	ctx := context.Background()
	if err := s.Put(ctx, e1); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(ctx, e2); err != nil {
		t.Fatal(err)
	}

	entries, err := s.Query(ctx, "gpu-1", QueryFilter{})
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 2 {
		t.Fatalf("want 2 distinct entries 500ms apart (same second), got %d: %+v", len(entries), entries)
	}
}

func TestMaxSamplesPerGPUEvictsOldest(t *testing.T) {
	s := NewMemoryStore(WithMaxSamplesPerGPU(3))
	ctx := context.Background()
	base := time.Date(2026, 12, 16, 20, 0, 0, 0, time.UTC)

	for i := 0; i < 5; i++ {
		e := Entry{Timestamp: base.Add(time.Duration(i) * time.Minute), MetricName: "m", UUID: "gpu-1", GPUID: "0", Hostname: "host-a", Value: float64(i)}
		if err := s.Put(ctx, e); err != nil {
			t.Fatal(err)
		}
	}

	entries, err := s.Query(ctx, "gpu-1", QueryFilter{})
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 3 {
		t.Fatalf("want exactly 3 retained entries (maxSamples), got %d: %+v", len(entries), entries)
	}
	// The oldest two (values 0, 1) must have been evicted; chronological
	// order among the survivors must still hold.
	wantValues := []float64{2, 3, 4}
	for i, want := range wantValues {
		if entries[i].Value != want {
			t.Fatalf("entry %d: want value %v, got %v (entries=%+v)", i, want, entries[i].Value, entries)
		}
	}

	gpus, err := s.ListGPUs(ctx, ListFilter{})
	if err != nil {
		t.Fatal(err)
	}
	if gpus[0].SampleCount != 5 {
		t.Fatalf("SampleCount is a lifetime counter and must not be affected by eviction, want 5, got %d", gpus[0].SampleCount)
	}
}

func TestMaxSamplesPerGPUUnderRace(t *testing.T) {
	s := NewMemoryStore(WithMaxSamplesPerGPU(50))
	ctx := context.Background()
	base := time.Now().UTC()

	var wg sync.WaitGroup
	for w := 0; w < 500; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			_ = s.Put(ctx, Entry{Timestamp: base.Add(time.Duration(w) * time.Microsecond), MetricName: "m", UUID: "gpu-race", GPUID: "0", Hostname: "host-a", Value: float64(w)})
		}(w)
	}
	wg.Wait()

	entries, err := s.Query(ctx, "gpu-race", QueryFilter{})
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) > 50 {
		t.Fatalf("retention must hold under concurrent writers, want <= 50, got %d", len(entries))
	}
	for i := 0; i < len(entries)-1; i++ {
		if entries[i].Timestamp.After(entries[i+1].Timestamp) {
			t.Fatalf("entries not ordered by time after concurrent eviction: %+v", entries)
		}
	}
}

func TestQueryMetricNameFilter(t *testing.T) {
	s := NewMemoryStore()
	ctx := context.Background()
	base := time.Now().UTC()

	if err := s.Put(ctx, Entry{Timestamp: base, MetricName: "DCGM_FI_DEV_GPU_UTIL", UUID: "gpu-1", GPUID: "0", Hostname: "host-a", Value: 1}); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(ctx, Entry{Timestamp: base.Add(time.Second), MetricName: "DCGM_FI_DEV_GPU_TEMP", UUID: "gpu-1", GPUID: "0", Hostname: "host-a", Value: 2}); err != nil {
		t.Fatal(err)
	}

	entries, err := s.Query(ctx, "gpu-1", QueryFilter{MetricName: "DCGM_FI_DEV_GPU_TEMP"})
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].MetricName != "DCGM_FI_DEV_GPU_TEMP" {
		t.Fatalf("metric_name filter not applied: %+v", entries)
	}
}

func TestQueryLimit(t *testing.T) {
	s := NewMemoryStore()
	ctx := context.Background()
	base := time.Now().UTC()

	for i := 0; i < 5; i++ {
		if err := s.Put(ctx, Entry{Timestamp: base.Add(time.Duration(i) * time.Second), MetricName: "m", UUID: "gpu-1", GPUID: "0", Hostname: "host-a", Value: float64(i)}); err != nil {
			t.Fatal(err)
		}
	}

	entries, err := s.Query(ctx, "gpu-1", QueryFilter{Limit: 2})
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 2 || entries[0].Value != 0 || entries[1].Value != 1 {
		t.Fatalf("limit must keep the oldest-first N entries, got %+v", entries)
	}
}

func TestListGPUsFilters(t *testing.T) {
	s := NewMemoryStore()
	ctx := context.Background()
	base := time.Now().UTC()

	if err := s.Put(ctx, Entry{Timestamp: base, MetricName: "m", UUID: "gpu-1", GPUID: "0", Hostname: "host-a", ModelName: "H100", Value: 1}); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(ctx, Entry{Timestamp: base, MetricName: "m", UUID: "gpu-2", GPUID: "1", Hostname: "host-b", ModelName: "A100", Value: 2}); err != nil {
		t.Fatal(err)
	}

	byHost, err := s.ListGPUs(ctx, ListFilter{Hostname: "host-a"})
	if err != nil {
		t.Fatal(err)
	}
	if len(byHost) != 1 || byHost[0].UUID != "gpu-1" {
		t.Fatalf("hostname filter failed: %+v", byHost)
	}

	byModel, err := s.ListGPUs(ctx, ListFilter{ModelName: "A100"})
	if err != nil {
		t.Fatal(err)
	}
	if len(byModel) != 1 || byModel[0].UUID != "gpu-2" {
		t.Fatalf("model_name filter failed: %+v", byModel)
	}

	none, err := s.ListGPUs(ctx, ListFilter{Hostname: "host-a", ModelName: "A100"})
	if err != nil {
		t.Fatal(err)
	}
	if len(none) != 0 {
		t.Fatalf("combined filter matching nothing must return empty, got %+v", none)
	}
}

func TestSummaryComputesPerMetricStats(t *testing.T) {
	s := NewMemoryStore()
	ctx := context.Background()
	base := time.Date(2026, 12, 16, 20, 0, 0, 0, time.UTC)

	vals := []float64{10, 20, 30}
	for i, v := range vals {
		if err := s.Put(ctx, Entry{Timestamp: base.Add(time.Duration(i) * time.Minute), MetricName: "DCGM_FI_DEV_GPU_UTIL", UUID: "gpu-1", GPUID: "0", Hostname: "host-a", Value: v}); err != nil {
			t.Fatal(err)
		}
	}

	summary, err := s.Summary(ctx, "gpu-1", QueryFilter{})
	if err != nil {
		t.Fatal(err)
	}
	if len(summary.Metrics) != 1 {
		t.Fatalf("want 1 metric, got %+v", summary.Metrics)
	}
	m := summary.Metrics[0]
	if m.Count != 3 || m.Min != 10 || m.Max != 30 || m.Avg != 20 {
		t.Fatalf("unexpected stats: %+v", m)
	}
	if m.LatestValue != 30 || !m.LatestTimestamp.Equal(base.Add(2*time.Minute)) {
		t.Fatalf("unexpected latest: %+v", m)
	}
}

func TestSummaryUnknownGPU(t *testing.T) {
	s := NewMemoryStore()
	if _, err := s.Summary(context.Background(), "nope", QueryFilter{}); !errors.Is(err, ErrGPUNotFound) {
		t.Fatalf("want ErrGPUNotFound, got %v", err)
	}
}

func TestSummaryAmbiguousGPUID(t *testing.T) {
	s := NewMemoryStore()
	ctx := context.Background()
	base := time.Now().UTC()
	if err := s.Put(ctx, Entry{Timestamp: base, MetricName: "m", UUID: "gpu-aaa", GPUID: "0", Hostname: "host-a", Value: 1}); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(ctx, Entry{Timestamp: base, MetricName: "m", UUID: "gpu-bbb", GPUID: "0", Hostname: "host-b", Value: 2}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Summary(ctx, "0", QueryFilter{}); !errors.Is(err, ErrAmbiguousGPUID) {
		t.Fatalf("want ErrAmbiguousGPUID, got %v", err)
	}
}

func TestFleetSummary(t *testing.T) {
	s := NewMemoryStore()
	ctx := context.Background()
	base := time.Now().UTC()

	entries := []Entry{
		{Timestamp: base, MetricName: "DCGM_FI_DEV_GPU_TEMP", UUID: "gpu-1", GPUID: "0", Hostname: "host-a", ModelName: "H100", Value: 60},
		{Timestamp: base, MetricName: "DCGM_FI_DEV_GPU_TEMP", UUID: "gpu-2", GPUID: "0", Hostname: "host-b", ModelName: "A100", Value: 80},
		{Timestamp: base, MetricName: "DCGM_FI_DEV_GPU_UTIL", UUID: "gpu-1", GPUID: "0", Hostname: "host-a", ModelName: "H100", Value: 50},
	}
	for _, e := range entries {
		if err := s.Put(ctx, e); err != nil {
			t.Fatal(err)
		}
	}

	fs, err := s.FleetSummary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if fs.TotalGPUs != 2 || fs.TotalHosts != 2 || fs.TotalSamples != 3 {
		t.Fatalf("unexpected totals: %+v", fs)
	}
	if fs.ByHostname["host-a"] != 1 || fs.ByHostname["host-b"] != 1 {
		t.Fatalf("unexpected hostname breakdown: %+v", fs.ByHostname)
	}
	if fs.ByModelName["H100"] != 1 || fs.ByModelName["A100"] != 1 {
		t.Fatalf("unexpected model breakdown: %+v", fs.ByModelName)
	}

	var tempHotspot *Hotspot
	for i := range fs.Hotspots {
		if fs.Hotspots[i].MetricName == "DCGM_FI_DEV_GPU_TEMP" {
			tempHotspot = &fs.Hotspots[i]
		}
	}
	if tempHotspot == nil || tempHotspot.GPUUUID != "gpu-2" || tempHotspot.Value != 80 {
		t.Fatalf("want gpu-2 (80) as the GPU_TEMP hotspot, got %+v", tempHotspot)
	}
}

func TestFleetSummaryEmpty(t *testing.T) {
	s := NewMemoryStore()
	fs, err := s.FleetSummary(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if fs.TotalGPUs != 0 || fs.TotalHosts != 0 || fs.TotalSamples != 0 || len(fs.Hotspots) != 0 {
		t.Fatalf("want all-zero summary for an empty store, got %+v", fs)
	}
}
