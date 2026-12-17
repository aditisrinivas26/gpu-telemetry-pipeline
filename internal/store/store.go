package store

import (
	"context"
	"errors"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// ErrGPUNotFound is returned by Query when no telemetry has ever been
// recorded for the requested GPU id. The message is deliberately bare (no
// "store:" prefix) since it is surfaced verbatim in the API's JSON error
// body.
var ErrGPUNotFound = errors.New("gpu not found")

// ErrAmbiguousGPUID is returned by Query when the id given doesn't match any
// UUID directly but matches more than one GPU's gpu_id (gpu_id is only
// unique per host, so e.g. "0" matches GPU 0 on every host that has one).
var ErrAmbiguousGPUID = errors.New("gpu_id matches multiple GPUs across different hosts; query by uuid instead")

// DefaultMaxSamplesPerGPU bounds how many samples MemoryStore retains per
// GPU when NewMemoryStore is called with no explicit limit, so a
// long-running streaming loop cannot grow a GPU's history (and the
// process's memory) without bound.
const DefaultMaxSamplesPerGPU = 10000

// Writer persists one telemetry entry. Collector instances are Writers.
type Writer interface {
	Put(ctx context.Context, e Entry) error
}

// BatchWriter is implemented by Writers that can persist several entries
// more cheaply together than one at a time: one HTTP request instead of N
// (HTTPWriter), one fsync instead of N (PersistentStore). Callers holding a
// plain Writer should use PutAll, which uses PutBatch when available.
//
// PutBatch is all-or-nothing from the caller's point of view: on error the
// caller must assume none of the batch was stored and retry all of it,
// which is safe because Put/PutBatch are idempotent per (uuid,
// metric_name, timestamp) - see MemoryStore.Put.
type BatchWriter interface {
	Writer
	PutBatch(ctx context.Context, entries []Entry) error
}

// PutAll writes entries through w, as one PutBatch call if w supports it
// and as sequential Puts otherwise (stopping at the first error).
func PutAll(ctx context.Context, w Writer, entries []Entry) error {
	if bw, ok := w.(BatchWriter); ok {
		return bw.PutBatch(ctx, entries)
	}
	for _, e := range entries {
		if err := w.Put(ctx, e); err != nil {
			return err
		}
	}
	return nil
}

// ListFilter narrows ListGPUs to GPUs matching every non-empty field. An
// empty filter (the zero value) matches every GPU, preserving the original
// unfiltered behavior.
type ListFilter struct {
	Hostname  string
	ModelName string
}

func (f ListFilter) matches(g GPU) bool {
	if f.Hostname != "" && g.Hostname != f.Hostname {
		return false
	}
	if f.ModelName != "" && g.ModelName != f.ModelName {
		return false
	}
	return true
}

// QueryFilter narrows a telemetry/summary query. Start/End are an optional
// inclusive [Start, End] window; MetricName, if set, restricts to entries
// with that exact metric name; Limit, if > 0, caps the number of entries
// Query returns (the oldest-first Limit entries within the window).
type QueryFilter struct {
	Start      *time.Time
	End        *time.Time
	MetricName string
	Limit      int
}

// Reader serves the API Gateway's read queries: list known GPUs (optionally
// filtered), fetch one GPU's entries ordered by time (optionally filtered
// and limited), and the per-GPU/fleet-wide summaries. id matches a GPU's
// uuid, or (if unambiguous) its gpu_id - see MemoryStore.resolveLocked.
type Reader interface {
	ListGPUs(ctx context.Context, filter ListFilter) ([]GPU, error)
	Query(ctx context.Context, id string, filter QueryFilter) ([]Entry, error)
	Summary(ctx context.Context, id string, filter QueryFilter) (GPUSummary, error)
	FleetSummary(ctx context.Context) (FleetSummary, error)
}

// Store is the full read/write surface; MemoryStore is the only
// implementation used in this project, but keeping it behind an interface
// lets cmd/api and cmd/collector depend on behavior rather than a concrete
// type (and makes both trivially testable with a fake).
type Store interface {
	Writer
	Reader
}

type gpuRecord struct {
	meta    GPU
	entries []Entry // kept sorted ascending by Timestamp
}

// MemoryStore is a thread-safe, in-process Store. It is intentionally
// simple (a mutex-guarded map of per-GPU sorted slices) since the exercise
// caps data volume at a handful of GPUs times a few thousand samples each;
// the Store interface is the seam where a persistent/shared backend would
// slot in if this needed to scale beyond one process.
type MemoryStore struct {
	mu         sync.RWMutex
	gpus       map[string]*gpuRecord
	maxSamples int // <= 0 means unbounded
}

// Option configures a MemoryStore at construction time.
type Option func(*MemoryStore)

// WithMaxSamplesPerGPU bounds the number of samples retained per GPU: once
// a GPU's stored entry count would exceed n, the oldest entries are evicted
// to make room. n <= 0 means unbounded (not recommended for long-running
// processes). If this option is never passed, NewMemoryStore defaults to
// DefaultMaxSamplesPerGPU.
func WithMaxSamplesPerGPU(n int) Option {
	return func(s *MemoryStore) { s.maxSamples = n }
}

// NewMemoryStore returns an empty, ready-to-use MemoryStore. With no
// options it retains at most DefaultMaxSamplesPerGPU samples per GPU; pass
// WithMaxSamplesPerGPU to override.
func NewMemoryStore(opts ...Option) *MemoryStore {
	s := &MemoryStore{gpus: make(map[string]*gpuRecord), maxSamples: DefaultMaxSamplesPerGPU}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// Put inserts e in timestamp order under e.UUID, creating the GPU record on
// first sight. A retry that resends an entry identical in (uuid,
// metric_name, timestamp) to one already stored is treated idempotently:
// the existing entry's value is overwritten in place rather than appended
// as a duplicate, so SampleCount and ordering stay accurate no matter how
// many times a collector retries the same sample. Once a GPU's retained
// entry count would exceed the store's configured limit, the oldest
// entries are evicted (SampleCount is a lifetime counter and is not
// decremented by eviction).
func (s *MemoryStore) Put(ctx context.Context, e Entry) error {
	if e.UUID == "" {
		return errMissingUUID
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.putLocked(e)
	return nil
}

var errMissingUUID = errors.New("store: entry missing uuid")

// PutBatch applies every entry under a single lock acquisition, so a batch
// costs one lock round trip instead of len(entries). Entries are validated
// first: if any lacks a UUID nothing is applied and an error is returned.
func (s *MemoryStore) PutBatch(ctx context.Context, entries []Entry) error {
	for _, e := range entries {
		if e.UUID == "" {
			return errMissingUUID
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, e := range entries {
		s.putLocked(e)
	}
	return nil
}

// putLocked is Put's body; the caller holds s.mu and has validated e.UUID.
func (s *MemoryStore) putLocked(e Entry) {
	rec, ok := s.gpus[e.UUID]
	if !ok {
		rec = &gpuRecord{meta: GPU{
			ID:        e.UUID,
			UUID:      e.UUID,
			FirstSeen: e.Timestamp,
			LastSeen:  e.Timestamp,
		}}
		s.gpus[e.UUID] = rec
	}

	// Keep the most recently observed metadata (device assignment, hostname,
	// etc. are effectively static per UUID, but this tolerates e.g. a GPU
	// being reassigned to a different pod between samples).
	rec.meta.GPUID = e.GPUID
	rec.meta.Device = e.Device
	rec.meta.ModelName = e.ModelName
	rec.meta.Hostname = e.Hostname
	if e.Timestamp.Before(rec.meta.FirstSeen) {
		rec.meta.FirstSeen = e.Timestamp
	}
	if e.Timestamp.After(rec.meta.LastSeen) {
		rec.meta.LastSeen = e.Timestamp
	}

	// entries sharing e.Timestamp (distinct metrics sampled at the same
	// instant are normal) span [lo, hi); within that range, a matching
	// MetricName is a duplicate retry of exactly this sample.
	lo := sort.Search(len(rec.entries), func(i int) bool { return !rec.entries[i].Timestamp.Before(e.Timestamp) })
	hi := sort.Search(len(rec.entries), func(i int) bool { return rec.entries[i].Timestamp.After(e.Timestamp) })
	for i := lo; i < hi; i++ {
		if rec.entries[i].MetricName == e.MetricName {
			rec.entries[i] = e
			return
		}
	}

	idx := hi
	rec.entries = append(rec.entries, Entry{})
	copy(rec.entries[idx+1:], rec.entries[idx:])
	rec.entries[idx] = e
	rec.meta.SampleCount++

	if s.maxSamples > 0 && len(rec.entries) > s.maxSamples {
		evict := len(rec.entries) - s.maxSamples
		rec.entries = rec.entries[evict:]
	}
}

// AllEntries returns every entry currently retained across every GPU -
// i.e. exactly the state a fresh replay would need to reconstruct, with
// no already-evicted or already-deduped-away history included. This is
// not part of the Reader interface (it's not a query endpoint; it's the
// snapshot primitive internal/store/wal.go's Compact uses), so it isn't
// reachable from the public API. Order is GPU-by-GPU in `gpus`' natural
// (unspecified) map order, each GPU's own entries in ascending
// timestamp order (how they're already kept) - sufficient for a replay
// to reconstruct identical state, since Put's dedup key never compares
// across GPUs.
func (s *MemoryStore) AllEntries() []Entry {
	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make([]Entry, 0)
	for _, rec := range s.gpus {
		out = append(out, rec.entries...)
	}
	return out
}

// resolveLocked finds the GPU id refers to, by uuid first and gpu_id second.
// Callers must hold at least s.mu's read lock.
func (s *MemoryStore) resolveLocked(id string) (*gpuRecord, error) {
	if rec, ok := s.gpus[id]; ok {
		return rec, nil
	}

	var match *gpuRecord
	for _, rec := range s.gpus {
		if rec.meta.GPUID != id {
			continue
		}
		if match != nil {
			return nil, ErrAmbiguousGPUID
		}
		match = rec
	}
	if match == nil {
		return nil, ErrGPUNotFound
	}
	return match, nil
}

// ListGPUs returns a snapshot of every GPU seen so far matching filter,
// ordered by UUID for a stable response. The zero ListFilter matches every
// GPU, preserving the original unfiltered behavior (including returning
// an empty, non-nil slice rather than null when nothing matches).
func (s *MemoryStore) ListGPUs(ctx context.Context, filter ListFilter) ([]GPU, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make([]GPU, 0, len(s.gpus))
	for _, rec := range s.gpus {
		if filter.matches(rec.meta) {
			out = append(out, rec.meta)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].UUID < out[j].UUID })
	return out, nil
}

// windowLocked returns rec.entries restricted to filter's [Start, End]
// window (both inclusive, either or both may be nil) and MetricName filter,
// still in ascending timestamp order. Callers must hold at least s.mu's
// read lock. The returned slice aliases rec.entries and must not be
// retained past the lock, nor mutated.
func windowLocked(rec *gpuRecord, filter QueryFilter) []Entry {
	entries := rec.entries
	lo := 0
	if filter.Start != nil {
		lo = sort.Search(len(entries), func(i int) bool { return !entries[i].Timestamp.Before(*filter.Start) })
	}
	hi := len(entries)
	if filter.End != nil {
		hi = sort.Search(len(entries), func(i int) bool { return entries[i].Timestamp.After(*filter.End) })
	}
	if lo >= hi {
		return nil
	}
	entries = entries[lo:hi]

	if filter.MetricName == "" {
		return entries
	}
	out := make([]Entry, 0, len(entries))
	for _, e := range entries {
		if e.MetricName == filter.MetricName {
			out = append(out, e)
		}
	}
	return out
}

// Query returns id's entries ordered by time, restricted to filter's
// inclusive [Start, End] window, optional MetricName filter, and optional
// Limit (the oldest-first Limit entries within the window; Limit <= 0
// means unlimited). id matches a GPU's uuid directly, or - if no GPU has
// that uuid - its gpu_id, as long as exactly one known GPU has that gpu_id
// (gpu_id repeats across hosts, so this falls back to ErrAmbiguousGPUID
// rather than guessing which host was meant).
func (s *MemoryStore) Query(ctx context.Context, id string, filter QueryFilter) ([]Entry, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	rec, err := s.resolveLocked(id)
	if err != nil {
		return nil, err
	}

	windowed := windowLocked(rec, filter)
	if filter.Limit > 0 && len(windowed) > filter.Limit {
		windowed = windowed[:filter.Limit]
	}

	out := make([]Entry, len(windowed))
	copy(out, windowed)
	return out, nil
}

// MetricStats summarizes one metric's samples within a Summary's window:
// how many there were, their min/max/average value, and the most recent
// (value, timestamp) pair.
type MetricStats struct {
	MetricName      string    `json:"metric_name"`
	Count           int       `json:"count"`
	Min             float64   `json:"min"`
	Max             float64   `json:"max"`
	Avg             float64   `json:"avg"`
	LatestValue     float64   `json:"latest_value"`
	LatestTimestamp time.Time `json:"latest_timestamp"`
}

// GPUSummary is the per-metric statistical rollup GET
// /api/v1/gpus/{id}/summary returns for one GPU.
type GPUSummary struct {
	GPU     GPU           `json:"gpu"`
	Metrics []MetricStats `json:"metrics"`
}

// Summary computes per-metric statistics for id over filter's inclusive
// [Start, End] window (optionally restricted to one MetricName; Limit is
// ignored - a summary covers the whole window). Error semantics mirror
// Query: ErrGPUNotFound for an unknown id, ErrAmbiguousGPUID for an id that
// matches more than one GPU's gpu_id.
func (s *MemoryStore) Summary(ctx context.Context, id string, filter QueryFilter) (GPUSummary, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	rec, err := s.resolveLocked(id)
	if err != nil {
		return GPUSummary{}, err
	}

	windowed := windowLocked(rec, filter)
	byMetric := map[string]*MetricStats{}
	order := make([]string, 0, 8)
	for _, e := range windowed {
		st, ok := byMetric[e.MetricName]
		if !ok {
			st = &MetricStats{MetricName: e.MetricName, Min: e.Value, Max: e.Value}
			byMetric[e.MetricName] = st
			order = append(order, e.MetricName)
		}
		st.Count++
		if e.Value < st.Min {
			st.Min = e.Value
		}
		if e.Value > st.Max {
			st.Max = e.Value
		}
		st.Avg += e.Value
		// windowed is ascending by time, so the last entry seen for a metric
		// is its latest sample in the window.
		st.LatestValue = e.Value
		st.LatestTimestamp = e.Timestamp
	}
	sort.Strings(order)

	metrics := make([]MetricStats, 0, len(order))
	for _, name := range order {
		st := *byMetric[name]
		if st.Count > 0 {
			st.Avg /= float64(st.Count)
		}
		metrics = append(metrics, st)
	}

	return GPUSummary{GPU: rec.meta, Metrics: metrics}, nil
}

// Hotspot names the GPU currently reporting the highest latest value for
// one key fleet-wide metric.
type Hotspot struct {
	MetricName string    `json:"metric_name"`
	GPUUUID    string    `json:"gpu_uuid"`
	GPUID      string    `json:"gpu_id"`
	Hostname   string    `json:"hostname"`
	Value      float64   `json:"value"`
	Timestamp  time.Time `json:"timestamp"`
}

// FleetSummary is the fleet-wide overview GET /api/v1/fleet/summary
// returns: inventory totals, breakdowns by hostname/model, and the current
// hotspots (highest latest value) for a handful of key metrics.
type FleetSummary struct {
	TotalGPUs    int            `json:"total_gpus"`
	TotalHosts   int            `json:"total_hosts"`
	TotalSamples int            `json:"total_samples"`
	ByHostname   map[string]int `json:"by_hostname"`
	ByModelName  map[string]int `json:"by_model_name"`
	Hotspots     []Hotspot      `json:"hotspots"`
}

// hotspotMetrics are the key metrics FleetSummary reports hotspots for.
var hotspotMetrics = []string{
	"DCGM_FI_DEV_GPU_TEMP",
	"DCGM_FI_DEV_POWER_USAGE",
	"DCGM_FI_DEV_GPU_UTIL",
}

// FleetSummary returns the fleet-wide overview across every GPU this store
// has ever seen.
func (s *MemoryStore) FleetSummary(ctx context.Context) (FleetSummary, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	fs := FleetSummary{
		ByHostname:  map[string]int{},
		ByModelName: map[string]int{},
	}
	hosts := map[string]struct{}{}
	latest := map[string]Hotspot{} // metric name -> current hotspot

	for _, rec := range s.gpus {
		fs.TotalGPUs++
		fs.TotalSamples += rec.meta.SampleCount
		if rec.meta.Hostname != "" {
			hosts[rec.meta.Hostname] = struct{}{}
			fs.ByHostname[rec.meta.Hostname]++
		}
		if rec.meta.ModelName != "" {
			fs.ByModelName[rec.meta.ModelName]++
		}

		for _, metric := range hotspotMetrics {
			// rec.entries is ascending by time, so scanning from the end
			// finds that metric's latest sample for this GPU in one pass.
			for i := len(rec.entries) - 1; i >= 0; i-- {
				e := rec.entries[i]
				if e.MetricName != metric {
					continue
				}
				cur, ok := latest[metric]
				if !ok || e.Value > cur.Value {
					latest[metric] = Hotspot{
						MetricName: metric,
						GPUUUID:    rec.meta.UUID,
						GPUID:      rec.meta.GPUID,
						Hostname:   rec.meta.Hostname,
						Value:      e.Value,
						Timestamp:  e.Timestamp,
					}
				}
				break
			}
		}
	}
	fs.TotalHosts = len(hosts)

	fs.Hotspots = make([]Hotspot, 0, len(hotspotMetrics))
	for _, metric := range hotspotMetrics {
		if h, ok := latest[metric]; ok {
			fs.Hotspots = append(fs.Hotspots, h)
		}
	}
	sort.Slice(fs.Hotspots, func(i, j int) bool { return fs.Hotspots[i].MetricName < fs.Hotspots[j].MetricName })

	return fs, nil
}

// Page returns up to max retained entries in a stable order (GPU uuid, then
// timestamp), starting after cursor (empty = from the beginning), plus the
// cursor for the next page and whether this was the last one. It is how an
// api standby copies the leader's retained window without one giant
// allocation; entries written or evicted while paging may or may not be
// included - replication replays everything after the snapshot position,
// and Put is idempotent, so that's harmless.
func (s *MemoryStore) Page(cursor string, max int) ([]Entry, string, bool) {
	if max <= 0 {
		max = 5000
	}
	uuid, idx := cursor, 0
	if i := strings.LastIndexByte(cursor, '\x00'); i >= 0 {
		uuid = cursor[:i]
		idx, _ = strconv.Atoi(cursor[i+1:])
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	ids := make([]string, 0, len(s.gpus))
	for id := range s.gpus {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	start := sort.SearchStrings(ids, uuid)
	out := make([]Entry, 0, max)
	for i := start; i < len(ids); i++ {
		entries := s.gpus[ids[i]].entries
		from := 0
		if ids[i] == uuid {
			from = idx
		}
		for j := from; j < len(entries); j++ {
			if len(out) == max {
				return out, ids[i] + "\x00" + strconv.Itoa(j), false
			}
			out = append(out, entries[j])
		}
	}
	return out, "", true
}

// Counts returns how many GPUs and retained entries the store holds (for
// metrics).
func (s *MemoryStore) Counts() (gpus, entries int) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, rec := range s.gpus {
		entries += len(rec.entries)
	}
	return len(s.gpus), entries
}
