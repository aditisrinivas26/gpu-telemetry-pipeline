// Package metrics is a minimal, stdlib-only Prometheus registry: counters,
// gauges (set or computed on scrape) and fixed-bucket histograms, with
// labels, rendered in the text exposition format (version 0.0.4). It
// exists so every component can expose /metrics without a client library
// dependency.
package metrics

import (
	"fmt"
	"io"
	"math"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
)

// Registry holds metric families.
type Registry struct {
	mu       sync.Mutex
	families []*family
	byName   map[string]*family
}

// New returns an empty registry.
func New() *Registry { return &Registry{byName: map[string]*family{}} }

type kind string

const (
	counterKind   kind = "counter"
	gaugeKind     kind = "gauge"
	histogramKind kind = "histogram"
)

type family struct {
	name, help string
	kind       kind
	labels     []string
	buckets    []float64
	mu         sync.Mutex
	series     map[string]*series
	fn         func() float64 // unlabeled computed gauge
}

type series struct {
	labelValues []string
	val         atomic.Uint64 // float64 bits
	counts      []atomic.Uint64
	sum         atomic.Uint64
	count       atomic.Uint64
}

func (r *Registry) add(f *family) *family {
	r.mu.Lock()
	defer r.mu.Unlock()
	if existing, ok := r.byName[f.name]; ok {
		return existing
	}
	f.series = map[string]*series{}
	r.byName[f.name] = f
	r.families = append(r.families, f)
	return f
}

func (f *family) get(values []string) *series {
	if len(values) != len(f.labels) {
		panic(fmt.Sprintf("metrics: %s wants %d label values, got %d", f.name, len(f.labels), len(values)))
	}
	key := strings.Join(values, "\x00")
	f.mu.Lock()
	defer f.mu.Unlock()
	s, ok := f.series[key]
	if !ok {
		s = &series{labelValues: append([]string(nil), values...)}
		if f.kind == histogramKind {
			s.counts = make([]atomic.Uint64, len(f.buckets))
		}
		f.series[key] = s
	}
	return s
}

func addFloat(a *atomic.Uint64, d float64) {
	for {
		old := a.Load()
		if a.CompareAndSwap(old, math.Float64bits(math.Float64frombits(old)+d)) {
			return
		}
	}
}

// Counter is a monotonically increasing labeled metric.
type Counter struct{ f *family }

// NewCounter registers a counter.
func (r *Registry) NewCounter(name, help string, labels ...string) *Counter {
	return &Counter{r.add(&family{name: name, help: help, kind: counterKind, labels: labels})}
}

// Add increases the counter for the label values by d (d < 0 is ignored).
func (c *Counter) Add(d float64, labelValues ...string) {
	if d > 0 {
		addFloat(&c.f.get(labelValues).val, d)
	}
}

// Inc adds 1.
func (c *Counter) Inc(labelValues ...string) { c.Add(1, labelValues...) }

// Gauge is a labeled value that can go up and down.
type Gauge struct{ f *family }

// NewGauge registers a gauge.
func (r *Registry) NewGauge(name, help string, labels ...string) *Gauge {
	return &Gauge{r.add(&family{name: name, help: help, kind: gaugeKind, labels: labels})}
}

// Set sets the gauge for the label values.
func (g *Gauge) Set(v float64, labelValues ...string) {
	g.f.get(labelValues).val.Store(math.Float64bits(v))
}

// NewGaugeFunc registers an unlabeled gauge computed at scrape time.
func (r *Registry) NewGaugeFunc(name, help string, fn func() float64) {
	r.add(&family{name: name, help: help, kind: gaugeKind, fn: fn})
}

// NewCounterFunc registers an unlabeled counter whose value (monotonic, e.g.
// an atomic total kept elsewhere) is read at scrape time.
func (r *Registry) NewCounterFunc(name, help string, fn func() float64) {
	r.add(&family{name: name, help: help, kind: counterKind, fn: fn})
}

// Histogram observes values into fixed buckets.
type Histogram struct{ f *family }

// DefaultLatencyBuckets suit request/RPC/batch latencies in seconds.
var DefaultLatencyBuckets = []float64{0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

// NewHistogram registers a histogram with ascending upper bounds.
func (r *Registry) NewHistogram(name, help string, buckets []float64, labels ...string) *Histogram {
	b := append([]float64(nil), buckets...)
	sort.Float64s(b)
	return &Histogram{r.add(&family{name: name, help: help, kind: histogramKind, labels: labels, buckets: b})}
}

// Observe records v.
func (h *Histogram) Observe(v float64, labelValues ...string) {
	s := h.f.get(labelValues)
	for i, ub := range h.f.buckets {
		if v <= ub {
			s.counts[i].Add(1)
		}
	}
	s.count.Add(1)
	addFloat(&s.sum, v)
}

func fmtLabels(names, values []string, extra ...string) string {
	if len(names) == 0 && len(extra) == 0 {
		return ""
	}
	parts := make([]string, 0, len(names)+1)
	for i, n := range names {
		parts = append(parts, fmt.Sprintf("%s=%q", n, values[i]))
	}
	parts = append(parts, extra...)
	return "{" + strings.Join(parts, ",") + "}"
}

func fmtFloat(v float64) string {
	if math.IsInf(v, 1) {
		return "+Inf"
	}
	return fmt.Sprintf("%g", v)
}

// Write renders every family in text exposition format.
func (r *Registry) Write(w io.Writer) {
	r.mu.Lock()
	fams := append([]*family(nil), r.families...)
	r.mu.Unlock()
	for _, f := range fams {
		fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s %s\n", f.name, f.help, f.name, f.kind)
		if f.fn != nil {
			fmt.Fprintf(w, "%s %s\n", f.name, fmtFloat(f.fn()))
			continue
		}
		f.mu.Lock()
		keys := make([]string, 0, len(f.series))
		for k := range f.series {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			s := f.series[k]
			switch f.kind {
			case histogramKind:
				for i, ub := range f.buckets {
					fmt.Fprintf(w, "%s_bucket%s %d\n", f.name, fmtLabels(f.labels, s.labelValues, fmt.Sprintf("le=%q", fmtFloat(ub))), s.counts[i].Load())
				}
				fmt.Fprintf(w, "%s_bucket%s %d\n", f.name, fmtLabels(f.labels, s.labelValues, `le="+Inf"`), s.count.Load())
				fmt.Fprintf(w, "%s_sum%s %s\n", f.name, fmtLabels(f.labels, s.labelValues), fmtFloat(math.Float64frombits(s.sum.Load())))
				fmt.Fprintf(w, "%s_count%s %d\n", f.name, fmtLabels(f.labels, s.labelValues), s.count.Load())
			default:
				fmt.Fprintf(w, "%s%s %s\n", f.name, fmtLabels(f.labels, s.labelValues), fmtFloat(math.Float64frombits(s.val.Load())))
			}
		}
		f.mu.Unlock()
	}
}

// Handler serves the registry (plus any extra writers, e.g. per-partition
// queue stats) at /metrics.
func (r *Registry) Handler(extra ...func(io.Writer)) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		r.Write(w)
		for _, e := range extra {
			e(w)
		}
	}
}
