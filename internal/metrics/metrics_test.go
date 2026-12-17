package metrics

import (
	"bytes"
	"strings"
	"sync"
	"testing"
)

func TestExposition(t *testing.T) {
	r := New()
	c := r.NewCounter("x_total", "things", "kind")
	g := r.NewGauge("y", "level")
	h := r.NewHistogram("z_seconds", "latency", []float64{0.1, 1}, "op")
	r.NewGaugeFunc("leader", "is leader", func() float64 { return 1 })
	if r.NewCounter("x_total", "dup", "kind").f != c.f {
		t.Fatal("re-registering should return the existing family")
	}
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); c.Inc("a"); h.Observe(0.5, "put") }()
	}
	wg.Wait()
	c.Add(-5, "a") // ignored
	g.Set(3.5)
	var buf bytes.Buffer
	r.Write(&buf)
	out := buf.String()
	for _, want := range []string{
		"# TYPE x_total counter", `x_total{kind="a"} 50`,
		"# TYPE y gauge", "y 3.5",
		`z_seconds_bucket{op="put",le="0.1"} 0`, `z_seconds_bucket{op="put",le="1"} 50`,
		`z_seconds_bucket{op="put",le="+Inf"} 50`, `z_seconds_sum{op="put"} 25`, `z_seconds_count{op="put"} 50`,
		"leader 1",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in\n%s", want, out)
		}
	}
	defer func() {
		if recover() == nil {
			t.Error("wrong label count should panic")
		}
	}()
	c.Inc()
}

func TestCounterFunc(t *testing.T) {
	r := New()
	n := 0.0
	r.NewCounterFunc("events_total", "events", func() float64 { n++; return n })
	var buf bytes.Buffer
	r.Write(&buf)
	if !strings.Contains(buf.String(), "# TYPE events_total counter\nevents_total 1\n") {
		t.Fatalf("got %s", buf.String())
	}
}
