package logging

import (
	"log/slog"
	"sync"
	"time"
)

// Progress logs one INFO summary line every interval, built from fields()
// at each tick. It replaces "log every Nth message" counters: a count-based
// cadence is silent at a low rate (every 500 rows at 1 row/s is one line
// per ~8 minutes) and floods at a high one (every 500 at 1M msg/s is 2,000
// lines/s), while a fixed time interval produces a bounded, predictable
// log volume at any throughput - and lets each line carry a rate.
//
// interval <= 0 disables it (Stop is still safe to call).
type Progress struct {
	stop chan struct{}
	wg   sync.WaitGroup
}

// StartProgress begins periodic progress logging. fields is called from the
// progress goroutine, so it must only read concurrency-safe state (atomics,
// or values guarded by the caller's own lock).
func StartProgress(log *slog.Logger, interval time.Duration, msg string, fields func(elapsed time.Duration) []any) *Progress {
	p := &Progress{stop: make(chan struct{})}
	if interval <= 0 {
		return p
	}
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		last := time.Now()
		for {
			select {
			case <-p.stop:
				return
			case now := <-ticker.C:
				log.Info(msg, fields(now.Sub(last))...)
				last = now
			}
		}
	}()
	return p
}

// Stop ends periodic logging and waits for the goroutine to exit. Safe to
// call more than once.
func (p *Progress) Stop() {
	if p == nil {
		return
	}
	select {
	case <-p.stop:
	default:
		close(p.stop)
	}
	p.wg.Wait()
}

// Rate returns delta/elapsed in events per second, 0 for a zero elapsed.
func Rate(delta int64, elapsed time.Duration) float64 {
	if elapsed <= 0 {
		return 0
	}
	return float64(delta) / elapsed.Seconds()
}
