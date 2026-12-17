package logging

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestProgressLogsOnIntervalAndStops(t *testing.T) {
	var mu sync.Mutex
	var buf bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&lockedWriter{mu: &mu, w: &buf}, nil))

	var calls atomic.Int64
	p := StartProgress(log, 10*time.Millisecond, "progress", func(elapsed time.Duration) []any {
		calls.Add(1)
		return []any{"rate", Rate(100, elapsed)}
	})
	deadline := time.Now().Add(2 * time.Second)
	for calls.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	p.Stop()
	p.Stop() // idempotent
	n := calls.Load()
	time.Sleep(30 * time.Millisecond)
	if calls.Load() != n {
		t.Fatal("progress kept logging after Stop")
	}
	if n < 2 {
		t.Fatalf("expected >= 2 progress lines, got %d", n)
	}
	mu.Lock()
	defer mu.Unlock()
	if !strings.Contains(buf.String(), `"msg":"progress"`) {
		t.Fatalf("missing progress line: %s", buf.String())
	}

	// interval <= 0 disables it; Stop must still be safe.
	StartProgress(log, 0, "never", func(time.Duration) []any { t.Error("called"); return nil }).Stop()
	if Rate(10, 0) != 0 || Rate(10, time.Second) != 10 {
		t.Fatal("Rate wrong")
	}
}

type lockedWriter struct {
	mu *sync.Mutex
	w  *bytes.Buffer
}

func (l *lockedWriter) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Write(p)
}

func TestParseLevel(t *testing.T) {
	cases := []struct {
		in      string
		want    slog.Level
		wantErr bool
	}{
		{"", slog.LevelInfo, false},
		{"info", slog.LevelInfo, false},
		{"INFO", slog.LevelInfo, false},
		{" debug ", slog.LevelDebug, false},
		{"warn", slog.LevelWarn, false},
		{"warning", slog.LevelWarn, false},
		{"error", slog.LevelError, false},
		{"trace", slog.LevelInfo, true},
	}
	for _, c := range cases {
		got, err := ParseLevel(c.in)
		if (err != nil) != c.wantErr {
			t.Errorf("ParseLevel(%q) err = %v, wantErr %v", c.in, err, c.wantErr)
		}
		if got != c.want {
			t.Errorf("ParseLevel(%q) = %v, want %v", c.in, got, c.want)
		}
	}
}

// TestNewFiltersBelowLevel is the property production depends on: at the
// default INFO level, per-message DEBUG lines are not emitted at all.
func TestNewFiltersBelowLevel(t *testing.T) {
	var buf bytes.Buffer
	log := New(&buf, slog.LevelInfo)
	log.Debug("per-message detail", "offset", 1)
	log.Info("lifecycle event")

	out := buf.String()
	if strings.Contains(out, "per-message detail") {
		t.Fatalf("debug line emitted at info level: %s", out)
	}
	if !strings.Contains(out, `"msg":"lifecycle event"`) {
		t.Fatalf("info line missing or not JSON: %s", out)
	}
	if log.Enabled(context.Background(), slog.LevelDebug) {
		t.Fatal("Enabled(debug) should be false at info level")
	}

	buf.Reset()
	dbg := New(&buf, slog.LevelDebug)
	dbg.Debug("per-message detail")
	if !strings.Contains(buf.String(), "per-message detail") {
		t.Fatalf("debug line missing at debug level: %s", buf.String())
	}
}
