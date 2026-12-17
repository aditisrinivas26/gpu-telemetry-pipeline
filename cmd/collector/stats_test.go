package main

import (
	"bytes"
	"strings"
	"testing"

	"gputelemetry/internal/mq"
)

func TestSumStats(t *testing.T) {
	got := sumStats([]mq.Stats{{Buffered: 1, Capacity: 4, Published: 10, Acked: 3}, {Buffered: 2, Capacity: 4, Published: 5, Nacked: 1, Dropped: 1}})
	if got.Buffered != 3 || got.Capacity != 8 || got.Published != 15 || got.Acked != 3 || got.Nacked != 1 || got.Dropped != 1 || got.Partition != -1 {
		t.Fatalf("sumStats = %+v", got)
	}
}

func TestWritePrometheus(t *testing.T) {
	var buf bytes.Buffer
	writePrometheus(&buf, "gpu-telemetry", []mq.Stats{{Partition: 0, Buffered: 7, Capacity: 256, Published: 100}, {Partition: 1}}, true)
	out := buf.String()
	for _, want := range []string{
		"# TYPE gpu_telemetry_mq_buffered_messages gauge",
		`gpu_telemetry_mq_buffered_messages{topic="gpu-telemetry",partition="0"} 7`,
		`gpu_telemetry_mq_published_total{topic="gpu-telemetry",partition="0"} 100`,
		`gpu_telemetry_mq_acked_total{topic="gpu-telemetry",partition="1"} 0`,
		"gpu_telemetry_mq_draining 1",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in:\n%s", want, out)
		}
	}
	// Every non-comment line is "name{labels} value" or "name value".
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		if strings.HasPrefix(line, "#") {
			continue
		}
		if len(strings.Fields(line)) != 2 {
			t.Errorf("malformed exposition line %q", line)
		}
	}
}
