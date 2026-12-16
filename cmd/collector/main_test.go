package main

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"gputelemetry/internal/mq"
	"gputelemetry/internal/store"
	"gputelemetry/internal/telemetry"
)

type fakeWriter struct {
	mu      sync.Mutex
	entries []store.Entry
}

func (f *fakeWriter) Put(ctx context.Context, e store.Entry) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.entries = append(f.entries, e)
	return nil
}

func (f *fakeWriter) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.entries)
}

func TestValidateShardCount(t *testing.T) {
	cases := []struct {
		shardCount int
		wantErr    bool
	}{
		{0, true},
		{-1, true},
		{11, true},
		{1, false},
		{10, false},
		{5, false},
	}
	for _, c := range cases {
		err := validateShardCount(c.shardCount)
		if c.wantErr && err == nil {
			t.Errorf("shard-count=%d: want error, got none", c.shardCount)
		}
		if !c.wantErr && err != nil {
			t.Errorf("shard-count=%d: unexpected error: %v", c.shardCount, err)
		}
	}
}

func TestValidateRole(t *testing.T) {
	for _, role := range []string{"broker", "collector"} {
		if err := validateRole(role); err != nil {
			t.Errorf("role=%q: unexpected error: %v", role, err)
		}
	}
	for _, role := range []string{"", "producer", "BROKER"} {
		if err := validateRole(role); err == nil {
			t.Errorf("role=%q: want error, got none", role)
		}
	}
}

func validRow(uuid string) telemetry.Row {
	return telemetry.Row{
		Timestamp:  time.Now().UTC().Format(time.RFC3339),
		MetricName: "DCGM_FI_DEV_GPU_UTIL",
		GPUID:      "0",
		Device:     "nvidia0",
		UUID:       uuid,
		ModelName:  "NVIDIA H100",
		Hostname:   "host-a",
		Value:      "42",
	}
}

// TestConsumePartitionDropsMalformedWithoutRedelivery is the regression
// test for the Ack/Nack livelock bug: a row that fails to parse (here, a
// missing UUID) must be permanently dropped (Acked, counted as malformed),
// not redelivered. Before the fix, consumePartition Nacked malformed rows,
// which best-effort-requeued them straight back onto the (now-empty)
// partition buffer - the same message would be refetched and fail
// identically forever.
func TestConsumePartitionDropsMalformedWithoutRedelivery(t *testing.T) {
	broker := mq.NewBroker()
	server, err := mq.Listen("127.0.0.1:0", broker, 1, 8)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer server.Close()

	producer, err := mq.Dial(server.Addr())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer producer.Close()

	ctx := context.Background()
	if _, err := producer.EnsureTopic(ctx, "t", 1, 8); err != nil {
		t.Fatalf("ensure topic: %v", err)
	}

	malformed := validRow("") // missing UUID -> store.ParseEntry rejects it
	malformedData, err := malformed.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := producer.Publish(ctx, "t", "bad", malformedData); err != nil {
		t.Fatalf("publish malformed: %v", err)
	}

	good := validRow("gpu-ok")
	goodData, err := good.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := producer.Publish(ctx, "t", "good", goodData); err != nil {
		t.Fatalf("publish good: %v", err)
	}

	consumerClient, err := mq.Dial(server.Addr())
	if err != nil {
		t.Fatalf("dial consumer: %v", err)
	}
	defer consumerClient.Close()
	consumer := consumerClient.NewConsumer("t", 0, "test-collector-p0")

	writer := &fakeWriter{}
	var mu sync.Mutex
	var processed, malformedCount, writeErrors int64

	drainCtx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	consumePartition(drainCtx, consumer, writer, "test-collector", &mu, &processed, &malformedCount, &writeErrors)

	if malformedCount != 1 {
		t.Fatalf("want 1 malformed row counted, got %d", malformedCount)
	}
	if processed != 1 || writer.count() != 1 {
		t.Fatalf("want exactly 1 valid row processed, got processed=%d written=%d", processed, writer.count())
	}

	// The critical assertion: the malformed message must not come back.
	// With the bug, it would already have been redelivered (and re-failed)
	// many times during the 2s drain above; this just double-checks the
	// partition is empty, not stuck replaying it.
	shortCtx, shortCancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer shortCancel()
	if _, err := consumer.Next(shortCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("want no further messages (partition should be drained, not looping on the malformed one), got err=%v", err)
	}
}
