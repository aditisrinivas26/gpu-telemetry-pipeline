package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"gputelemetry/internal/mq"
	"gputelemetry/internal/store"
	"gputelemetry/internal/telemetry"
)

// discardLogger is a *slog.Logger that writes nowhere, for tests that
// don't care about log output and just need a non-nil *slog.Logger.
func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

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

// TestDialBrokerWithRetrySucceedsOnceBrokerComesUp is the regression test
// for the cold-start crash-loop found during a real Kubernetes deployment
// (docs/K8S_E2E_REPORT.md): on a fresh rollout, streamer/collector pods
// can start before the broker's listener is up. dialBrokerWithRetry must
// keep retrying (not fail fast) until the broker becomes reachable.
func TestDialBrokerWithRetrySucceedsOnceBrokerComesUp(t *testing.T) {
	probe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := probe.Addr().String()
	probe.Close() // nothing is listening on addr yet

	broker := mq.NewBroker()
	if _, err := broker.CreateTopic("t", 1, 4); err != nil {
		t.Fatal(err)
	}

	serverCh := make(chan *mq.Server, 1)
	go func() {
		time.Sleep(150 * time.Millisecond) // simulate the broker starting late
		server, err := mq.Listen(addr, broker, 1, 4)
		if err != nil {
			close(serverCh)
			return
		}
		serverCh <- server
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	client, err := dialBrokerWithRetry(ctx, addr, "test", nil)
	if err != nil {
		t.Fatalf("want eventual success once the broker starts listening, got %v", err)
	}
	defer client.Close()

	server := <-serverCh
	if server == nil {
		t.Fatal("background mq.Listen failed")
	}
	defer server.Close()
}

// TestDialBrokerWithRetryStopsOnContextCancellation confirms that a
// cancelled ctx (e.g. SIGTERM arriving while still waiting for the broker)
// interrupts the retry loop promptly instead of retrying forever.
func TestDialBrokerWithRetryStopsOnContextCancellation(t *testing.T) {
	probe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := probe.Addr().String()
	probe.Close() // nothing ever listens here in this test

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	start := time.Now()
	client, err := dialBrokerWithRetry(ctx, addr, "test", nil)
	elapsed := time.Since(start)

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("want context.DeadlineExceeded, got %v", err)
	}
	// runCollector's reconnect loop never closes the client it gets back
	// from a failed reconnect attempt specifically because it's expected
	// to be nil here (see cmd/streamer's equivalent check, where that
	// assumption not holding was a real, live-reproduced nil-pointer
	// panic before this test existed).
	if client != nil {
		t.Fatalf("want a nil client on failed dial, got %v", client)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("dialBrokerWithRetry took too long to notice context cancellation: %v", elapsed)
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
	consumePartition(drainCtx, consumer, writer, discardLogger(), nil, &mu, &processed, &malformedCount, &writeErrors)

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

// TestConsumePartitionReturnsOnConnectionLoss is the regression test for
// the busy-loop found live on a real Kubernetes cluster (see
// docs/K8S_E2E_REPORT_2.md): once a broker connection dies, every
// subsequent consumer.Next fails identically and instantly with
// mq.IsConnectionLost(err) == true, so a collector that just logs and
// retries spins as fast as the CPU allows (283,662 log lines observed in
// a 5-second window). consumePartition must instead return that error
// promptly so runCollector's outer loop can reconnect, rather than
// looping on it itself.
func TestConsumePartitionReturnsOnConnectionLoss(t *testing.T) {
	broker := mq.NewBroker()
	server, err := mq.Listen("127.0.0.1:0", broker, 1, 8)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	if _, err := broker.CreateTopic("t", 1, 8); err != nil {
		t.Fatalf("create topic: %v", err)
	}

	consumerClient, err := mq.Dial(server.Addr())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer consumerClient.Close()
	consumer := consumerClient.NewConsumer("t", 0, "test-collector-p0")

	if err := server.Close(); err != nil {
		t.Fatalf("server close: %v", err)
	}

	writer := &fakeWriter{}
	var mu sync.Mutex
	var processed, malformedCount, writeErrors int64

	done := make(chan error, 1)
	go func() {
		done <- consumePartition(context.Background(), consumer, writer, discardLogger(), nil, &mu, &processed, &malformedCount, &writeErrors)
	}()

	select {
	case err := <-done:
		if err == nil || !mq.IsConnectionLost(err) {
			t.Fatalf("want consumePartition to return a connection-lost error, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("consumePartition did not return promptly after the connection died - it would spin forever instead")
	}
}
