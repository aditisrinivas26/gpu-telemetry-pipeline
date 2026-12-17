package main

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"gputelemetry/internal/mq"
)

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
