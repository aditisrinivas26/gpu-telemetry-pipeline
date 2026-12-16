package mq

import (
	"context"
	"errors"
	"runtime"
	"testing"
	"time"
)

func startTestServer(t *testing.T) (*Server, *Broker) {
	t.Helper()
	broker := NewBroker()
	server, err := Listen("127.0.0.1:0", broker, 4, 16)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() {
		if err := server.Close(); err != nil {
			t.Errorf("server close: %v", err)
		}
	})
	return server, broker
}

func TestRemotePublishFetchAckRoundTrip(t *testing.T) {
	server, _ := startTestServer(t)

	client, err := Dial(server.Addr())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if _, err := client.EnsureTopic(ctx, "telemetry", 2, 8); err != nil {
		t.Fatalf("ensure topic: %v", err)
	}

	partition, _, err := client.Publish(ctx, "telemetry", "gpu-0", []byte("payload"))
	if err != nil {
		t.Fatalf("publish: %v", err)
	}

	consumer := client.NewConsumer("telemetry", partition, "test-consumer")
	msg, err := consumer.Next(ctx)
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if string(msg.Value) != "payload" || msg.Key != "gpu-0" {
		t.Fatalf("unexpected message: %+v", msg)
	}
	if err := consumer.Ack(ctx, msg); err != nil {
		t.Fatalf("ack: %v", err)
	}
}

func TestRemoteFetchTimesOutWhenEmpty(t *testing.T) {
	server, _ := startTestServer(t)

	client, err := Dial(server.Addr())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer client.Close()

	if _, err := client.EnsureTopic(context.Background(), "telemetry", 1, 8); err != nil {
		t.Fatalf("ensure topic: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()

	consumer := client.NewConsumer("telemetry", 0, "test-consumer")
	_, err = consumer.Next(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("want DeadlineExceeded, got %v", err)
	}
}

func TestRemoteNackRedelivers(t *testing.T) {
	server, _ := startTestServer(t)

	client, err := Dial(server.Addr())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if _, err := client.EnsureTopic(ctx, "telemetry", 1, 8); err != nil {
		t.Fatalf("ensure topic: %v", err)
	}
	if _, _, err := client.Publish(ctx, "telemetry", "k", []byte("v")); err != nil {
		t.Fatalf("publish: %v", err)
	}

	consumer := client.NewConsumer("telemetry", 0, "c")
	msg, err := consumer.Next(ctx)
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if err := consumer.Nack(ctx, msg, errors.New("boom")); err != nil {
		t.Fatalf("nack: %v", err)
	}

	redelivered, err := consumer.Next(ctx)
	if err != nil {
		t.Fatalf("fetch after nack: %v", err)
	}
	if string(redelivered.Value) != "v" {
		t.Fatalf("expected redelivery, got %+v", redelivered)
	}
}

// TestServerCloseLeavesNoGoroutines exercises the full lifecycle (listen,
// multiple client connections, in-flight long-poll fetches, then close) and
// checks the goroutine count returns to baseline, guarding against leaks in
// the accept loop or per-connection handlers.
func TestServerCloseLeavesNoGoroutines(t *testing.T) {
	before := runtime.NumGoroutine()

	broker := NewBroker()
	server, err := Listen("127.0.0.1:0", broker, 2, 8)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	if _, err := broker.CreateTopic("telemetry", 2, 8); err != nil {
		t.Fatalf("create topic: %v", err)
	}

	clients := make([]*Client, 0, 3)
	for i := 0; i < 3; i++ {
		c, err := Dial(server.Addr())
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		clients = append(clients, c)
	}

	// Kick off a long-poll fetch on each client that will still be
	// in-flight when Close is called, to prove Close doesn't just wait for
	// connections to go idle.
	done := make(chan struct{}, len(clients))
	for _, c := range clients {
		consumer := c.NewConsumer("telemetry", 0, "leak-test")
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, _ = consumer.Next(ctx)
			done <- struct{}{}
		}()
	}
	time.Sleep(50 * time.Millisecond)

	if err := server.Close(); err != nil {
		t.Fatalf("server close: %v", err)
	}
	for _, c := range clients {
		_ = c.Close()
	}
	for range clients {
		<-done
	}

	deadline := time.Now().Add(2 * time.Second)
	for {
		after := runtime.NumGoroutine()
		if after <= before {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("goroutine leak: before=%d after=%d", before, after)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
