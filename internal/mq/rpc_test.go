package mq

import (
	"context"
	"errors"
	"net"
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
	// The broker owns background goroutines (one visibility-timeout reaper
	// per topic, one group coordinator); closing it must join them too.
	_ = broker.Close()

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

// TestCloseDoesNotDeadlockOnLateIncomingConnection is the regression test
// for a real deadlock found while hardening cmd/streamer/cmd/collector's
// broker-dial retry logic (see docs/K8S_E2E_REPORT.md): acceptLoop
// registers an accepted connection in s.conns *after* Accept() returns,
// but Close() only closes whatever it finds in s.conns at the single
// moment it takes connMu, then never looks again. A connection whose
// TCP handshake completes (so the client's Dial already returns
// successfully) right around when Close() runs can have its
// registration land just after Close()'s one-pass closing loop already
// ran - leaking that connection's ServeConn goroutine and hanging
// Close()'s WaitGroup.Wait forever, since nothing will ever close that
// connection or send it another request. This reproduced reliably
// before the fix (acceptLoop re-checking s.closed right after
// registering, so it self-closes a connection it registered too late
// for Close() to have seen).
func TestCloseDoesNotDeadlockOnLateIncomingConnection(t *testing.T) {
	addrCh := make(chan string, 1)
	serverCh := make(chan *Server, 1)
	go func() {
		broker := NewBroker()
		if _, err := broker.CreateTopic("t", 1, 4); err != nil {
			close(serverCh)
			return
		}
		probe, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			close(serverCh)
			return
		}
		addr := probe.Addr().String()
		probe.Close() // nothing is listening on addr yet
		addrCh <- addr

		time.Sleep(150 * time.Millisecond) // simulate the broker starting late
		server, err := Listen(addr, broker, 1, 4)
		if err != nil {
			close(serverCh)
			return
		}
		serverCh <- server
	}()

	addr := <-addrCh
	var client *Client
	var err error
	for i := 0; i < 50; i++ {
		if client, err = Dial(addr); err == nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("never connected to the broker: %v", err)
	}
	defer client.Close()

	server := <-serverCh
	if server == nil {
		t.Fatal("background Listen failed")
	}

	done := make(chan struct{})
	go func() {
		_ = server.Close()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Server.Close() deadlocked on a connection accepted concurrently with Close()")
	}
}

// TestIsConnectionLostDetectsServerSideClose is the regression test for
// the cmd/streamer/cmd/collector reconnect logic: once the server a
// Client is dialed to goes away, every subsequent call on that Client -
// not just the one in flight at the moment of closure - must report
// IsConnectionLost so the caller knows to dial a fresh Client rather than
// keep retrying calls that can only ever fail the same way again.
func TestIsConnectionLostDetectsServerSideClose(t *testing.T) {
	broker := NewBroker()
	server, err := Listen("127.0.0.1:0", broker, 1, 4)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	if _, err := broker.CreateTopic("t", 1, 4); err != nil {
		t.Fatalf("create topic: %v", err)
	}

	client, err := Dial(server.Addr())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer client.Close()

	if err := server.Close(); err != nil {
		t.Fatalf("server close: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, _, err := client.Publish(ctx, "t", "k", []byte("v")); err == nil {
		t.Fatal("want an error publishing on a Client whose server has closed")
	} else if !IsConnectionLost(err) {
		t.Fatalf("want IsConnectionLost(err) to be true, got err=%v", err)
	}

	// A second call must report the same thing - the Client doesn't
	// recover or flip back to looking healthy on its own.
	if _, _, err := client.Publish(ctx, "t", "k", []byte("v")); err == nil || !IsConnectionLost(err) {
		t.Fatalf("want a second call to also report IsConnectionLost, got err=%v", err)
	}
}

// TestIsConnectionLostFalseForOrdinaryErrors confirms IsConnectionLost
// doesn't fire for ordinary, still-connected failures (a cancelled ctx),
// so callers don't mistake a routine timeout for a dead connection and
// reconnect unnecessarily.
func TestIsConnectionLostFalseForOrdinaryErrors(t *testing.T) {
	broker := NewBroker()
	server, err := Listen("127.0.0.1:0", broker, 1, 4)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer server.Close()
	if _, err := broker.CreateTopic("t", 1, 4); err != nil {
		t.Fatalf("create topic: %v", err)
	}

	client, err := Dial(server.Addr())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	consumer := client.NewConsumer("t", 0, "c")
	_, err = consumer.Next(ctx) // empty partition: times out, connection stays healthy
	if err == nil {
		t.Fatal("want a timeout error from an empty partition")
	}
	if IsConnectionLost(err) {
		t.Fatalf("want IsConnectionLost to be false for a routine fetch timeout, got err=%v", err)
	}
}

// TestEnsureTopicReportsConnectionLoss is the precondition test for
// cmd/collector's runCollector: if the broker connection dies between a
// successful dialBrokerWithRetry and the EnsureTopic call that follows it
// (or mid-call), EnsureTopic must fail in a way IsConnectionLost
// recognizes, so runCollector can reconnect instead of calling
// log.Fatalf and crashing the whole process over what a moment later
// would resolve on its own. EnsureTopic goes through the same call()
// plumbing as Publish/Next (already covered by
// TestIsConnectionLostDetectsServerSideClose), but this is the exact
// call site the fix depends on, so it's asserted directly here too.
func TestEnsureTopicReportsConnectionLoss(t *testing.T) {
	broker := NewBroker()
	server, err := Listen("127.0.0.1:0", broker, 1, 4)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	client, err := Dial(server.Addr())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer client.Close()

	if err := server.Close(); err != nil {
		t.Fatalf("server close: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := client.EnsureTopic(ctx, "t", 1, 4); err == nil {
		t.Fatal("want an error ensuring a topic on a Client whose server has closed")
	} else if !IsConnectionLost(err) {
		t.Fatalf("want IsConnectionLost(err) to be true, got err=%v", err)
	} else if ctx.Err() != nil {
		t.Fatalf("want ctx to still be live (the server close, not ctx, caused this failure), got ctx.Err()=%v", ctx.Err())
	}
}
