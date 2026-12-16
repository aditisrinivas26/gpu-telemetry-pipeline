// Command collector consumes GPU telemetry from the custom message queue,
// parses and validates it, and forwards valid entries to cmd/api's store.
// It doubles as the message queue's broker: run one instance with
// --role=broker to host the shared queue, and up to 10 instances with
// --role=collector (the default) to consume it, each owning a static slice
// of partitions picked via --shard-index/--shard-count.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"gputelemetry/internal/healthz"
	"gputelemetry/internal/mq"
	"gputelemetry/internal/store"
	"gputelemetry/internal/telemetry"
)

func main() {
	var (
		role        = flag.String("role", "collector", `either "broker" (host the shared queue) or "collector" (consume it)`)
		listenAddr  = flag.String("listen-addr", ":9090", "address to listen on when --role=broker")
		brokerAddr  = flag.String("broker-addr", "localhost:9090", "broker address to connect to when --role=collector")
		topic       = flag.String("topic", "gpu-telemetry", "mq topic name")
		partitions  = flag.Int("partitions", mq.DefaultPartitions, "number of partitions for the topic (broker authoritative; max 10 collector shards make sense of this)")
		bufferSize  = flag.Int("buffer-size", mq.DefaultBufferSize, "per-partition bounded buffer size")
		shardIndex  = flag.Int("shard-index", 0, "this collector instance's shard index [0, shard-count)")
		shardCount  = flag.Int("shard-count", 1, "total number of collector instances sharing the topic (max 10)")
		apiAddr     = flag.String("api-addr", "http://localhost:8080", "cmd/api base URL entries are forwarded to")
		collectorID = flag.String("collector-id", "", "identifier for this collector instance (defaults to hostname)")
		healthAddr  = flag.String("health-addr", "", "if set, serve GET /healthz (readiness) and GET /livez (liveness) on this address")
	)
	flag.Parse()

	// A JSON handler, not the default text one: structured fields (role,
	// collector_id, partition, err, ...) are what make logs queryable at
	// real scale (by the exact field that matters) rather than grepped by
	// substring, which is all a plain log.Printf message supports.
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))

	if *collectorID == "" {
		host, _ := os.Hostname()
		*collectorID = host
	}

	health, err := healthz.Start(*healthAddr)
	if err != nil {
		slog.Error("start health server failed", "health_addr", *healthAddr, "err", err)
		os.Exit(1)
	}
	defer health.Close()

	switch *role {
	case "broker":
		runBroker(*listenAddr, *topic, *partitions, *bufferSize, health)
	case "collector":
		if err := validateShardCount(*shardCount); err != nil {
			slog.Error("invalid --shard-count", "err", err)
			os.Exit(1)
		}
		runCollector(*collectorID, *brokerAddr, *topic, *partitions, *bufferSize, *shardIndex, *shardCount, *apiAddr, health)
	default:
		slog.Error("invalid --role", "err", validateRole(*role))
		os.Exit(1)
	}
}

// validateShardCount enforces the documented range for --shard-count: at
// least 1 (a single collector owns every partition) and at most 10 (the
// project's maximum supported collector replica count).
func validateShardCount(shardCount int) error {
	if shardCount < 1 || shardCount > 10 {
		return fmt.Errorf("shard-count must be between 1 and 10, got %d", shardCount)
	}
	return nil
}

// validateRole returns a descriptive error for any --role value other than
// "broker" or "collector", or nil if role is one of those two.
func validateRole(role string) error {
	switch role {
	case "broker", "collector":
		return nil
	default:
		return fmt.Errorf("unknown --role %q (want \"broker\" or \"collector\")", role)
	}
}

// dialBrokerWithRetry connects to the broker at addr, retrying with capped
// exponential backoff while ctx is not yet done. On a fresh Kubernetes
// rollout (or any cold multi-process start) there's no guarantee the
// broker's listener is already up when this process starts; failing fast
// on the first attempt (the original behavior) meant every collector pod
// crash-looped until Kubernetes' own restart backoff happened to retry
// after the broker became ready. Retrying here instead costs nothing once
// the broker is already listening (the first attempt still succeeds
// immediately) and avoids the crash-loop entirely otherwise; ctx
// cancellation (SIGINT/SIGTERM) still interrupts the wait right away.
func dialBrokerWithRetry(ctx context.Context, addr, label string, health *healthz.Server) (*mq.Client, error) {
	const (
		initialBackoff = 200 * time.Millisecond
		maxBackoff     = 5 * time.Second
	)
	backoff := initialBackoff
	attempt := 0
	for {
		client, err := mq.Dial(addr)
		if err == nil {
			return client, nil
		}
		attempt++
		// Retrying is forward progress, not a hang: a waiting-out-an-outage
		// process must keep /livez healthy even while /healthz correctly
		// reports not-ready, or a liveness probe watching the wrong signal
		// would kill it mid-retry (see internal/healthz's DefaultLivenessWindow
		// doc comment).
		health.Beat()
		slog.Warn("connect to broker failed, retrying", "component", label, "broker_addr", addr, "attempt", attempt, "retry_in", backoff, "err", err)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(backoff):
		}
		backoff *= 2
		if backoff > maxBackoff {
			backoff = maxBackoff
		}
	}
}

func runBroker(listenAddr, topic string, partitions, bufferSize int, health *healthz.Server) {
	broker := mq.NewBroker()
	topicHandle, err := broker.CreateTopic(topic, partitions, bufferSize)
	if err != nil {
		slog.Error("create topic failed", "topic", topic, "err", err)
		os.Exit(1)
	}

	server, err := mq.Listen(listenAddr, broker, partitions, bufferSize)
	if err != nil {
		slog.Error("listen failed", "listen_addr", listenAddr, "err", err)
		os.Exit(1)
	}
	slog.Info("broker listening", "addr", server.Addr(), "topic", topic, "partitions", partitions)
	health.SetReady(true)
	// Surfaces internal/mq's per-partition counters (buffered/capacity/
	// delivered/acked/nacked/dropped), built for exactly this but never
	// previously wired to anything an operator could see.
	health.Handle("GET /stats", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(topicHandle.Stats())
	})
	// The broker is a reactive server (accept + serve RPCs), not a loop
	// over rows/messages like cmd/streamer/cmd/collector, so there's no
	// single natural per-iteration call site for Beat(); a ticker still
	// catches the liveness probe's actual purpose (the Go runtime itself
	// wedging solid) since that would stop this ticker goroutine firing
	// too. See internal/healthz.StartSelfBeat's doc comment.
	health.StartSelfBeat(healthz.DefaultLivenessWindow / 3)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	<-ctx.Done()

	slog.Info("broker shutting down")
	health.SetReady(false)
	if err := server.Close(); err != nil {
		slog.Warn("broker close failed", "err", err)
	}
	_ = broker.Close()
}

func runCollector(collectorID, brokerAddr, topic string, partitions, bufferSize, shardIndex, shardCount int, apiAddr string, health *healthz.Server) {
	log := slog.With("component", "collector", "collector_id", collectorID)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	// A floor under consumePartition's explicit per-fetch-attempt Beat()
	// below: consumer.Next long-polls the broker in an internal loop that
	// can legitimately run for a long time with no return whenever a
	// partition is genuinely idle, which would otherwise read as
	// "stalled" rather than "fine, just quiet". See StartSelfBeat's doc
	// comment.
	health.StartSelfBeat(healthz.DefaultLivenessWindow / 3)

	writer := store.NewHTTPWriter(apiAddr, 5*time.Second)
	var processed, malformed, writeErrors int64
	var mu sync.Mutex

	client, err := dialBrokerWithRetry(ctx, brokerAddr, fmt.Sprintf("collector[%s]", collectorID), health)
	if err != nil {
		log.Warn("gave up waiting for broker", "broker_addr", brokerAddr, "err", err)
		return
	}

	// The outer loop here is what makes the collector resilient to the
	// broker *restarting* after a successful connection (e.g. its pod
	// being replaced), not just to it being briefly unready at startup
	// (dialBrokerWithRetry above). Once a connection dies, every
	// partition goroutine's consumer.Next starts failing with
	// mq.IsConnectionLost(err) == true forever; without reconnecting here
	// each of them span fetch attempts as fast as the CPU allowed -
	// confirmed live at 283,662 log lines in a 5-second window on a
	// 2-vCPU cluster (see docs/K8S_E2E_REPORT_2.md) - instead of backing
	// off and recovering.
	for {
		numPartitions, err := client.EnsureTopic(ctx, topic, partitions, bufferSize)
		if err != nil {
			// A connection that died between dialBrokerWithRetry succeeding
			// and this call (or mid-call) is recoverable the same way a
			// connection dying later, mid-consume, already is below -
			// reconnect and retry, rather than crashing the whole process
			// over what a moment later would just resolve on its own. Any
			// other error here is a genuine configuration problem (or ctx
			// was cancelled, in which case dialBrokerWithRetry itself will
			// immediately fail below), so that still exits via Fatalf.
			if mq.IsConnectionLost(err) && ctx.Err() == nil {
				log.Warn("broker connection lost while ensuring topic; reconnecting", "topic", topic)
				health.SetReady(false)
				_ = client.Close()
				client, err = dialBrokerWithRetry(ctx, brokerAddr, fmt.Sprintf("collector[%s]", collectorID), health)
				if err != nil {
					break // ctx cancelled while waiting to reconnect
				}
				continue
			}
			log.Error("ensure topic failed", "topic", topic, "err", err)
			os.Exit(1)
		}
		health.SetReady(true)

		assigned := mq.AssignPartitions(numPartitions, shardIndex, shardCount)
		if len(assigned) == 0 {
			log.Info("owns zero partitions; idling", "shard_index", shardIndex, "shard_count", shardCount, "num_partitions", numPartitions)
			<-ctx.Done()
			_ = client.Close()
			health.SetReady(false)
			return
		}
		log.Info("consuming partitions", "partitions", assigned, "topic", topic, "num_partitions", numPartitions)

		var wg sync.WaitGroup
		for _, partition := range assigned {
			wg.Add(1)
			go func(partition int) {
				defer wg.Done()
				consumerID := fmt.Sprintf("%s-p%d", collectorID, partition)
				consumer := client.NewConsumer(topic, partition, consumerID)
				_ = consumePartition(ctx, consumer, writer, log, health, &mu, &processed, &malformed, &writeErrors)
			}(partition)
		}
		wg.Wait()
		_ = client.Close()

		if ctx.Err() != nil {
			health.SetReady(false)
			break
		}

		// Every consumePartition call above returned nil only when
		// ctx.Err() != nil (handled above), so reaching here means at
		// least one of them returned a connection-lost error instead.
		log.Warn("broker connection lost; reconnecting")
		health.SetReady(false)
		client, err = dialBrokerWithRetry(ctx, brokerAddr, fmt.Sprintf("collector[%s]", collectorID), health)
		if err != nil {
			break // ctx cancelled while waiting to reconnect
		}
	}

	log.Info("shutting down", "processed", processed, "malformed", malformed, "write_errors", writeErrors)
}

// consumePartition drains one partition until ctx is cancelled (returns
// nil) or the broker connection dies (returns the error, so runCollector
// knows to reconnect rather than let every partition goroutine spin
// forever re-attempting fetches on a connection that can only ever fail
// the same way again). Malformed rows are logged and Acked - deliberately
// NOT Nacked: a row that fails to decode or validate will fail the exact
// same way every time it's redelivered, so Nack-ing it would requeue it
// straight back onto the (near-empty, just-drained) buffer and the same
// consumer would pick it up again immediately, spinning forever on a
// message that can never succeed. Acking it permanently drops that one
// bad record (logged, counted) without crashing the collector or
// livelocking the partition. Nack is reserved for genuinely transient
// failures (a store write that might succeed on retry).
func consumePartition(ctx context.Context, consumer *mq.RemoteConsumer, writer store.Writer, log *slog.Logger, health *healthz.Server, mu *sync.Mutex, processed, malformed, writeErrors *int64) error {
	log = log.With("partition", consumer.Partition())
	for {
		health.Beat() // every fetch attempt, success or not, is forward progress
		msg, err := consumer.Next(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			if mq.IsConnectionLost(err) {
				return err
			}
			log.Warn("fetch failed", "err", err)
			continue
		}

		row, err := telemetry.DecodeRow(msg.Value)
		if err != nil {
			log.Warn("dropping malformed message", "err", err)
			mu.Lock()
			*malformed++
			mu.Unlock()
			ackCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_ = consumer.Ack(ackCtx, msg)
			cancel()
			continue
		}

		entry, err := store.ParseEntry(row)
		if err != nil {
			log.Warn("dropping malformed row", "gpu_id", row.GPUID, "err", err)
			mu.Lock()
			*malformed++
			mu.Unlock()
			ackCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_ = consumer.Ack(ackCtx, msg)
			cancel()
			continue
		}

		writeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		putErr := writer.Put(writeCtx, entry)
		cancel()

		ackCtx, ackCancel := context.WithTimeout(context.Background(), 2*time.Second)
		if putErr != nil {
			log.Warn("store write failed", "gpu_uuid", entry.UUID, "err", putErr)
			mu.Lock()
			*writeErrors++
			mu.Unlock()
			_ = consumer.Nack(ackCtx, msg, putErr)
		} else {
			mu.Lock()
			*processed++
			mu.Unlock()
			_ = consumer.Ack(ackCtx, msg)
		}
		ackCancel()
	}
}
