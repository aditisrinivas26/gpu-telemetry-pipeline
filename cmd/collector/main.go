// Command collector consumes GPU telemetry from the custom message queue,
// parses and validates it, and forwards valid entries to cmd/api's store.
// It doubles as the message queue's broker: run one instance with
// --role=broker to host the shared queue, and up to 10 instances with
// --role=collector (the default) to consume it, each owning a static slice
// of partitions picked via --shard-index/--shard-count.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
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
		healthAddr  = flag.String("health-addr", "", "if set, serve GET /healthz on this address (200 once ready, 503 until then)")
	)
	flag.Parse()

	if *collectorID == "" {
		host, _ := os.Hostname()
		*collectorID = host
	}

	health, err := healthz.Start(*healthAddr)
	if err != nil {
		log.Fatalf("collector: start health server on %s: %v", *healthAddr, err)
	}
	defer health.Close()

	switch *role {
	case "broker":
		runBroker(*listenAddr, *topic, *partitions, *bufferSize, health)
	case "collector":
		if err := validateShardCount(*shardCount); err != nil {
			log.Fatalf("collector: %v", err)
		}
		runCollector(*collectorID, *brokerAddr, *topic, *partitions, *bufferSize, *shardIndex, *shardCount, *apiAddr, health)
	default:
		log.Fatalf("collector: %v", validateRole(*role))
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

func runBroker(listenAddr, topic string, partitions, bufferSize int, health *healthz.Server) {
	broker := mq.NewBroker()
	if _, err := broker.CreateTopic(topic, partitions, bufferSize); err != nil {
		log.Fatalf("broker: create topic %q: %v", topic, err)
	}

	server, err := mq.Listen(listenAddr, broker, partitions, bufferSize)
	if err != nil {
		log.Fatalf("broker: listen on %s: %v", listenAddr, err)
	}
	log.Printf("broker: listening on %s, topic %q with %d partitions", server.Addr(), topic, partitions)
	health.SetReady(true)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	<-ctx.Done()

	log.Printf("broker: shutting down")
	health.SetReady(false)
	if err := server.Close(); err != nil {
		log.Printf("broker: close: %v", err)
	}
	_ = broker.Close()
}

func runCollector(collectorID, brokerAddr, topic string, partitions, bufferSize, shardIndex, shardCount int, apiAddr string, health *healthz.Server) {
	client, err := mq.Dial(brokerAddr)
	if err != nil {
		log.Fatalf("collector[%s]: connect to broker %s: %v", collectorID, brokerAddr, err)
	}
	defer client.Close()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	numPartitions, err := client.EnsureTopic(ctx, topic, partitions, bufferSize)
	if err != nil {
		log.Fatalf("collector[%s]: ensure topic %q: %v", collectorID, topic, err)
	}
	health.SetReady(true)

	assigned := mq.AssignPartitions(numPartitions, shardIndex, shardCount)
	if len(assigned) == 0 {
		log.Printf("collector[%s]: shard %d/%d owns zero of %d partitions; idling", collectorID, shardIndex, shardCount, numPartitions)
		<-ctx.Done()
		return
	}
	log.Printf("collector[%s]: consuming partitions %v of topic %q (%d total)", collectorID, assigned, topic, numPartitions)

	writer := store.NewHTTPWriter(apiAddr, 5*time.Second)

	var wg sync.WaitGroup
	var processed, malformed, writeErrors int64
	var mu sync.Mutex

	for _, partition := range assigned {
		wg.Add(1)
		go func(partition int) {
			defer wg.Done()
			consumerID := fmt.Sprintf("%s-p%d", collectorID, partition)
			consumer := client.NewConsumer(topic, partition, consumerID)
			consumePartition(ctx, consumer, writer, collectorID, &mu, &processed, &malformed, &writeErrors)
		}(partition)
	}

	wg.Wait()
	health.SetReady(false)
	log.Printf("collector[%s]: shutting down (processed=%d malformed=%d write_errors=%d)", collectorID, processed, malformed, writeErrors)
}

// consumePartition drains one partition until ctx is cancelled. Malformed
// rows are logged and Acked - deliberately NOT Nacked: a row that fails to
// decode or validate will fail the exact same way every time it's
// redelivered, so Nack-ing it would requeue it straight back onto the
// (near-empty, just-drained) buffer and the same consumer would pick it up
// again immediately, spinning forever on a message that can never succeed.
// Acking it permanently drops that one bad record (logged, counted) without
// crashing the collector or livelocking the partition. Nack is reserved for
// genuinely transient failures (a store write that might succeed on retry).
func consumePartition(ctx context.Context, consumer *mq.RemoteConsumer, writer store.Writer, collectorID string, mu *sync.Mutex, processed, malformed, writeErrors *int64) {
	for {
		msg, err := consumer.Next(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("collector[%s]: fetch partition %d: %v", collectorID, consumer.Partition(), err)
			continue
		}

		row, err := telemetry.DecodeRow(msg.Value)
		if err != nil {
			log.Printf("collector[%s]: dropping malformed message on partition %d: %v", collectorID, msg.Partition, err)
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
			log.Printf("collector[%s]: dropping malformed row on partition %d (gpu_id=%s): %v", collectorID, msg.Partition, row.GPUID, err)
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
			log.Printf("collector[%s]: store write failed for gpu %s: %v", collectorID, entry.UUID, putErr)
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
