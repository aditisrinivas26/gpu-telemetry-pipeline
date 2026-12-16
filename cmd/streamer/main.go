// Command streamer reads GPU telemetry from a CSV file and streams it
// continuously over the custom message queue, standing in for a DCGM
// exporter. Up to 10 streamer instances can run concurrently against the
// same CSV by giving each a distinct --shard-index (0..--shard-count-1).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"gputelemetry/internal/healthz"
	"gputelemetry/internal/mq"
	"gputelemetry/internal/telemetry"
)

// validateShardCount enforces the documented range for --shard-count: at
// least 1 (a single streamer owns the whole CSV) and at most 10 (the
// project's maximum supported streamer replica count).
func validateShardCount(shardCount int) error {
	if shardCount < 1 || shardCount > 10 {
		return fmt.Errorf("shard-count must be between 1 and 10, got %d", shardCount)
	}
	return nil
}

func main() {
	var (
		csvPath    = flag.String("csv", "data/dcgm_metrics_20261216_current_date.csv", "path to the DCGM telemetry CSV to stream")
		brokerAddr = flag.String("broker-addr", "localhost:9090", "address of the mq broker (see cmd/collector --role=broker)")
		topic      = flag.String("topic", "gpu-telemetry", "mq topic to publish to")
		interval   = flag.Duration("interval", time.Second, "delay between successive rows")
		shardIndex = flag.Int("shard-index", 0, "this streamer instance's shard index [0, shard-count)")
		shardCount = flag.Int("shard-count", 1, "total number of streamer instances sharing the CSV (max 10)")
		streamerID = flag.String("streamer-id", "", "identifier for this streamer instance (defaults to hostname)")
		healthAddr = flag.String("health-addr", "", "if set, serve GET /healthz on this address (200 once connected and streaming, 503 until then)")
		loop       = flag.Bool("loop", true, "wrap back to the start of the CSV once the end is reached, simulating an unending stream; false makes one pass over the shard's rows and exits")
	)
	flag.Parse()

	health, err := healthz.Start(*healthAddr)
	if err != nil {
		log.Fatalf("streamer: start health server on %s: %v", *healthAddr, err)
	}
	defer health.Close()

	if err := validateShardCount(*shardCount); err != nil {
		log.Fatalf("streamer: %v", err)
	}
	if *streamerID == "" {
		host, _ := os.Hostname()
		*streamerID = host
	}

	result, err := telemetry.LoadCSV(*csvPath)
	if err != nil {
		log.Fatalf("streamer: load csv: %v", err)
	}
	if result.Skipped > 0 {
		log.Printf("streamer: skipped %d malformed row(s) while loading %s", result.Skipped, *csvPath)
	}

	rows := telemetry.Shard(result.Rows, *shardIndex, *shardCount)
	if len(rows) == 0 {
		log.Fatalf("streamer: shard %d/%d owns zero rows", *shardIndex, *shardCount)
	}
	log.Printf("streamer[%s]: streaming %d/%d rows (shard %d/%d) to topic %q via %s every %s",
		*streamerID, len(rows), len(result.Rows), *shardIndex, *shardCount, *topic, *brokerAddr, *interval)

	client, err := mq.Dial(*brokerAddr)
	if err != nil {
		log.Fatalf("streamer: connect to broker %s: %v", *brokerAddr, err)
	}
	defer client.Close()
	health.SetReady(true)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	published := 0
	err = telemetry.Loop(ctx, rows, *interval, *loop, func(ctx context.Context, row telemetry.Row) error {
		data, encErr := row.Encode()
		if encErr != nil {
			log.Printf("streamer[%s]: encode row (gpu %s): %v", *streamerID, row.GPUID, encErr)
			return nil
		}

		key := row.Hostname + "/" + row.GPUID
		if _, _, pubErr := client.Publish(ctx, *topic, key, data); pubErr != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			log.Printf("streamer[%s]: publish: %v", *streamerID, pubErr)
			return nil
		}
		published++
		if published%500 == 0 {
			log.Printf("streamer[%s]: published %d messages", *streamerID, published)
		}
		return nil
	})

	if err != nil && !errors.Is(err, context.Canceled) {
		log.Fatalf("streamer[%s]: stream loop: %v", *streamerID, err)
	}
	log.Printf("streamer[%s]: shutting down after publishing %d messages", *streamerID, published)
}
