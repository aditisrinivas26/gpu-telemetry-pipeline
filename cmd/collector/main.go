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
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"gputelemetry/internal/collector"
	"gputelemetry/internal/healthz"
	"gputelemetry/internal/logging"
	"gputelemetry/internal/mq"
	"gputelemetry/internal/store"
)

func main() {
	var (
		role             = flag.String("role", "collector", `either "broker" (host the shared queue) or "collector" (consume it)`)
		listenAddr       = flag.String("listen-addr", ":9090", "address to listen on when --role=broker")
		brokerAddr       = flag.String("broker-addr", "localhost:9090", "broker address to connect to when --role=collector")
		topic            = flag.String("topic", "gpu-telemetry", "mq topic name")
		partitions       = flag.Int("partitions", mq.DefaultPartitions, "number of partitions for the topic (broker authoritative; max 10 collector shards make sense of this)")
		bufferSize       = flag.Int("buffer-size", mq.DefaultBufferSize, "per-partition bounded buffer size")
		shardIndex       = flag.Int("shard-index", 0, "this collector instance's shard index [0, shard-count)")
		shardCount       = flag.Int("shard-count", 1, "total number of collector instances sharing the topic (max 10)")
		apiAddr          = flag.String("api-addr", "http://localhost:8080", "cmd/api base URL entries are forwarded to")
		collectorID      = flag.String("collector-id", "", "identifier for this collector instance (defaults to hostname)")
		healthAddr       = flag.String("health-addr", "", "if set, serve GET /healthz (readiness) and GET /livez (liveness) on this address")
		logLevel         = flag.String("log-level", "info", logging.FlagUsage)
		batchSize        = flag.Int("batch-size", 100, "--role=collector: max messages fetched, written to the API and acked per round trip (1 = one at a time; capped at "+fmt.Sprint(store.MaxIngestBatch)+"). Batches never wait to fill: at low rates each batch is whatever is already buffered, usually 1")
		progressInterval = flag.Duration("progress-interval", 30*time.Second, "log an INFO progress/stats summary this often (0 disables)")
		drainTimeout     = flag.Duration("drain-timeout", 10*time.Second, "--role=broker: on SIGTERM, stop accepting publishes and wait up to this long for collectors to empty the buffers before exiting (0 = exit immediately, dropping buffered messages). Keep below the pod's terminationGracePeriodSeconds")
	)
	flag.Parse()

	if _, err := logging.Setup(*logLevel); err != nil {
		slog.Error("invalid --log-level", "err", err)
		os.Exit(1)
	}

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
		runBroker(*listenAddr, *topic, *partitions, *bufferSize, *drainTimeout, *progressInterval, health)
	case "collector":
		if err := validateShardCount(*shardCount); err != nil {
			slog.Error("invalid --shard-count", "err", err)
			os.Exit(1)
		}
		cfg := collectorConfig{
			id: *collectorID, brokerAddr: *brokerAddr, topic: *topic,
			partitions: *partitions, bufferSize: *bufferSize,
			shardIndex: *shardIndex, shardCount: *shardCount,
			apiAddr: *apiAddr, batchSize: collector.ClampBatchSize(*batchSize),
			progressInterval: *progressInterval,
		}
		runCollector(cfg, health)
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

func runBroker(listenAddr, topic string, partitions, bufferSize int, drainTimeout, progressInterval time.Duration, health *healthz.Server) {
	log := slog.With("component", "broker")
	broker := mq.NewBroker()
	topicHandle, err := broker.CreateTopic(topic, partitions, bufferSize)
	if err != nil {
		log.Error("create topic failed", "topic", topic, "err", err)
		os.Exit(1)
	}

	server, err := mq.Listen(listenAddr, broker, partitions, bufferSize)
	if err != nil {
		log.Error("listen failed", "listen_addr", listenAddr, "err", err)
		os.Exit(1)
	}
	log.Info("broker listening", "addr", server.Addr(), "topic", topic, "partitions", partitions, "buffer_size", bufferSize, "drain_timeout", drainTimeout)
	health.SetReady(true)
	// Surfaces internal/mq's per-partition counters (buffered/capacity/
	// published/delivered/acked/nacked/dropped) - Buffered summed across
	// partitions is the queue-depth signal an autoscaler would key off (see
	// docs/DESIGN_ANALYSIS.md "Dynamic scaling").
	health.Handle("GET /stats", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(topicHandle.Stats())
	})
	// The same counters in Prometheus text exposition format, so a
	// Prometheus scrape (and from it KEDA or the Prometheus Adapter) can
	// use queue depth as a scaling/alerting signal without a sidecar
	// exporter. Stdlib-only: the format is plain text.
	health.Handle("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		writePrometheus(w, topic, topicHandle.Stats(), broker.Draining())
	})
	// The broker is a reactive server (accept + serve RPCs), not a loop
	// over rows/messages like cmd/streamer/cmd/collector, so there's no
	// single natural per-iteration call site for Beat(); a ticker still
	// catches the liveness probe's actual purpose (the Go runtime itself
	// wedging solid) since that would stop this ticker goroutine firing
	// too. See internal/healthz.StartSelfBeat's doc comment.
	health.StartSelfBeat(healthz.DefaultLivenessWindow / 3)

	var lastPublished uint64
	progress := logging.StartProgress(log, progressInterval, "broker stats", func(elapsed time.Duration) []any {
		t := sumStats(topicHandle.Stats())
		rate := logging.Rate(int64(t.Published-lastPublished), elapsed)
		lastPublished = t.Published
		return []any{"buffered", t.Buffered, "capacity", t.Capacity, "published", t.Published, "delivered", t.Delivered,
			"acked", t.Acked, "nacked", t.Nacked, "dropped", t.Dropped, "publish_rate_per_s", rate}
	})

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	<-ctx.Done()
	stop() // a second SIGTERM/SIGINT now kills the process immediately

	// Graceful drain: readiness off (no new connections routed here),
	// refuse new publishes, keep serving fetches/acks until collectors have
	// emptied every buffer or drainTimeout passes - then close. Without
	// this, every message still buffered at SIGTERM (up to partitions x
	// buffer-size) was dropped on every broker restart/rollout.
	health.SetReady(false)
	if drainTimeout > 0 {
		broker.StartDraining()
		buffered := broker.Buffered()
		log.Info("broker draining", "buffered", buffered, "drain_timeout", drainTimeout)
		drainCtx, cancel := context.WithTimeout(context.Background(), drainTimeout)
		start := time.Now()
		err := broker.WaitDrained(drainCtx, 50*time.Millisecond)
		cancel()
		if err != nil {
			log.Warn("drain timed out; dropping remaining buffered messages", "remaining", broker.Buffered(), "waited", time.Since(start))
		} else {
			log.Info("broker drained", "drained", buffered, "took", time.Since(start))
		}
	}
	progress.Stop()

	log.Info("broker shutting down", "stats", sumStats(topicHandle.Stats()))
	if err := server.Close(); err != nil {
		log.Warn("broker close failed", "err", err)
	}
	_ = broker.Close()
}

// writePrometheus renders per-partition queue stats in Prometheus text
// exposition format (one gauge for depth/capacity, counters for the rest).
func writePrometheus(w io.Writer, topic string, stats []mq.Stats, draining bool) {
	type metric struct {
		name, help, typ string
		value           func(mq.Stats) float64
	}
	metrics := []metric{
		{"gpu_telemetry_mq_buffered_messages", "Undelivered messages buffered in the partition (queue depth).", "gauge", func(s mq.Stats) float64 { return float64(s.Buffered) }},
		{"gpu_telemetry_mq_capacity_messages", "Partition buffer capacity.", "gauge", func(s mq.Stats) float64 { return float64(s.Capacity) }},
		{"gpu_telemetry_mq_published_total", "Messages enqueued (highest offset).", "counter", func(s mq.Stats) float64 { return float64(s.Published) }},
		{"gpu_telemetry_mq_delivered_total", "Messages handed to consumers, including redeliveries.", "counter", func(s mq.Stats) float64 { return float64(s.Delivered) }},
		{"gpu_telemetry_mq_acked_total", "Messages acknowledged.", "counter", func(s mq.Stats) float64 { return float64(s.Acked) }},
		{"gpu_telemetry_mq_nacked_total", "Messages negatively acknowledged.", "counter", func(s mq.Stats) float64 { return float64(s.Nacked) }},
		{"gpu_telemetry_mq_dropped_total", "Nacked messages dropped because the buffer was full.", "counter", func(s mq.Stats) float64 { return float64(s.Dropped) }},
	}
	for _, m := range metrics {
		fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s %s\n", m.name, m.help, m.name, m.typ)
		for _, s := range stats {
			fmt.Fprintf(w, "%s{topic=%q,partition=\"%d\"} %g\n", m.name, topic, s.Partition, m.value(s))
		}
	}
	d := 0
	if draining {
		d = 1
	}
	fmt.Fprintf(w, "# HELP gpu_telemetry_mq_draining 1 while the broker is draining for shutdown.\n# TYPE gpu_telemetry_mq_draining gauge\ngpu_telemetry_mq_draining %d\n", d)
}

// sumStats totals per-partition counters into one broker-wide snapshot
// (Partition is meaningless in the result and left -1).
func sumStats(stats []mq.Stats) mq.Stats {
	t := mq.Stats{Partition: -1}
	for _, s := range stats {
		t.Buffered += s.Buffered
		t.Capacity += s.Capacity
		t.Published += s.Published
		t.Delivered += s.Delivered
		t.Acked += s.Acked
		t.Nacked += s.Nacked
		t.Dropped += s.Dropped
	}
	return t
}

type collectorConfig struct {
	id, brokerAddr, topic  string
	partitions, bufferSize int
	shardIndex, shardCount int
	apiAddr                string
	batchSize              int
	progressInterval       time.Duration
}

func runCollector(cfg collectorConfig, health *healthz.Server) {
	log := slog.With("component", "collector", "collector_id", cfg.id)
	label := fmt.Sprintf("collector[%s]", cfg.id)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	// A floor under PartitionConsumer.Run's explicit per-fetch-attempt Beat()
	// below. See StartSelfBeat's doc comment.
	health.StartSelfBeat(healthz.DefaultLivenessWindow / 3)

	writer := store.NewHTTPWriter(cfg.apiAddr, 5*time.Second)
	stats := &collector.Counters{}
	var lastProcessed int64
	progress := logging.StartProgress(log, cfg.progressInterval, "collector progress", func(elapsed time.Duration) []any {
		p := stats.Processed.Load()
		rate := logging.Rate(p-lastProcessed, elapsed)
		lastProcessed = p
		return []any{"processed", p, "malformed", stats.Malformed.Load(), "write_errors", stats.WriteErrors.Load(),
			"lost", stats.Lost.Load(), "batches", stats.Batches.Load(), "rate_per_s", rate}
	})
	defer progress.Stop()

	client, err := dialBrokerWithRetry(ctx, cfg.brokerAddr, label, health)
	if err != nil {
		log.Warn("gave up waiting for broker", "broker_addr", cfg.brokerAddr, "err", err)
		return
	}

	// The outer loop here is what makes the collector resilient to the
	// broker *restarting* after a successful connection (e.g. its pod
	// being replaced), not just to it being briefly unready at startup
	// (dialBrokerWithRetry above). Once a connection dies, every
	// partition goroutine's fetch starts failing with
	// mq.IsConnectionLost(err) == true forever; without reconnecting here
	// each of them span fetch attempts as fast as the CPU allowed -
	// confirmed live at 283,662 log lines in a 5-second window on a
	// 2-vCPU cluster (see docs/K8S_E2E_REPORT_2.md) - instead of backing
	// off and recovering.
	for {
		numPartitions, err := client.EnsureTopic(ctx, cfg.topic, cfg.partitions, cfg.bufferSize)
		if err != nil {
			// A connection that died between dialBrokerWithRetry succeeding
			// and this call (or mid-call) is recoverable the same way a
			// connection dying later, mid-consume, already is below -
			// reconnect and retry. Any other error here is a genuine
			// configuration problem (or ctx was cancelled, in which case
			// dialBrokerWithRetry itself will immediately fail below).
			if mq.IsConnectionLost(err) && ctx.Err() == nil {
				log.Warn("broker connection lost while ensuring topic; reconnecting", "topic", cfg.topic)
				health.SetReady(false)
				_ = client.Close()
				client, err = dialBrokerWithRetry(ctx, cfg.brokerAddr, label, health)
				if err != nil {
					break // ctx cancelled while waiting to reconnect
				}
				continue
			}
			if ctx.Err() != nil {
				break
			}
			log.Error("ensure topic failed", "topic", cfg.topic, "err", err)
			os.Exit(1)
		}
		health.SetReady(true)

		assigned := mq.AssignPartitions(numPartitions, cfg.shardIndex, cfg.shardCount)
		if len(assigned) == 0 {
			log.Info("owns zero partitions; idling", "shard_index", cfg.shardIndex, "shard_count", cfg.shardCount, "num_partitions", numPartitions)
			<-ctx.Done()
			_ = client.Close()
			health.SetReady(false)
			return
		}
		log.Info("consuming partitions", "partitions", assigned, "topic", cfg.topic, "num_partitions", numPartitions,
			"shard_index", cfg.shardIndex, "shard_count", cfg.shardCount, "batch_size", cfg.batchSize, "api_addr", cfg.apiAddr)

		var wg sync.WaitGroup
		for _, partition := range assigned {
			wg.Add(1)
			go func(partition int) {
				defer wg.Done()
				pc := &collector.PartitionConsumer{
					Consumer:  client.NewConsumer(cfg.topic, partition, fmt.Sprintf("%s-p%d", cfg.id, partition)),
					Writer:    writer,
					Log:       log.With("partition", partition),
					Health:    health,
					Stats:     stats,
					BatchSize: cfg.batchSize,
				}
				_ = pc.Run(ctx)
			}(partition)
		}
		wg.Wait()
		_ = client.Close()

		if ctx.Err() != nil {
			health.SetReady(false)
			break
		}

		// Every PartitionConsumer.Run returned nil only when ctx.Err() !=
		// nil (handled above), so reaching here means at least one of them
		// returned a connection-lost error instead.
		log.Warn("broker connection lost; reconnecting")
		health.SetReady(false)
		client, err = dialBrokerWithRetry(ctx, cfg.brokerAddr, label, health)
		if err != nil {
			break // ctx cancelled while waiting to reconnect
		}
	}

	log.Info("shutting down", "processed", stats.Processed.Load(), "malformed", stats.Malformed.Load(), "write_errors", stats.WriteErrors.Load(), "lost", stats.Lost.Load())
}
