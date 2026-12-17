// Command streamer reads GPU telemetry from a CSV file and streams it
// continuously over the custom message queue, standing in for a DCGM
// exporter. Up to 10 streamer instances can run concurrently against the
// same CSV by giving each a distinct --shard-index (0..--shard-count-1).
package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"gputelemetry/internal/healthz"
	"gputelemetry/internal/logging"
	"gputelemetry/internal/metrics"
	"gputelemetry/internal/mq"
	"gputelemetry/internal/telemetry"
	"gputelemetry/internal/tlsutil"
	"gputelemetry/internal/version"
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

// dialBrokerWithRetry connects to the broker at addr, retrying with capped
// exponential backoff while ctx is not yet done. On a fresh Kubernetes
// rollout (or any cold multi-process start) there's no guarantee the
// broker's listener is already up when this process starts; failing fast
// on the first attempt (the original behavior) meant every streamer pod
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
		client, err := mq.DialTLS(addr, brokerTLS)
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

// brokerTLS is the client TLS configuration for the broker (nil =
// plaintext), set from the --tls-* flags.
var brokerTLS *tls.Config

func main() {
	var (
		csvPath     = flag.String("csv", "data/dcgm_metrics_20261216_current_date.csv", "path to the DCGM telemetry CSV to stream")
		brokerAddr  = flag.String("broker-addr", "localhost:9090", "address of the mq broker (see cmd/collector --role=broker)")
		topic       = flag.String("topic", "gpu-telemetry", "mq topic to publish to")
		interval    = flag.Duration("interval", time.Second, "delay between successive rows")
		shardIndex  = flag.Int("shard-index", 0, "this streamer instance's shard index [0, shard-count)")
		shardCount  = flag.Int("shard-count", 1, "total number of streamer instances sharing the CSV (max 10)")
		streamerID  = flag.String("streamer-id", "", "identifier for this streamer instance (defaults to hostname)")
		healthAddr  = flag.String("health-addr", "", "if set, serve GET /healthz (readiness) and GET /livez (liveness) on this address")
		loop        = flag.Bool("loop", true, "wrap back to the start of the CSV once the end is reached, simulating an unending stream; false makes one pass over the shard's rows and exits")
		logLevel    = flag.String("log-level", "info", logging.FlagUsage)
		progress    = flag.Duration("progress-interval", 30*time.Second, "log an INFO progress summary (published count and rate) this often (0 disables)")
		source      = flag.String("source", "csv", `"csv" replays --csv; "dcgm" scrapes a real NVIDIA dcgm-exporter (--dcgm-url) every --scrape-interval`)
		dcgmURL     = flag.String("dcgm-url", "http://localhost:9400/metrics", "--source=dcgm: dcgm-exporter metrics URL (in Kubernetes typically http://$(NODE_IP):9400/metrics from a DaemonSet)")
		scrapeEvery = flag.Duration("scrape-interval", 10*time.Second, "--source=dcgm: how often to scrape the exporter")
		showVersion = flag.Bool("version", false, "print the version and exit")
	)
	tlsFiles := tlsutil.RegisterFlags(flag.CommandLine)
	flag.Parse()
	if *showVersion {
		fmt.Println(version.Version)
		return
	}

	if _, err := logging.Setup(*logLevel); err != nil {
		slog.Error("invalid --log-level", "err", err)
		os.Exit(1)
	}

	var tlsErr error
	if brokerTLS, tlsErr = tlsutil.Client(*tlsFiles); tlsErr != nil {
		slog.Error("invalid TLS configuration", "err", tlsErr)
		os.Exit(1)
	}

	health, err := healthz.Start(*healthAddr)
	if err != nil {
		slog.Error("start health server failed", "health_addr", *healthAddr, "err", err)
		os.Exit(1)
	}
	defer health.Close()
	// A floor under the explicit per-row Beat() below: at a large
	// --interval this is the only thing keeping /livez from reading
	// "stalled" between genuinely healthy rows. See StartSelfBeat's doc
	// comment for why the two are complementary, not redundant.
	health.StartSelfBeat(healthz.DefaultLivenessWindow / 3)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := validateShardCount(*shardCount); err != nil {
		slog.Error("invalid --shard-count", "err", err)
		os.Exit(1)
	}
	if *streamerID == "" {
		host, _ := os.Hostname()
		*streamerID = host
	}
	log := slog.With("component", "streamer", "streamer_id", *streamerID)

	reg := metrics.New()
	health.Handle("GET /metrics", reg.Handler())
	if *source == "dcgm" {
		runDCGM(ctx, log, health, reg, *brokerAddr, *topic, *dcgmURL, *scrapeEvery)
		return
	}
	if *source != "csv" {
		log.Error("invalid --source (want csv or dcgm)", "source", *source)
		os.Exit(1)
	}

	result, err := telemetry.LoadCSV(*csvPath)
	if err != nil {
		log.Error("load csv failed", "csv_path", *csvPath, "err", err)
		os.Exit(1)
	}
	if result.Skipped > 0 {
		log.Warn("skipped malformed row(s) while loading csv", "skipped", result.Skipped, "csv_path", *csvPath)
	}

	rows := telemetry.Shard(result.Rows, *shardIndex, *shardCount)
	if len(rows) == 0 {
		// Mirrors cmd/collector's "owns zero partitions; idling" exactly
		// (not a crash): this is a perfectly reachable, non-malformed
		// configuration - Shard hashes by Hostname, so --shard-count
		// greater than the CSV's number of distinct hosts deterministically
		// leaves some shards with nothing, same as AssignPartitions can
		// for a collector. Exiting here (the original behavior) meant
		// Kubernetes would restart this one shard's Deployment forever on
		// an input that can never change outcome - a permanent crash-loop,
		// not a transient error a retry could fix.
		log.Info("owns zero rows; idling", "shard_index", *shardIndex, "shard_count", *shardCount, "total_rows", len(result.Rows))
		health.SetReady(true)
		<-ctx.Done()
		log.Info("shutting down", "published", 0)
		return
	}
	log.Info("streaming", "rows", len(rows), "total_rows", len(result.Rows), "shard_index", *shardIndex, "shard_count", *shardCount, "topic", *topic, "broker_addr", *brokerAddr, "interval", *interval)

	client, err := dialBrokerWithRetry(ctx, *brokerAddr, "streamer", health)
	if err != nil {
		log.Warn("gave up waiting for broker", "broker_addr", *brokerAddr, "err", err)
		return
	}
	health.SetReady(true)

	// The outer loop here is what makes the streamer resilient to the
	// broker *restarting* after a successful connection (e.g. its pod
	// being replaced), not just to it being briefly unready at startup
	// (dialBrokerWithRetry above). mq.Client permanently marks itself
	// shut down the moment its connection dies, so every subsequent
	// Publish on it fails with mq.IsConnectionLost(err) == true forever -
	// without this loop, the publish callback below swallowed that error
	// and Loop kept calling it every --interval, logging and failing
	// identically on every row with no backoff until the process was
	// manually restarted (confirmed live: 283k log lines in 5s against a
	// collector hitting the equivalent case - see docs/K8S_E2E_REPORT_2.md).
	var published, failed, drainDropped atomic.Int64
	reg.NewCounterFunc("gpu_telemetry_streamer_published_total", "Rows published.", func() float64 { return float64(published.Load()) })
	reg.NewCounterFunc("gpu_telemetry_streamer_publish_failures_total", "Publish attempts that failed.", func() float64 { return float64(failed.Load()) })
	reg.NewCounterFunc("gpu_telemetry_streamer_dropped_while_draining_total", "Rows dropped while the broker was draining.", func() float64 { return float64(drainDropped.Load()) })
	var lastPublished int64
	prog := logging.StartProgress(log, *progress, "streamer progress", func(elapsed time.Duration) []any {
		p := published.Load()
		rate := logging.Rate(p-lastPublished, elapsed)
		lastPublished = p
		return []any{"published", p, "publish_failures", failed.Load(), "dropped_while_broker_draining", drainDropped.Load(), "rate_per_s", rate}
	})
	defer prog.Stop()
	debug := log.Enabled(ctx, slog.LevelDebug)
	var drainingLogged bool

	for {
		connLost := false
		err = telemetry.Loop(ctx, rows, *interval, *loop, func(ctx context.Context, row telemetry.Row) error {
			health.Beat() // every row handled, success or not, is forward progress
			data, encErr := row.Encode()
			if encErr != nil {
				log.Warn("encode row failed", "gpu_id", row.GPUID, "err", encErr)
				return nil
			}

			// Hostname/GPUID is the partition key: every sample of one GPU
			// lands on one partition, which is what makes per-GPU ordering
			// hold end to end (see docs/DESIGN_ANALYSIS.md "FIFO ordering").
			key := row.Hostname + "/" + row.GPUID
			partition, offset, pubErr := client.Publish(ctx, *topic, key, data)
			if pubErr != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				if mq.IsDraining(pubErr) {
					// The broker is shutting down gracefully and refusing
					// new messages so collectors can empty it. This
					// simulator drops the row (the CSV is replayed anyway)
					// rather than buffering; the connection loss that
					// follows when the broker exits triggers the normal
					// reconnect below.
					drainDropped.Add(1)
					if !drainingLogged {
						drainingLogged = true
						log.Info("broker is draining for shutdown; dropping rows until it is back")
					}
					return nil
				}
				failed.Add(1)
				log.Warn("publish failed", "err", pubErr)
				if mq.IsConnectionLost(pubErr) {
					connLost = true
					return pubErr
				}
				return nil
			}
			drainingLogged = false
			published.Add(1)
			if debug {
				log.Debug("published", "key", key, "metric", row.MetricName, "partition", partition, "offset", offset)
			}
			return nil
		})

		if !connLost {
			break
		}
		log.Warn("broker connection lost; reconnecting")
		_ = client.Close()
		health.SetReady(false)
		client, err = dialBrokerWithRetry(ctx, *brokerAddr, "streamer", health)
		if err != nil {
			// ctx cancelled while waiting to reconnect: dialBrokerWithRetry
			// returns a nil client on failure, so there is nothing to Close.
			break
		}
		health.SetReady(true)
	}
	if client != nil {
		_ = client.Close()
	}

	if err != nil && !errors.Is(err, context.Canceled) {
		log.Error("stream loop failed", "err", err)
		os.Exit(1)
	}
	log.Info("shutting down", "published", published.Load())
}

// runDCGM is the production source: scrape a dcgm-exporter every interval
// and publish every DCGM_FI_* sample in one PublishBatch (chunked to
// mq.MaxBatchMessages). Each scrape is one consistent snapshot of the node's
// GPUs; a failed scrape or publish is logged and retried on the next tick
// (telemetry is periodic - the next scrape supersedes a missed one), while a
// lost broker connection triggers the usual reconnect.
func runDCGM(ctx context.Context, log *slog.Logger, health *healthz.Server, reg *metrics.Registry, brokerAddr, topic, url string, every time.Duration) {
	scrapes := reg.NewCounter("gpu_telemetry_streamer_scrapes_total", "dcgm-exporter scrapes, by result.", "result")
	published := reg.NewCounter("gpu_telemetry_streamer_published_total", "Rows published.")
	scrapeSeconds := reg.NewHistogram("gpu_telemetry_streamer_scrape_seconds", "dcgm-exporter scrape latency.", metrics.DefaultLatencyBuckets)
	httpc := telemetry.NewScrapeClient(every, nil)
	log.Info("streaming from dcgm-exporter", "url", url, "scrape_interval", every, "broker_addr", brokerAddr, "topic", topic)

	client, err := dialBrokerWithRetry(ctx, brokerAddr, "streamer", health)
	if err != nil {
		return
	}
	health.SetReady(true)
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		health.Beat()
		start := time.Now()
		rows, skipped, err := telemetry.ScrapeDCGMExporter(ctx, httpc, url)
		scrapeSeconds.Observe(time.Since(start).Seconds())
		if err != nil {
			scrapes.Inc("error")
			log.Warn("dcgm-exporter scrape failed", "url", url, "err", err)
		} else {
			scrapes.Inc("ok")
			if skipped > 0 {
				log.Debug("skipped unparseable exporter lines", "skipped", skipped)
			}
			for len(rows) > 0 {
				n := min(len(rows), mq.MaxBatchMessages)
				batch := make([]mq.KeyValue, 0, n)
				for _, row := range rows[:n] {
					if data, err := row.Encode(); err == nil {
						batch = append(batch, mq.KeyValue{Key: row.Hostname + "/" + row.GPUID, Value: data})
					}
				}
				rows = rows[n:]
				sent, err := client.PublishBatch(ctx, topic, batch)
				published.Add(float64(sent))
				if err != nil {
					if ctx.Err() != nil {
						break
					}
					log.Warn("publish failed", "err", err)
					if mq.IsConnectionLost(err) {
						_ = client.Close()
						health.SetReady(false)
						if client, err = dialBrokerWithRetry(ctx, brokerAddr, "streamer", health); err != nil {
							return
						}
						health.SetReady(true)
					}
					break
				}
			}
		}
		select {
		case <-ctx.Done():
			_ = client.Close()
			log.Info("shutting down")
			return
		case <-t.C:
		}
	}
}
