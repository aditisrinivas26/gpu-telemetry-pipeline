// Command collector consumes GPU telemetry from the custom message queue,
// parses and validates it, and forwards valid entries to cmd/api's store.
// It doubles as the message queue's broker: run one instance with
// --role=broker to host the shared queue, and up to 10 instances with
// --role=collector (the default) to consume it, each owning a static slice
// of partitions picked via --shard-index/--shard-count.
package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"gputelemetry/internal/brokerha"
	"gputelemetry/internal/collector"
	"gputelemetry/internal/ha"
	"gputelemetry/internal/healthz"
	"gputelemetry/internal/logging"
	"gputelemetry/internal/metrics"
	"gputelemetry/internal/mq"
	"gputelemetry/internal/store"
	"gputelemetry/internal/tlsutil"
	"gputelemetry/internal/version"
)

// brokerTLS is the client TLS configuration for broker connections (nil =
// plaintext), set from the --tls-* flags.
var brokerTLS *tls.Config

func main() {
	var (
		role             = flag.String("role", "collector", `either "broker" (host the shared queue) or "collector" (consume it)`)
		listenAddr       = flag.String("listen-addr", ":9090", "address to listen on when --role=broker")
		brokerAddr       = flag.String("broker-addr", "localhost:9090", "broker address to connect to when --role=collector")
		topic            = flag.String("topic", "gpu-telemetry", "mq topic name")
		partitions       = flag.Int("partitions", mq.DefaultPartitions, "number of partitions for the topic (broker authoritative)")
		bufferSize       = flag.Int("buffer-size", mq.DefaultBufferSize, "per-partition bounded buffer size")
		shardIndex       = flag.Int("shard-index", 0, "static mode: this collector instance's shard index [0, shard-count)")
		shardCount       = flag.Int("shard-count", 1, "static mode: total number of collector instances sharing the topic (max 10)")
		group            = flag.String("group", "", "consumer-group mode: join this group and let the broker assign partitions (replaces --shard-index/--shard-count; lets collectors scale freely, e.g. by an HPA)")
		sessionTimeout   = flag.Duration("session-timeout", mq.DefaultSessionTimeout, "consumer-group mode: lease; a member silent this long is presumed dead and its partitions (and in-flight messages) reassigned")
		apiAddr          = flag.String("api-addr", "http://localhost:8080", "cmd/api base URL entries are forwarded to (https://... with internal TLS)")
		collectorID      = flag.String("collector-id", "", "identifier for this collector instance (defaults to hostname)")
		healthAddr       = flag.String("health-addr", "", "if set, serve GET /healthz (readiness), GET /livez (liveness) and GET /metrics on this address")
		logLevel         = flag.String("log-level", "info", logging.FlagUsage)
		batchSize        = flag.Int("batch-size", 100, "--role=collector: max messages fetched, written to the API and acked per round trip (1 = one at a time; capped at "+fmt.Sprint(store.MaxIngestBatch)+"). Batches never wait to fill: at low rates each batch is whatever is already buffered, usually 1")
		progressInterval = flag.Duration("progress-interval", 30*time.Second, "log an INFO progress/stats summary this often (0 disables)")
		drainTimeout     = flag.Duration("drain-timeout", 10*time.Second, "--role=broker: on SIGTERM, stop accepting publishes and wait up to this long for every message to be delivered and acked before exiting (0 = exit immediately). Keep below the pod's terminationGracePeriodSeconds")
		visibility       = flag.Duration("visibility-timeout", mq.DefaultVisibilityTimeout, "--role=broker: redeliver a delivered message if it isn't acked within this long (consumer crashed or hung)")
		haLease          = flag.String("ha-lease", "", "--role=broker: enable leader/standby HA using this Kubernetes Lease name (requires running in-cluster with RBAC for coordination.k8s.io leases)")
		advertiseAddr    = flag.String("advertise-addr", "", "--role=broker with --ha-lease: this pod's address standbys replicate from (default $POD_IP plus the --listen-addr port)")
		haService        = flag.String("ha-service", "", "--role=broker with --ha-lease: selector-less Service whose EndpointSlice the leader points at itself, so clients reach only the leader")
		showVersion      = flag.Bool("version", false, "print the version and exit")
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

	if *collectorID == "" {
		host, _ := os.Hostname()
		*collectorID = host
	}

	clientTLS, err := tlsutil.Client(*tlsFiles)
	if err != nil {
		slog.Error("invalid TLS configuration", "err", err)
		os.Exit(1)
	}
	brokerTLS = clientTLS

	health, err := healthz.Start(*healthAddr)
	if err != nil {
		slog.Error("start health server failed", "health_addr", *healthAddr, "err", err)
		os.Exit(1)
	}
	defer health.Close()

	switch *role {
	case "broker":
		serverTLS, err := tlsutil.Server(*tlsFiles, true)
		if err != nil {
			slog.Error("invalid TLS configuration", "err", err)
			os.Exit(1)
		}
		runBroker(brokerConfig{
			listenAddr: *listenAddr, topic: *topic, partitions: *partitions, bufferSize: *bufferSize,
			drainTimeout: *drainTimeout, progressInterval: *progressInterval, visibility: *visibility,
			haLease: *haLease, advertiseAddr: *advertiseAddr, haService: *haService, identity: *collectorID,
			serverTLS: serverTLS, clientTLS: clientTLS,
		}, health)
	case "collector":
		if *group == "" {
			if err := validateShardCount(*shardCount); err != nil {
				slog.Error("invalid --shard-count", "err", err)
				os.Exit(1)
			}
		}
		cfg := collectorConfig{
			id: *collectorID, brokerAddr: *brokerAddr, topic: *topic,
			partitions: *partitions, bufferSize: *bufferSize,
			shardIndex: *shardIndex, shardCount: *shardCount,
			group: *group, session: *sessionTimeout,
			apiAddr: *apiAddr, batchSize: collector.ClampBatchSize(*batchSize),
			progressInterval: *progressInterval, apiTLS: clientTLS,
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

type brokerConfig struct {
	listenAddr, topic                          string
	partitions, bufferSize                     int
	drainTimeout, progressInterval, visibility time.Duration
	haLease, advertiseAddr, identity           string
	haService                                  string
	serverTLS, clientTLS                       *tls.Config
}

func runBroker(cfg brokerConfig, health *healthz.Server) {
	log := slog.With("component", "broker")
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var elector ha.Elector
	var lease *ha.LeaseElector
	var nodeRef atomic.Pointer[brokerha.Node]
	var podIP string
	var mqPort int
	if cfg.haLease != "" {
		_, port, _ := net.SplitHostPort(cfg.listenAddr)
		mqPort, _ = strconv.Atoi(port)
		podIP = os.Getenv("POD_IP")
		addr := cfg.advertiseAddr
		if addr == "" {
			addr = net.JoinHostPort(podIP, port)
		}
		// Per-process identity plus eligibility: a restarted broker (empty
		// in-memory queue) must not reclaim the lease from a standby that
		// holds every unacknowledged message (see ha.Config.Eligible).
		cfg.identity = ha.ProcessIdentity(cfg.identity)
		e, err := ha.NewLeaseElector(ha.Config{Name: cfg.haLease, Namespace: os.Getenv("POD_NAMESPACE"), Identity: cfg.identity, Address: addr,
			Eligible: func(epoch int64) bool { n := nodeRef.Load(); return n != nil && n.SyncedEpoch() >= epoch }})
		if err != nil {
			log.Error("ha setup failed", "err", err)
			os.Exit(1)
		}
		elector, lease = e, e
	}

	node, err := brokerha.Start(ctx, brokerha.Config{
		ListenAddr: cfg.listenAddr, Topic: cfg.topic, Partitions: cfg.partitions, BufferSize: cfg.bufferSize,
		VisibilityTimeout: cfg.visibility, ServerTLS: cfg.serverTLS, ClientTLS: cfg.clientTLS,
		Elector: elector, Identity: cfg.identity, Log: log,
	})
	if err != nil {
		log.Error("listen failed", "listen_addr", cfg.listenAddr, "err", err)
		os.Exit(1)
	}
	nodeRef.Store(node)
	broker := node.Broker()
	log.Info("broker listening", "addr", node.Addr(), "topic", cfg.topic, "partitions", cfg.partitions, "buffer_size", cfg.bufferSize,
		"visibility_timeout", cfg.visibility, "drain_timeout", cfg.drainTimeout, "ha", cfg.haLease != "", "tls", cfg.serverTLS != nil, "version", version.Version)

	// Readiness = "healthy": a serving leader, or (HA) a standby holding a
	// complete copy of the leader's state. Routing is *not* done by
	// readiness - a permanently unready standby would stall every
	// Deployment rollout - but by the leader pointing the selector-less
	// broker Service's EndpointSlice at itself (re-asserted every 2s).
	readyLoop := func() {
		t := time.NewTicker(250 * time.Millisecond)
		defer t.Stop()
		lastPublish := time.Time{}
		for {
			serving := node.Serving()
			health.SetReady((serving && !broker.Draining()) || (!serving && node.StandbySynced()))
			if serving && lease != nil && cfg.haService != "" && time.Since(lastPublish) > 2*time.Second {
				pctx, cancel := context.WithTimeout(ctx, 2*time.Second)
				if err := lease.PublishLeaderEndpoint(pctx, cfg.haService, podIP, "mq", mqPort); err != nil {
					log.Warn("publish leader endpoint failed; retrying", "service", cfg.haService, "err", err)
				} else {
					lastPublish = time.Now()
				}
				cancel()
			}
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			}
		}
	}
	go readyLoop()

	stats := func() []mq.Stats {
		t, err := broker.Topic(cfg.topic)
		if err != nil {
			return nil
		}
		return t.Stats()
	}
	health.Handle("GET /stats", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"partitions": stats(), "groups": broker.Groups(), "leader": node.Serving(), "in_sync_standbys": node.InSyncStandbys()})
	})
	reg := metrics.New()
	reg.NewGaugeFunc("gpu_telemetry_broker_leader", "1 if this broker is the serving leader.", func() float64 { return b2f(node.Serving()) })
	reg.NewGaugeFunc("gpu_telemetry_broker_in_sync_standbys", "Standbys replicating synchronously from this leader.", func() float64 { return float64(node.InSyncStandbys()) })
	reg.NewGaugeFunc("gpu_telemetry_broker_standby_synced", "1 if this standby holds a complete copy of the leader's state.", func() float64 { return b2f(node.StandbySynced()) })
	reg.NewGaugeFunc("gpu_telemetry_broker_pending_messages", "Buffered plus in-flight messages across all topics.", func() float64 { return float64(broker.Pending()) })
	reg.NewGaugeFunc("gpu_telemetry_build_info", "Always 1; see the version label in logs.", func() float64 { return 1 })
	health.Handle("GET /metrics", reg.Handler(func(w io.Writer) { writePrometheus(w, cfg.topic, stats(), broker.Draining()) }))
	health.StartSelfBeat(healthz.DefaultLivenessWindow / 3)

	var lastPublished uint64
	progress := logging.StartProgress(log, cfg.progressInterval, "broker stats", func(elapsed time.Duration) []any {
		t := sumStats(stats())
		rate := logging.Rate(int64(t.Published-lastPublished), elapsed)
		lastPublished = t.Published
		return []any{"leader", node.Serving(), "in_sync_standbys", node.InSyncStandbys(), "buffered", t.Buffered, "in_flight", t.InFlight,
			"published", t.Published, "delivered", t.Delivered, "acked", t.Acked, "nacked", t.Nacked, "redelivered", t.Redelivered, "publish_rate_per_s", rate}
	})

	select {
	case <-ctx.Done():
	case <-node.Lost:
		// Lost leadership while serving: exit so Kubernetes restarts this
		// pod as a fresh standby (see internal/brokerha).
		log.Error("lost broker leadership; exiting to restart as standby")
		progress.Stop()
		_ = node.Close()
		os.Exit(1)
	}
	stop() // a second SIGTERM/SIGINT now kills the process immediately

	// Graceful drain: readiness off, refuse new publishes, keep serving
	// fetches/acks until every message is delivered *and acked* or the
	// drain timeout passes. In HA mode a standby already holds everything
	// unacked, so the drain mostly shortens the time to a clean handover.
	health.SetReady(false)
	if cfg.drainTimeout > 0 && node.Serving() {
		broker.StartDraining()
		pending := broker.Pending()
		log.Info("broker draining", "pending", pending, "drain_timeout", cfg.drainTimeout)
		drainCtx, cancel := context.WithTimeout(context.Background(), cfg.drainTimeout)
		start := time.Now()
		err := broker.WaitDrained(drainCtx, 50*time.Millisecond)
		cancel()
		if err != nil {
			log.Warn("drain timed out", "remaining", broker.Pending(), "waited", time.Since(start), "replicated_to_standby", node.InSyncStandbys() > 0)
		} else {
			log.Info("broker drained", "drained", pending, "took", time.Since(start))
		}
	}
	progress.Stop()
	log.Info("broker shutting down", "stats", sumStats(stats()))
	if err := node.Close(); err != nil {
		log.Warn("broker close failed", "err", err)
	}
}

func b2f(b bool) float64 {
	if b {
		return 1
	}
	return 0
}

// writePrometheus renders per-partition queue stats in Prometheus text
// exposition format (gauges for depth/in-flight/capacity, counters for the
// rest).
func writePrometheus(w io.Writer, topic string, stats []mq.Stats, draining bool) {
	type metric struct {
		name, help, typ string
		value           func(mq.Stats) float64
	}
	ms := []metric{
		{"gpu_telemetry_mq_buffered_messages", "Messages ready for delivery in the partition (queue depth).", "gauge", func(s mq.Stats) float64 { return float64(s.Buffered) }},
		{"gpu_telemetry_mq_inflight_messages", "Messages delivered and awaiting ack.", "gauge", func(s mq.Stats) float64 { return float64(s.InFlight) }},
		{"gpu_telemetry_mq_capacity_messages", "Partition buffer capacity.", "gauge", func(s mq.Stats) float64 { return float64(s.Capacity) }},
		{"gpu_telemetry_mq_published_total", "Messages enqueued (highest offset).", "counter", func(s mq.Stats) float64 { return float64(s.Published) }},
		{"gpu_telemetry_mq_delivered_total", "Deliveries, including redeliveries.", "counter", func(s mq.Stats) float64 { return float64(s.Delivered) }},
		{"gpu_telemetry_mq_acked_total", "Messages acknowledged.", "counter", func(s mq.Stats) float64 { return float64(s.Acked) }},
		{"gpu_telemetry_mq_nacked_total", "Messages negatively acknowledged.", "counter", func(s mq.Stats) float64 { return float64(s.Nacked) }},
		{"gpu_telemetry_mq_redelivered_total", "Messages redelivered after a visibility timeout or consumer loss.", "counter", func(s mq.Stats) float64 { return float64(s.Redelivered) }},
		{"gpu_telemetry_mq_dropped_total", "Always 0 since in-flight tracking (kept for dashboards).", "counter", func(s mq.Stats) float64 { return float64(s.Dropped) }},
	}
	for _, m := range ms {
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
		t.InFlight += s.InFlight
		t.Capacity += s.Capacity
		t.Published += s.Published
		t.Delivered += s.Delivered
		t.Acked += s.Acked
		t.Nacked += s.Nacked
		t.Redelivered += s.Redelivered
		t.Dropped += s.Dropped
	}
	return t
}

type collectorConfig struct {
	id, brokerAddr, topic  string
	partitions, bufferSize int
	shardIndex, shardCount int
	group                  string
	session                time.Duration
	apiAddr                string
	batchSize              int
	progressInterval       time.Duration
	apiTLS                 *tls.Config
}

func runCollector(cfg collectorConfig, health *healthz.Server) {
	log := slog.With("component", "collector", "collector_id", cfg.id)
	label := fmt.Sprintf("collector[%s]", cfg.id)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	health.StartSelfBeat(healthz.DefaultLivenessWindow / 3)

	writer := store.NewHTTPWriterTLS(cfg.apiAddr, 5*time.Second, cfg.apiTLS)
	stats := &collector.Counters{}
	reg := metrics.New()
	for _, c := range []struct {
		name, help string
		v          func() int64
	}{
		{"gpu_telemetry_collector_processed_total", "Entries stored.", stats.Processed.Load},
		{"gpu_telemetry_collector_malformed_total", "Messages dropped as malformed.", stats.Malformed.Load},
		{"gpu_telemetry_collector_write_errors_total", "Entries whose store write failed (retried).", stats.WriteErrors.Load},
		{"gpu_telemetry_collector_unconfirmed_total", "Entries whose store write and nack both failed, left to broker redelivery; lost only if the broker lost them too.", stats.Unconfirmed.Load},
		{"gpu_telemetry_collector_batches_total", "Batches processed.", stats.Batches.Load},
	} {
		v := c.v
		reg.NewCounterFunc(c.name, c.help, func() float64 { return float64(v()) })
	}
	assigned := reg.NewGauge("gpu_telemetry_collector_assigned_partitions", "Partitions this collector currently consumes.")
	health.Handle("GET /metrics", reg.Handler())

	var lastProcessed int64
	progress := logging.StartProgress(log, cfg.progressInterval, "collector progress", func(elapsed time.Duration) []any {
		p := stats.Processed.Load()
		rate := logging.Rate(p-lastProcessed, elapsed)
		lastProcessed = p
		return []any{"processed", p, "malformed", stats.Malformed.Load(), "write_errors", stats.WriteErrors.Load(),
			"unconfirmed", stats.Unconfirmed.Load(), "batches", stats.Batches.Load(), "rate_per_s", rate}
	})
	defer progress.Stop()

	member := ""
	if cfg.group != "" {
		member = collector.MemberID(cfg.id)
	}
	log.Info("collector starting", "mode", map[bool]string{true: "group", false: "static"}[cfg.group != ""], "group", cfg.group,
		"shard_index", cfg.shardIndex, "shard_count", cfg.shardCount, "api_addr", cfg.apiAddr, "tls", cfg.apiTLS != nil, "version", version.Version)

	for ctx.Err() == nil {
		client, err := dialBrokerWithRetry(ctx, cfg.brokerAddr, label, health)
		if err != nil {
			break // ctx cancelled while waiting
		}
		numPartitions, err := client.EnsureTopic(ctx, cfg.topic, cfg.partitions, cfg.bufferSize)
		if err != nil {
			_ = client.Close()
			if mq.IsConnectionLost(err) || ctx.Err() != nil {
				health.SetReady(false)
				log.Warn("broker connection lost while ensuring topic; reconnecting", "err", err)
				continue
			}
			log.Error("ensure topic failed", "topic", cfg.topic, "err", err)
			os.Exit(1)
		}
		health.SetReady(true)

		if cfg.group != "" {
			err = collector.RunGroup(ctx, collector.GroupConfig{
				Client: client, Group: cfg.group, Topic: cfg.topic, Member: member, Session: cfg.session,
				Writer: writer, Log: log, Health: health, Stats: stats, BatchSize: cfg.batchSize,
				OnAssignment: func(_ int64, p []int) { assigned.Set(float64(len(p))) },
			})
		} else {
			err = runStatic(ctx, cfg, client, numPartitions, writer, log, health, stats, assigned)
		}
		_ = client.Close()
		if ctx.Err() != nil {
			break
		}
		log.Warn("broker connection lost; reconnecting", "err", err)
		health.SetReady(false)
	}
	health.SetReady(false)
	log.Info("shutting down", "processed", stats.Processed.Load(), "malformed", stats.Malformed.Load(), "write_errors", stats.WriteErrors.Load(), "unconfirmed", stats.Unconfirmed.Load())
}

// runStatic consumes the partitions mq.AssignPartitions gives this shard
// until ctx is done (nil) or the connection is lost (the error).
func runStatic(ctx context.Context, cfg collectorConfig, client *mq.Client, numPartitions int, writer store.Writer, log *slog.Logger, health *healthz.Server, stats *collector.Counters, assigned *metrics.Gauge) error {
	parts := mq.AssignPartitions(numPartitions, cfg.shardIndex, cfg.shardCount)
	assigned.Set(float64(len(parts)))
	if len(parts) == 0 {
		log.Info("owns zero partitions; idling", "shard_index", cfg.shardIndex, "shard_count", cfg.shardCount, "num_partitions", numPartitions)
		<-ctx.Done()
		return nil
	}
	log.Info("consuming partitions", "partitions", parts, "topic", cfg.topic, "num_partitions", numPartitions,
		"shard_index", cfg.shardIndex, "shard_count", cfg.shardCount, "batch_size", cfg.batchSize)
	var wg sync.WaitGroup
	errc := make(chan error, len(parts))
	for _, p := range parts {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			pc := &collector.PartitionConsumer{
				Consumer: client.NewConsumer(cfg.topic, p, fmt.Sprintf("%s-p%d", cfg.id, p)),
				Writer:   writer, Log: log.With("partition", p), Health: health, Stats: stats, BatchSize: cfg.batchSize,
			}
			if err := pc.Run(ctx); err != nil {
				errc <- err
			}
		}(p)
	}
	wg.Wait()
	close(errc)
	for err := range errc {
		return err
	}
	return nil
}
