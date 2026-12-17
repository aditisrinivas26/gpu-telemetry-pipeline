// Command loadgen is the repeatable load-test harness for the pipeline.
//
// --mode=pipeline (default) runs a complete pipeline in one process, wired
// together over real loopback TCP exactly as the deployed components are:
// the mq broker (mq.Listen, net/rpc), N collectors running the production
// consume loop (internal/collector.PartitionConsumer, the same code
// cmd/collector runs) posting batches through store.HTTPWriter to the real
// API ingest handler (internal/apiserver), backed by a MemoryStore or, with
// --wal, a WAL-backed PersistentStore (fsync per batch). Producers publish
// synthetic DCGM rows with PublishBatch. It reports publish throughput,
// end-to-end (published -> stored) throughput, and memory, as text and as
// one JSON line for scripting.
//
// --mode=publish only produces, against an external broker
// (--broker-addr), e.g. one reached by `kubectl port-forward` - useful to
// measure a deployed broker's ingest ceiling.
//
// Examples:
//
//	go run ./cmd/loadgen --messages=1000000
//	go run ./cmd/loadgen --bytes=2GB --gpus=10000 --wal
//	go run ./cmd/loadgen --rate=50000 --duration=30s
//	go run ./cmd/loadgen --mode=publish --broker-addr=localhost:9090 --duration=20s
//
// Everything runs on one machine, so absolute numbers are an upper bound
// for a single broker/API pair on that machine with zero network latency;
// see docs/DESIGN_ANALYSIS.md for how they translate to a cluster.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"gputelemetry/internal/apiserver"
	"gputelemetry/internal/collector"
	"gputelemetry/internal/mq"
	"gputelemetry/internal/store"
	"gputelemetry/internal/telemetry"
)

type config struct {
	mode         string
	brokerAddr   string
	messages     int64
	bytes        int64
	duration     time.Duration
	rate         int64
	producers    int
	publishBatch int
	collectors   int
	partitions   int
	bufferSize   int
	batchSize    int
	gpus         int
	maxSamples   int
	wal          bool
	walDir       string
	topic        string
}

// result is the machine-readable summary (one JSON line on stdout).
type result struct {
	Mode               string  `json:"mode"`
	Published          int64   `json:"published"`
	PublishedBytes     int64   `json:"published_bytes"`
	Stored             int64   `json:"stored"`
	PublishSeconds     float64 `json:"publish_seconds"`
	EndToEndSeconds    float64 `json:"end_to_end_seconds"`
	PublishMsgsPerSec  float64 `json:"publish_msgs_per_sec"`
	EndToEndMsgsPerSec float64 `json:"end_to_end_msgs_per_sec"`
	EndToEndMBPerSec   float64 `json:"end_to_end_mb_per_sec"`
	Producers          int     `json:"producers"`
	PublishBatch       int     `json:"publish_batch"`
	Collectors         int     `json:"collectors"`
	Partitions         int     `json:"partitions"`
	CollectorBatch     int     `json:"collector_batch"`
	GPUs               int     `json:"gpus"`
	WAL                bool    `json:"wal"`
	WALBytes           int64   `json:"wal_bytes,omitempty"`
	HeapInUseMB        float64 `json:"heap_inuse_mb"`
	TotalAllocMB       float64 `json:"total_alloc_mb"`
	NumGC              uint32  `json:"num_gc"`
	GOMAXPROCS         int     `json:"gomaxprocs"`
	TargetRate         int64   `json:"target_rate,omitempty"`
}

func main() {
	var cfg config
	var bytesFlag string
	flag.StringVar(&cfg.mode, "mode", "pipeline", `"pipeline" (self-contained broker+collectors+API) or "publish" (produce only, to --broker-addr)`)
	flag.StringVar(&cfg.brokerAddr, "broker-addr", "localhost:9090", "--mode=publish: broker to publish to")
	flag.Int64Var(&cfg.messages, "messages", 0, "stop after publishing this many messages (0 = use --bytes/--duration; default 200000 if none set)")
	flag.StringVar(&bytesFlag, "bytes", "", "stop after publishing this much encoded row data, e.g. 500MB, 2GB")
	flag.DurationVar(&cfg.duration, "duration", 0, "stop publishing after this long")
	flag.Int64Var(&cfg.rate, "rate", 0, "target total publish rate in msgs/s (0 = as fast as possible)")
	flag.IntVar(&cfg.producers, "producers", 8, "concurrent producer goroutines (each with its own broker connection)")
	flag.IntVar(&cfg.publishBatch, "publish-batch", 100, "messages per PublishBatch RPC (1 = per-message Publish, the streamer's path)")
	flag.IntVar(&cfg.collectors, "collectors", 4, "--mode=pipeline: collector instances (each with its own broker connection and HTTP client)")
	flag.IntVar(&cfg.partitions, "partitions", 10, "topic partitions")
	flag.IntVar(&cfg.bufferSize, "buffer-size", 4096, "per-partition buffer")
	flag.IntVar(&cfg.batchSize, "batch-size", 500, "collector --batch-size")
	flag.IntVar(&cfg.gpus, "gpus", 152, "distinct GPUs (partition keys) in the synthetic data")
	flag.IntVar(&cfg.maxSamples, "max-samples-per-gpu", store.DefaultMaxSamplesPerGPU, "API store retention per GPU")
	flag.BoolVar(&cfg.wal, "wal", false, "--mode=pipeline: back the API store with a WAL (fsync per ingest batch)")
	flag.StringVar(&cfg.walDir, "wal-dir", "", "directory for the --wal file (default: a temp dir, removed afterwards)")
	flag.StringVar(&cfg.topic, "topic", "gpu-telemetry", "topic name")
	cpuProfile := flag.String("cpuprofile", "", "write a CPU profile of the run to this file (inspect with go tool pprof)")
	memProfile := flag.String("memprofile", "", "write an allocation profile at the end of the run to this file")
	flag.Parse()

	if *cpuProfile != "" {
		f, err := os.Create(*cpuProfile)
		if err != nil {
			fatal(err)
		}
		if err := pprof.StartCPUProfile(f); err != nil {
			fatal(err)
		}
		defer func() { pprof.StopCPUProfile(); _ = f.Close() }()
	}

	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn})))

	if bytesFlag != "" {
		n, err := parseBytes(bytesFlag)
		if err != nil {
			fatal(err)
		}
		cfg.bytes = n
	}
	if cfg.messages == 0 && cfg.bytes == 0 && cfg.duration == 0 {
		cfg.messages = 200_000
	}
	if cfg.producers < 1 || cfg.collectors < 1 || cfg.partitions < 1 || cfg.gpus < 1 {
		fatal(errors.New("--producers, --collectors, --partitions and --gpus must be >= 1"))
	}
	cfg.publishBatch = max(1, min(cfg.publishBatch, mq.MaxBatchMessages))
	cfg.batchSize = collector.ClampBatchSize(cfg.batchSize)

	var res result
	var err error
	switch cfg.mode {
	case "pipeline":
		res, err = runPipeline(cfg)
	case "publish":
		res, err = runPublishOnly(cfg)
	default:
		err = fmt.Errorf("unknown --mode %q", cfg.mode)
	}
	if err != nil {
		fatal(err)
	}
	printResult(os.Stderr, res)
	_ = json.NewEncoder(os.Stdout).Encode(res)
	if *memProfile != "" {
		f, err := os.Create(*memProfile)
		if err != nil {
			fatal(err)
		}
		_ = pprof.Lookup("allocs").WriteTo(f, 0)
		_ = f.Close()
	}
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "loadgen:", err)
	os.Exit(1)
}

func parseBytes(s string) (int64, error) {
	s = strings.ToUpper(strings.TrimSpace(s))
	mult := int64(1)
	for _, u := range []struct {
		suffix string
		m      int64
	}{{"GB", 1 << 30}, {"MB", 1 << 20}, {"KB", 1 << 10}, {"B", 1}} {
		if strings.HasSuffix(s, u.suffix) {
			mult = u.m
			s = strings.TrimSuffix(s, u.suffix)
			break
		}
	}
	f, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
	if err != nil || f <= 0 {
		return 0, fmt.Errorf("invalid --bytes %q", s)
	}
	return int64(f * float64(mult)), nil
}

// generator produces unique synthetic rows: GPU i%gpus, with a strictly
// increasing timestamp per GPU, so the store's (uuid, metric, timestamp)
// dedup never collapses two of them and "stored" counts are exact.
type generator struct {
	gpus  int
	seq   atomic.Int64
	base  time.Time
	hosts []string
	uuids []string
}

func newGenerator(gpus int) *generator {
	g := &generator{gpus: gpus, base: time.Now().UTC()}
	for i := 0; i < gpus; i++ {
		g.hosts = append(g.hosts, fmt.Sprintf("loadgen-host-%04d", i/8))
		g.uuids = append(g.uuids, fmt.Sprintf("GPU-loadgen-%08d", i))
	}
	return g
}

func (g *generator) next() (key string, data []byte) {
	n := g.seq.Add(1) - 1
	gpu := int(n % int64(g.gpus))
	row := telemetry.Row{
		Timestamp:  g.base.Add(time.Duration(n) * time.Microsecond).Format(time.RFC3339Nano),
		MetricName: "DCGM_FI_DEV_GPU_UTIL",
		GPUID:      strconv.Itoa(gpu % 8),
		Device:     "nvidia" + strconv.Itoa(gpu%8),
		UUID:       g.uuids[gpu],
		ModelName:  "NVIDIA H100 80GB HBM3",
		Hostname:   g.hosts[gpu],
		Value:      strconv.Itoa(int(n % 100)),
		LabelsRaw:  `DCGM_FI_DRIVER_VERSION="535.129.03"`,
	}
	data, _ = row.Encode()
	return row.Hostname + "/" + row.GPUID, data
}

// produce runs cfg.producers publishers until the message/byte/duration
// budget is spent, returning messages and bytes published.
func produce(ctx context.Context, cfg config, addr string, gen *generator) (int64, int64, time.Duration, error) {
	var published, pubBytes atomic.Int64
	var firstErr error
	var errOnce sync.Once
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	if cfg.duration > 0 {
		var c2 context.CancelFunc
		ctx, c2 = context.WithTimeout(ctx, cfg.duration)
		defer c2()
	}

	// Rate limiting: each producer gets rate/producers msgs/s, enforced per
	// batch by sleeping until that batch's scheduled time.
	var perProducerInterval time.Duration
	if cfg.rate > 0 {
		perProducerRate := float64(cfg.rate) / float64(cfg.producers)
		perProducerInterval = time.Duration(float64(time.Second) * float64(cfg.publishBatch) / perProducerRate)
	}

	budgetLeft := func() bool {
		if cfg.messages > 0 && published.Load() >= cfg.messages {
			return false
		}
		if cfg.bytes > 0 && pubBytes.Load() >= cfg.bytes {
			return false
		}
		return ctx.Err() == nil
	}

	start := time.Now()
	var wg sync.WaitGroup
	for p := 0; p < cfg.producers; p++ {
		client, err := mq.Dial(addr)
		if err != nil {
			return 0, 0, 0, err
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer client.Close()
			batch := make([]mq.KeyValue, 0, cfg.publishBatch)
			next := time.Now()
			for budgetLeft() {
				batch = batch[:0]
				var size int64
				for len(batch) < cfg.publishBatch {
					k, v := gen.next()
					batch = append(batch, mq.KeyValue{Key: k, Value: v})
					size += int64(len(v))
				}
				var err error
				if cfg.publishBatch == 1 {
					_, _, err = client.Publish(ctx, cfg.topic, batch[0].Key, batch[0].Value)
				} else {
					_, err = client.PublishBatch(ctx, cfg.topic, batch)
				}
				if err != nil {
					if ctx.Err() == nil {
						errOnce.Do(func() { firstErr = err; cancel() })
					}
					return
				}
				published.Add(int64(len(batch)))
				pubBytes.Add(size)
				if perProducerInterval > 0 {
					next = next.Add(perProducerInterval)
					if d := time.Until(next); d > 0 {
						time.Sleep(d)
					}
				}
			}
		}()
	}
	wg.Wait()
	return published.Load(), pubBytes.Load(), time.Since(start), firstErr
}

func runPublishOnly(cfg config) (result, error) {
	gen := newGenerator(cfg.gpus)
	n, b, took, err := produce(context.Background(), cfg, cfg.brokerAddr, gen)
	if err != nil {
		return result{}, err
	}
	return finish(cfg, result{Mode: "publish", Published: n, PublishedBytes: b, PublishSeconds: took.Seconds(),
		PublishMsgsPerSec: float64(n) / took.Seconds()}), nil
}

func runPipeline(cfg config) (result, error) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Broker.
	broker := mq.NewBroker()
	if _, err := broker.CreateTopic(cfg.topic, cfg.partitions, cfg.bufferSize); err != nil {
		return result{}, err
	}
	brokerSrv, err := mq.Listen("127.0.0.1:0", broker, cfg.partitions, cfg.bufferSize)
	if err != nil {
		return result{}, err
	}
	defer brokerSrv.Close()

	// API store + ingest handler on a real listener.
	var st interface {
		store.Reader
		store.Writer
	}
	var walPath string
	var closeStore func() error = func() error { return nil }
	if cfg.wal {
		dir := cfg.walDir
		if dir == "" {
			dir, err = os.MkdirTemp("", "loadgen-wal-")
			if err != nil {
				return result{}, err
			}
			defer os.RemoveAll(dir)
		}
		walPath = filepath.Join(dir, "loadgen.wal")
		_ = os.Remove(walPath)
		ps, _, err := store.NewPersistentStore(walPath, store.WithMaxSamplesPerGPU(cfg.maxSamples))
		if err != nil {
			return result{}, err
		}
		st, closeStore = ps, ps.Close
	} else {
		st = store.NewMemoryStore(store.WithMaxSamplesPerGPU(cfg.maxSamples))
	}
	defer func() { _ = closeStore() }()
	apiLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return result{}, err
	}
	apiSrv := &http.Server{Handler: apiserver.New(st, st, ""), ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = apiSrv.Serve(apiLn) }()
	defer apiSrv.Close()
	apiURL := "http://" + apiLn.Addr().String()

	// Collectors: same shard assignment and consume loop as cmd/collector.
	stats := &collector.Counters{}
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	var cwg sync.WaitGroup
	for i := 0; i < cfg.collectors; i++ {
		client, err := mq.Dial(brokerSrv.Addr())
		if err != nil {
			return result{}, err
		}
		defer client.Close()
		writer := store.NewHTTPWriter(apiURL, 10*time.Second)
		for _, p := range mq.AssignPartitions(cfg.partitions, i, cfg.collectors) {
			pc := &collector.PartitionConsumer{
				Consumer:  client.NewConsumer(cfg.topic, p, fmt.Sprintf("loadgen-c%d-p%d", i, p)),
				Writer:    writer,
				Log:       quiet,
				Stats:     stats,
				BatchSize: cfg.batchSize,
			}
			cwg.Add(1)
			go func() { defer cwg.Done(); _ = pc.Run(ctx) }()
		}
	}

	gen := newGenerator(cfg.gpus)
	start := time.Now()
	n, b, pubTook, err := produce(ctx, cfg, brokerSrv.Addr(), gen)
	if err != nil {
		return result{}, err
	}

	// Wait for the collectors to store everything published.
	lastProgress, stalledSince := int64(-1), time.Now()
	for {
		p := stats.Processed.Load() + stats.Malformed.Load()
		if p >= n {
			break
		}
		if p != lastProgress {
			lastProgress, stalledSince = p, time.Now()
		} else if time.Since(stalledSince) > 30*time.Second {
			return result{}, fmt.Errorf("pipeline stalled: %d/%d stored after 30s without progress (write errors: %d)", p, n, stats.WriteErrors.Load())
		}
		time.Sleep(5 * time.Millisecond)
	}
	e2e := time.Since(start)
	cancel()
	cwg.Wait()

	res := result{
		Mode: "pipeline", Published: n, PublishedBytes: b, Stored: stats.Processed.Load(),
		PublishSeconds: pubTook.Seconds(), EndToEndSeconds: e2e.Seconds(),
		PublishMsgsPerSec: float64(n) / pubTook.Seconds(), EndToEndMsgsPerSec: float64(stats.Processed.Load()) / e2e.Seconds(),
		EndToEndMBPerSec: float64(b) / (1 << 20) / e2e.Seconds(),
		Collectors:       cfg.collectors, CollectorBatch: cfg.batchSize, WAL: cfg.wal,
	}
	if walPath != "" {
		if fi, err := os.Stat(walPath); err == nil {
			res.WALBytes = fi.Size()
		}
	}
	return finish(cfg, res), nil
}

func finish(cfg config, r result) result {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	r.HeapInUseMB = float64(ms.HeapInuse) / (1 << 20)
	r.TotalAllocMB = float64(ms.TotalAlloc) / (1 << 20)
	r.NumGC = ms.NumGC
	r.GOMAXPROCS = runtime.GOMAXPROCS(0)
	r.Producers = cfg.producers
	r.PublishBatch = cfg.publishBatch
	r.Partitions = cfg.partitions
	r.GPUs = cfg.gpus
	r.TargetRate = cfg.rate
	return r
}

func printResult(w io.Writer, r result) {
	fmt.Fprintf(w, "mode=%s gomaxprocs=%d producers=%d publish_batch=%d partitions=%d gpus=%d\n",
		r.Mode, r.GOMAXPROCS, r.Producers, r.PublishBatch, r.Partitions, r.GPUs)
	fmt.Fprintf(w, "published  %d msgs, %.1f MB in %.2fs  ->  %.0f msgs/s\n",
		r.Published, float64(r.PublishedBytes)/(1<<20), r.PublishSeconds, r.PublishMsgsPerSec)
	if r.Mode == "pipeline" {
		fmt.Fprintf(w, "stored     %d entries end-to-end in %.2fs  ->  %.0f msgs/s, %.1f MB/s  (collectors=%d batch=%d wal=%v)\n",
			r.Stored, r.EndToEndSeconds, r.EndToEndMsgsPerSec, r.EndToEndMBPerSec, r.Collectors, r.CollectorBatch, r.WAL)
		if r.WALBytes > 0 {
			fmt.Fprintf(w, "wal        %.1f MB on disk\n", float64(r.WALBytes)/(1<<20))
		}
	}
	fmt.Fprintf(w, "memory     heap in use %.0f MB, total allocated %.0f MB, %d GCs\n", r.HeapInUseMB, r.TotalAllocMB, r.NumGC)
}
