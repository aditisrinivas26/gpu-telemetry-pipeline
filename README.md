# Elastic GPU Telemetry Pipeline

A telemetry pipeline for an AI cluster: **Streamers** replay DCGM GPU
metrics from CSV (or scrape NVIDIA dcgm-exporter), a **custom message
queue** (no Kafka/RabbitMQ/ZeroMQ) carries them to **Collectors**, which
validate them and write them to the **API Gateway**'s store, which serves
them over REST with an auto-generated OpenAPI spec. Go standard library
only: `go.mod` has no dependencies.

```
┌───────────┐ publish ┌─────────────────┐  fetch  ┌───────────┐  POST  ┌──────────────┐  REST  ┌────────┐
│ Streamer  │ ──────▶ │     Broker      │ ──────▶ │ Collector │ ─────▶ │ API gateway  │ ◀───── │ client │
│  (1..10)  │ net/rpc │  (internal/mq)  │   ack   │  (1..10)  │  HTTP  │ store + WAL  │        └────────┘
└───────────┘         │  N partitions   │ net/rpc └───────────┘        │              │
                      │ [+ standby]     │                              │ [+ replicas] │
                      └─────────────────┘                              └──────────────┘
 cmd/streamer          cmd/collector              cmd/collector          cmd/api
                       --role=broker              --role=collector
```

The default install is the simple single-node shape above. Brackets mark
what the production overlay adds: a standby broker, and api replicas with
synchronous replication. Both are opt-in; see
[Production deployment](#production-deployment).

**Contents**
1. [Architecture & design trade-offs](#architecture--design-trade-offs)
2. [Build & run](#build--run)
3. [User workflow & API examples](#user-workflow--api-examples)
4. [Repository layout](#repository-layout)
5. [AI-assisted development workflow](#ai-assisted-development-workflow)

Deeper documents:
- [docs/DESIGN_ANALYSIS.md](docs/DESIGN_ANALYSIS.md): logging, graceful
  shutdown, blue/green and Envoy, security and OIDC, gRPC vs `net/rpc`,
  scale and load tests, dynamic scaling and FIFO ordering, with every
  measured number.
- [docs/PRODUCTION.md](docs/PRODUCTION.md): the production shape, HA limits,
  security, scaling, metrics, upgrades, backup and a runbook.
- [PROMPTS_LOG.md](PROMPTS_LOG.md): every prompt used to build this,
  verbatim.

## Architecture & design trade-offs

### Components

| Component | Binary | What it does | State |
|---|---|---|---|
| Streamer | `cmd/streamer` | Replays its shard of the CSV (or scrapes dcgm-exporter) and publishes each row, keyed `hostname/gpu_id` | Stateless |
| Broker | `cmd/collector --role=broker` | Hosts the custom queue: topic `telemetry`, N partitions, at-least-once delivery | In memory (replicated to a standby in HA mode) |
| Collector | `cmd/collector --role=collector` | Fetches batches, validates rows, writes them to the API, then acks | Stateless |
| API gateway | `cmd/api` | Owns the store (in memory, optional fsync'd WAL); serves REST queries and the internal ingest endpoint | WAL on a PVC (one per replica in HA mode) |

There is no separate `cmd/broker`: the project layout calls for three
commands, and the broker is conceptually "where collectors consume from",
so it is a role of the collector binary.

### Custom message queue (`internal/mq`)

A from-scratch library with a Kafka-like model, plus a thin network layer
on the standard library's `net/rpc` (gob over TCP).

- **Topics and partitions.** A topic is split into a fixed number of
  partitions. Messages go to a partition by an FNV-1a hash of their key
  (`hostname/gpu_id`), so all telemetry for one GPU lands on one partition
  and is delivered in order.
- **A bounded queue per partition.** Each partition is a mutex-guarded
  *ready* queue, capped at `pipeline.bufferSize`, plus an *in-flight* map of
  delivered but unacknowledged messages. `Publish` blocks while the ready
  queue is full, so a slow consumer pushes back on producers instead of
  growing memory. It isn't a Go channel because replication snapshots and
  failover need to read pending messages without consuming them.
- **At-least-once delivery.** A delivered message stays in flight until the
  consumer `Ack`s it, or `Nack`s it to have it redelivered immediately.
  If neither arrives within the **visibility timeout**
  (`--visibility-timeout`, default 30 s), for example because the consumer
  crashed, the broker redelivers the message itself. Redeliveries go to the
  front of the queue in offset order, so a retried message isn't overtaken
  by newer ones (`TestCrashedConsumerBatchIsRedelivered`).
- **Ordered, gapless offsets.** Offsets are assigned under the partition
  lock in delivery order, even with many concurrent publishers, and an
  abandoned publish never burns one
  (`TestOffsetsMatchDeliveryOrderUnderConcurrentPublishers`). Why per-GPU
  ordering rather than strict FIFO is the right guarantee is covered in
  [docs/DESIGN_ANALYSIS.md](docs/DESIGN_ANALYSIS.md) section 7.
- **Consumer groups.** Collectors can `JoinGroup`, `Heartbeat` and
  `LeaveGroup`. The broker assigns partitions round-robin and rebalances
  whenever membership changes. Fetches carry the group generation, so a
  member that was replaced can't keep consuming (`ErrNotAssigned`,
  `ErrUnknownMember`). A member that misses heartbeats for the session
  timeout (default 15 s) is removed, and its in-flight messages are released
  for redelivery at once
  (`TestExpiredMemberIsReassignedAndItsBatchRedelivered`).
- **Batch RPCs.** `PublishBatch`, `FetchBatch`, `AckBatch` and `NackBatch`
  spread the ~100 µs `net/rpc` round trip over up to 4,096 messages.
  `FetchBatch` long-polls for the first message, then takes what is already
  queued without waiting for the batch to fill. This took a partition
  consumer from ~5k to ~385k msgs/s.
- **Context cancellation.** Every blocking call takes a `context.Context`
  and honours cancellation and deadlines.
- **Graceful drain and clean close.** On SIGTERM the broker refuses new
  publishes (`ErrDraining`) but keeps serving fetches and acks, and waits up
  to `--drain-timeout` for collectors to empty both the ready and in-flight
  messages. `Broker.Close()` unblocks every waiting call and stops the
  visibility reapers and the group coordinator. `Server.Close()` closes every
  connection and waits for its handlers to return
  (`TestServerCloseLeavesNoGoroutines`).
- **Optional HA** (`broker.ha.enabled`). A leader and a standby elected
  through a Kubernetes Lease. The leader replicates every publish and ack to
  the standby before answering; see
  [Availability & consistency](#availability--consistency).

### Telemetry Streamer (`internal/telemetry`, `cmd/streamer`)

With `--source=csv` (the default), `telemetry.LoadCSV` reads the file once,
skipping and counting malformed lines. `telemetry.Loop` then replays the
rows forever, wrapping at the end to simulate a continuous feed, and waits
`--interval` between rows. Each row's timestamp is replaced with the current
time in RFC3339Nano. Nanosecond resolution matters: the store dedupes
retries on an exact `(uuid, metric_name, timestamp)` match, so two genuinely
different samples in the same second would otherwise collapse into one. A
row travels as one re-encoded CSV record, so the collector decodes it with
the same `encoding/csv` code.

With `--source=dcgm`, the streamer instead scrapes an NVIDIA dcgm-exporter
(`--dcgm-url`, every `--scrape-interval`). The chart runs it as a DaemonSet
on GPU nodes (`streamer.source: dcgm`).

A lost broker connection is detected (`mq.IsConnectionLost`) and redialed
with backoff; `/healthz` reports not-ready until it reconnects.

### Collector (`internal/collector`, `cmd/collector`)

The consume loop lives in `internal/collector`, so `cmd/loadgen` benchmarks
exactly the code production runs. It works in batches (`--batch-size`,
default 100):
1. Fetch up to N messages.
2. Decode each CSV row and validate it with `store.ParseEntry` (UUID,
   timestamp, numeric value).
3. Write every valid entry with one `POST` of a JSON array: one HTTP
   request, and one fsync when the store has a WAL.
4. Ack the batch.

Two error cases are handled differently on purpose:
- **Malformed rows are acked and counted, not nacked.** A row that fails to
  parse fails the same way every time; nacking it would requeue it straight
  back and livelock the consumer
  (`TestConsumePartitionDropsMalformedWithoutRedelivery`).
- **A failed store write is retried.** The batch is nacked and the consumer
  backs off exponentially (100 ms → 5 s) before fetching again
  (`TestPartitionConsumerBacksOffAndRedeliversOnWriteFailure`).

On SIGTERM the batch in flight is always finished. Fetches run under a
deadline, never a cancelled context, so the broker can't hand a message to
a reply nobody reads.

**Why collectors forward to the API instead of owning the store.**
Collectors are separate pods and the exercise calls for no shared database,
so the API gateway owns the one store that answers reads, and collectors
write to it over HTTP (`store.HTTPWriter` → `POST /internal/v1/telemetry`).
Up to 10 independently scaled collectors therefore feed one consistent
view, and the store logic stays unit-testable without a network.

### Store (`internal/store`)

`store.MemoryStore` is a mutex-guarded map of per-GPU, time-sorted slices.
Writes use binary-search insertion, and range queries use binary search on
both bounds.

- **Bounded retention.** Each GPU keeps at most `--max-samples-per-gpu`
  entries (default 10,000); older entries are evicted first, so a feed that
  runs forever can't grow memory without bound. `SampleCount` isn't reduced
  by eviction, so within one process it counts every sample a GPU reported.
  After a restart it is rebuilt from the compacted WAL and so equals the
  retained count.
- **Idempotent writes.** An entry with the same `(uuid, metric_name,
  timestamp)` as a stored one overwrites it instead of adding a copy, so
  redeliveries and retries don't double-count. Different metrics sampled at
  the same instant are unaffected.
- **Durability** (`--wal-path`, on in the chart via a PVC). `PersistentStore`
  appends each write to a write-ahead log and fsyncs it *before* applying it
  in memory. On startup the WAL is replayed through the same `Put` a live
  write uses, so dedup and retention behave identically. A `flock` makes
  sure only one process writes a WAL. That matters when a replacement pod
  starts before the old one has exited.
- **Corruption-tolerant replay.** Torn, garbage or over-long lines are
  skipped, counted and logged instead of failing startup. A failed append
  truncates the file back to its last good length.
- **Compaction.** `WAL.Compact` rewrites the file down to the retained
  entries: write and fsync a temp file, then atomically rename it into
  place, so a crash leaves either the old file or the new one. It runs after
  every replay and on `--wal-compact-interval` (the chart sets `1h`).
  `PersistentStore` holds one lock across a write's WAL append and its
  in-memory apply, so a compaction can never discard a write that was
  durably appended but not yet applied.

### API Gateway (`internal/apiserver`, `cmd/api`)

Plain `net/http` with Go 1.22+ pattern routing. The endpoints are listed in
[User workflow & API examples](#user-workflow--api-examples).

- **Timeouts.** Read, write and idle timeouts are explicit, so a slow client
  can't hold a connection open indefinitely.
- **Validation.** Bad input returns `400` with `{"error": "..."}`, an unknown
  GPU `404`, and an ambiguous `gpu_id` `409`. A valid window that matches
  nothing returns `200` with `[]`.
- **Ingest limits.** The internal ingest endpoint accepts one entry or an
  array of up to 1,000. A batch is applied with one lock acquisition and,
  with a WAL, one fsync (group commit). Bodies are capped at 4 MiB, with
  `413` beyond that.
- **Authentication.** Public endpoints can require an `X-API-Key`
  (constant-time compared), an OAuth 2.0 / OIDC JWT bearer token validated
  by the stdlib-only `internal/oidc`, or either. With internal TLS enabled,
  ingest also requires a verified client certificate.
- **Graceful shutdown.** `/healthz` fails first, so the pod leaves the
  Service's endpoints. The server keeps serving for `--drain-delay`, drains
  in-flight requests (`--shutdown-timeout`), and only then closes the WAL.
- **Request IDs.** Every response carries an `X-Request-ID`.

**OpenAPI.** The public handlers carry
[swaggo/swag](https://github.com/swaggo/swag) annotations, and `make
openapi` generates `api/swagger.json` and `api/swagger.yaml` from them.
Because the spec is generated from the handlers, it can't drift from the
code. The internal ingest endpoint is deliberately left out of the spec.
`swag` is a codegen tool only, never a runtime dependency.

### Health checks

Every component serves two endpoints. The chart points its readiness
probes at the first and its liveness probes at the second.
- **`/healthz`** answers "should this pod get traffic?". It returns `503`
  until setup finishes, while a streamer or collector is reconnecting to
  the broker, and from the moment a shutdown signal arrives.
- **`/livez`** answers "is this process hung?". Streamers, collectors and
  the broker record a heartbeat at every unit of forward progress (a
  publish, a fetch attempt, a retry). A ticker keeps an idle broker beating.
  `/livez` fails only after 30 s with no heartbeat at all. The api's
  `/livez` calls into the store with a timeout, so it also catches a wedged
  lock.

They are kept separate because a normal broker reconnect legitimately makes
`/healthz` fail. A liveness probe watching it would kill a healthy pod that
is correctly retrying. Streamers and collectors serve health only when
`--health-addr` is set, so several local processes don't fight over a port.
The chart sets it for every component.

### Scaling to 10 streamers and 10 collectors

Both tiers scale independently, by Helm value:

- **Static shards** (the default, `collector.mode: static`).
  `streamer.replicaCount` and `collector.replicaCount` each render one
  single-replica Deployment per shard, with `--shard-index` baked into its
  args.
  - Collector `i` of `K` owns every partition `p` with `p % K == i`
    (`mq.AssignPartitions`).
  - Streamer `i` publishes the rows whose hostname hashes to `i`
    (`telemetry.Shard`), so `K` streamers publish disjoint parts of the
    file with no duplicates.
  - Scaling is a `helm upgrade`; every surviving shard keeps its index.
  - The 1–10 range is enforced by the binaries themselves (a misconfigured
    pod fails loudly) and by the chart (the render fails).
  - A shard that owns nothing, because there are more collectors than
    partitions or more streamers than hosts, logs it, reports ready and
    idles rather than crash-looping.
- **Consumer group** (`collector.mode: group`). Collectors are one
  Deployment, and the broker assigns partitions and rebalances live as
  members join, leave or crash.
  - Because it is a single Deployment, an HPA (CPU) or a KEDA
    `ScaledObject` (queue depth) can drive it (`collector.autoscaling`).
  - Here the cap is the partition count, since extra members would own
    nothing; the chart refuses more.
  - The production overlay allows up to 16 collectors on 32 partitions,
    beyond the exercise's 1–10, because nothing in group mode depends on
    that limit.
- **Streamers in production** run as a DaemonSet, one per GPU node,
  scraping that node's dcgm-exporter.

Partition count (`pipeline.partitions`, default 10) caps consumer
parallelism. Changing it re-hashes keys, so choose it up front.

### Backpressure and memory bounds

Every buffer in the pipeline has a limit:

| Where | Bound | Approximate memory |
|---|---|---|
| Broker queue | `pipeline.bufferSize` ready messages per partition (default 256); `Publish` blocks beyond it | `partitions × bufferSize × ~300 B` |
| RPC batches | 4,096 messages per call | |
| Collector batch | `collector.batchSize` (default 100) | |
| API ingest | 1,000 entries / 4 MiB per request (`413` beyond) | |
| API store | `--max-samples-per-gpu` (default 10,000), oldest evicted | `GPUs × maxSamplesPerGPU × ~450 B` |

A slow collector tier slows the streamers, by design: producers wait rather
than the broker running out of memory. A too-small buffer means a brief
collector hiccup stalls the streamers sharing that partition. The chart
sets `GOMEMLIMIT` from each pod's memory limit, so the Go runtime collects
garbage before the kernel's OOM killer acts.

### Availability & consistency

**Default install (single node).**
- **Broker.** One replica. On SIGTERM it drains, so no message is dropped
  on a graceful restart. A crash loses whatever was still queued, and
  streamers count those rows as publish failures.
- **API.** One replica, with a WAL on a PVC. A write is fsync'd before the
  API acknowledges it, so it survives a restart.
- **Streamers and collectors.** Stateless. Each reconnects on its own when
  the broker comes back. Kubernetes restarts a failed shard with the same
  shard index. A crashed collector's batch is redelivered after the
  visibility timeout.

**Production install** (`values-production.yaml`):
- **Broker.** A leader and a standby, elected through a Kubernetes Lease.
  - The leader replicates every operation to the standby before
    acknowledging a publish.
  - A graceful stop hands over immediately. A crash fails over once the
    lease expires; about 25–30 s of publish failures was measured.
  - The broker Service has no selector. The leader points its EndpointSlice
    at itself, so both pods stay Ready (rollouts and PDBs work) while
    traffic reaches only the leader.
- **API.** A StatefulSet of 3, each replica with its own WAL.
  - The leader writes and replicates synchronously before answering.
  - Standbys serve reads and forward writes to the leader.
- **Takeover.** Only a replica holding a complete, up-to-date copy may take
  over. A restarted leader can't reclaim leadership with empty state.
- **Collectors.** A consumer group, so a crashed collector's partitions are
  reassigned within the session timeout.

**Consistency.**
- **Delivery is at-least-once, end to end.** Duplicates can come from a
  redelivery, a retry or a failover; they are absorbed by the store's
  `(uuid, metric_name, timestamp)` dedup.
- **Ordering.** It is per GPU, through the partition key. Redeliveries are
  absorbed by the time-sorted store.
- **Same-instant writes.** Two writes with the same key but different
  values resolve as last-write-wins. There is no vector clock to tell a
  retry from a new observation that happens to share a timestamp.

The HA design has known limits. They are listed under
[Known limitations](#known-limitations) and explained in
[docs/PRODUCTION.md](docs/PRODUCTION.md) "Limits of the HA design".

### Security

- **Pods** run under the restricted Pod Security Standard: non-root,
  read-only root filesystem, all capabilities dropped, `RuntimeDefault`
  seccomp.
- **Internal mTLS** (`tls.enabled`, cert-manager or an existing Secret)
  covers every internal connection: streamer and collector to broker, and
  standby to leader.
  - The broker requires a client certificate.
  - The api requires one on the ingest endpoint only, so probes and public
    clients still work.
- **Public API** authentication: an API key (`api.auth`), OIDC bearer
  tokens (`api.oidc`), or both.
- **NetworkPolicies** (`networkPolicy.enabled`) restrict who can reach the
  broker, the ingest endpoint and the replication port.
- **Envoy sidecar** (optional, `api.envoy.enabled`): TLS or mTLS at the edge,
  timeouts, retries and access logs, and a hard `403` on `/internal/*`.

See [docs/DESIGN_ANALYSIS.md](docs/DESIGN_ANALYSIS.md) sections 3–4 and
[docs/PRODUCTION.md](docs/PRODUCTION.md) "Security".

### Observability

- **Logs.** JSON logs on every binary through `log/slog`, with
  `--log-level=debug|info|warn|error`:
  - INFO is lifecycle events and periodic progress summaries with rates.
  - DEBUG is per-message and per-request detail.
- **Metrics.** Every component serves Prometheus `/metrics`:
  - queue depth, in-flight and redelivered messages per partition;
  - collector and streamer counters;
  - API request counts and latency per route;
  - HA leader and in-sync-standby gauges.
- **Broker stats.** The broker also serves per-partition stats as JSON on
  `/stats`.
- **Alerts.** The chart can install a PrometheusRule
  (`metrics.prometheusRule.enabled`): no broker leader, no in-sync standby,
  queue backlog, sustained redeliveries, unconfirmed collector batches, and
  API errors.

The full metric list is in [docs/PRODUCTION.md](docs/PRODUCTION.md)
"Observability".

### Performance

Measured on one machine with `make loadtest`, which runs the real broker,
collector loop and API end to end:

| Run | Throughput |
|---|---|
| 1M messages, in memory | about 634k msgs/s end to end |
| 2 GB (12.95M rows), in memory | 654k msgs/s sustained, with bounded memory |
| With the WAL (fsync per batch) | about 72k msgs/s |
| Before batching (one RPC per message) | about 6.3k msgs/s |

The per-call round trip was the bottleneck, not the encoding. Batching
captured about 98% of the available gain without changing transport, so
gRPC is recommended for a streaming consume path rather than as a blanket
rewrite. [docs/DESIGN_ANALYSIS.md](docs/DESIGN_ANALYSIS.md) sections 5–6
have the analysis, sizing formulas, and what 1M/s and 10M/s would take.

### Known limitations

- **The store is in memory per API replica,** bounded by retention.
  - Fleets beyond a few hundred GPUs at full retention need a time-series
    database behind the `store.Store` interface.
  - Write throughput is one replica's, even in HA mode.
- **HA replication is synchronous only to *in-sync* standbys.** A standby
  that stops pulling for 5 s is dropped from the sync set, so a dead standby
  can't stall ingest. If the leader fails inside that window, writes
  accepted in it can be lost. This is alerted on.
- **A Lease is not a quorum.** Split-brain is prevented by the Kubernetes
  API server and by a leader stepping down when it can't renew, not by
  voting between replicas.
- **If every replica restarts at once,** none holds an up-to-date copy.
  After a cold-start grace of twice the lease duration, any replica takes
  over, and unreplicated data can be lost (logged at WARN).
- **Failover takes about 25–30 s** after a crash. Streamers drop the rows
  they can't publish in that window.
- **Default single-node install:**
  - the broker is a single point of failure: a crash loses queued messages;
  - static shards rebalance only on `helm upgrade`;
  - `api.replicaCount` must be 1 unless `api.ha.enabled`, and the chart
    enforces it.
- **The api PVC survives `helm uninstall`.** It is annotated
  `helm.sh/resource-policy: keep`. Removing the data needs an explicit
  `kubectl delete pvc`.
- **A missing StorageClass fails silently.** With no default StorageClass
  (and none set in `api.persistence.storageClassName`), the PVC stays
  `Pending` and the api pod never schedules. `kubectl get pvc,pods` shows
  it, and `NOTES.txt` says so.
- **WAL lines skipped during replay** because they were corrupt can't be
  recovered.
- **Retention limits queries.** Queries and summaries see at most the last
  `--max-samples-per-gpu` samples of each GPU, not its full history.
- **`{id}` in `/telemetry` resolves as a `uuid` first,** then as a
  `gpu_id` only if exactly one GPU has it. Every host has a "gpu 0", so an
  ambiguous id returns `409`; query by `uuid` to be specific.
- **No image signing or scanning,** and no secret rotation beyond what
  cert-manager does for the internal certificate.

## Build & run

### Prerequisites

| Tool | Needed for |
|---|---|
| Go ≥ 1.23 (images build with 1.27) | building and testing |
| `make`, `curl` | the commands below |
| Docker | `make docker-build` and Docker Compose |
| A Kubernetes cluster (minikube or kind), `kubectl`, Helm ≥ 3.14 | the Helm install |
| Python 3 with PyYAML | `make helm-check` only |

### Build & test

```sh
go mod tidy          # stdlib only - no external modules, this is a no-op
make build           # -> bin/streamer, bin/collector, bin/api
make test            # go test -race -cover ./... + a total coverage line
make bench           # per-layer micro-benchmarks (see docs/DESIGN_ANALYSIS.md)
make loadtest        # end-to-end load test; e.g. make loadtest LOADGEN_ARGS="--bytes=2GB"
make openapi         # (re)generate api/swagger.json and api/swagger.yaml via swag
make docker-build    # build the three container images (tagged VERSION and latest)
make helm-check      # helm lint + 514 chart option combinations (needs a cluster for the schema check)
```

`make openapi` installs a pinned `swag` into `$GOPATH/bin` on first use, so
there is no manual tool step.

`make test` runs 216 top-level tests with the race detector. Coverage
(`internal/healthz` varies by about ±1% between runs because some paths are
timing-dependent):

| Package | Coverage |
|---|---|
| `internal/tlsutil` | 93.2% |
| `internal/healthz` | 93.4% |
| `internal/metrics` | 92.5% |
| `internal/telemetry` | 91.2% |
| `internal/apiserver` | 90.3% |
| `internal/logging` | 87.9% |
| `internal/store` | 87.5% |
| `internal/oidc` | 86.1% |
| `internal/apiha` | 83.3% |
| `internal/collector` | 83.0% |
| `internal/brokerha` | 81.5% |
| `internal/mq` | 77.2% |
| `internal/ha` | 73.0% |
| `internal/replication` | 66.5% |
| `cmd/loadgen` | 57.8% |
| `cmd/api` | 29.7% |
| `cmd/collector` | 19.8% |
| `cmd/streamer` | 9.4% |
| **total** | **70.2%** |

The `cmd/*` packages are flag parsing and process wiring: HA and TLS setup,
signal handling, the broker's EndpointSlice loop. Their testable seams
(flag validators, `buildServer`, graceful `serve`, broker dial retry) have
unit tests. The rest binds real sockets and waits on OS signals, so it is
exercised by the end-to-end runs (`scripts/e2e-k8s.sh`) instead. The logic
it wires together lives in the `internal/*` packages above.

**CI** (`.github/workflows/ci.yml`) runs on every push:
- unit tests on Go 1.23 (`go.mod`'s minimum) and the latest stable Go;
- `make helm-check` against a real API server;
- end-to-end tests on a 3-node kind cluster with Calico:
  - the README install, scaled to 10/10;
  - the production overlay with leader kills, a collector crash, and
    NetworkPolicy, mTLS and no-data-loss checks;
  - a 10-minute soak with repeated failovers.

### Run locally

```sh
make build

./bin/collector --role=broker --listen-addr=:9090 --partitions=4 &
./bin/api --addr=:8080 &
./bin/collector --role=collector --broker-addr=localhost:9090 \
  --api-addr=http://localhost:8080 --shard-index=0 --shard-count=1 &
./bin/streamer --csv=data/dcgm_metrics_20261216_current_date.csv \
  --broker-addr=localhost:9090 --interval=50ms --shard-index=0 --shard-count=1 &
```

Then query it as shown in
[User workflow & API examples](#user-workflow--api-examples). Stop with
`SIGINT` or `SIGTERM`; every process logs a clean shutdown.

Useful extras:

```sh
# Broker/collector health and stats (needs --health-addr, e.g. --health-addr=:9190 on the broker):
curl http://localhost:9190/stats    # per-partition depth, in-flight, delivered, acked, nacked, redelivered
curl http://localhost:9190/metrics  # the same, in Prometheus text format

# Per-message diagnostics on any binary (default is info):
./bin/collector --role=collector --log-level=debug ...

# Self-contained end-to-end load test (starts its own broker, collectors and api):
go run ./cmd/loadgen --messages=1000000   # or --bytes=2GB, --rate=100000 --duration=30s, --wal
```

### Docker Compose

Builds all three images and runs one broker, two collector shards, two
streamer shards and the API, with the API on `localhost:8080`:

```sh
docker compose -f deployments/docker/docker-compose.yml up --build
```

### Kubernetes (Helm)

Assumes a cluster exists and `kubectl`/`helm` point at it (for example,
`minikube start` or `kind create cluster`).

```sh
# Local minikube: build the images straight into the cluster's runtime -
# no registry needed. (For a remote cluster, see "Pushing images" below.)
eval $(minikube docker-env) && make docker-build
# kind instead (the chart deploys the VERSION tag, 1.0.0, by default):
#   make docker-build && kind load docker-image \
#   gpu-telemetry-streamer:1.0.0 gpu-telemetry-collector:1.0.0 gpu-telemetry-api:1.0.0

helm install gpu-telemetry deployments/helm/gpu-telemetry \
  --set streamer.replicaCount=3 \
  --set collector.replicaCount=3

kubectl port-forward svc/gpu-telemetry-gpu-telemetry-api 8080:8080
```

**Scaling** streamers and collectors, up to 10 each:

```sh
helm upgrade gpu-telemetry deployments/helm/gpu-telemetry --reset-then-reuse-values \
  --set streamer.replicaCount=10 --set collector.replicaCount=10
```

Each shard is its own single-replica Deployment with `--shard-index` in
its args, so no per-replica configuration is needed.

**Upgrade with `--reset-then-reuse-values`** (Helm ≥ 3.14), not
`--reuse-values`. `--reuse-values` uses *only* the release's stored values,
so any values key added by a newer chart is missing and the templates fail
with a nil-pointer error; this was reproduced upgrading from an older
chart. `--reset-then-reuse-values` starts from the new chart's defaults,
then applies the release's values and your `--set`s.

**Uninstall** with `helm uninstall gpu-telemetry`. The api PVC is kept on
purpose; delete it with `kubectl delete pvc` to discard the data.

The chart's main knobs (all in `values.yaml`):
- `pipeline.partitions`, `pipeline.bufferSize`, `pipeline.interval`,
  `pipeline.logLevel`;
- per-component `image.repository`/`tag`/`pullPolicy`, `resources` and
  probes;
- `api.persistence.*`, `api.auth.*`, `api.oidc.*`;
- `collector.mode`, `networkPolicy.enabled`, `tls.*`, `metrics.*`.

Every install also gets:
- resource requests and limits on every pod;
- one PodDisruptionBudget per component;
- `checksum/config` annotations, so a ConfigMap-only change still rolls
  the pods;
- termination grace periods that the render checks against the drain and
  shutdown timeouts.

### Pushing images to a registry

Local minikube and kind need no registry, since the images are built into
or loaded onto the cluster. A remote cluster needs the images in a
registry it can reach: a public one (GHCR, Docker Hub) or a private one
(Artifactory, Harbor, Nexus):

```sh
make docker-build
V=$(cat VERSION)   # the tag the chart deploys by default (its appVersion)
for c in streamer collector api; do
  docker tag  gpu-telemetry-$c:$V <registry>/<path>/gpu-telemetry-$c:$V
  docker push <registry>/<path>/gpu-telemetry-$c:$V
done

helm install gpu-telemetry deployments/helm/gpu-telemetry \
  --set global.imageRegistry=<registry>/<path>
```

`global.imageRegistry` applies to every component's image. For a registry
that needs authentication, create a pull secret (`kubectl create secret
docker-registry regcred ...`) and add
`--set global.imagePullSecrets[0].name=regcred`.

### Production deployment

```sh
helm install gpu-telemetry deployments/helm/gpu-telemetry \
  -f deployments/helm/gpu-telemetry/values-production.yaml \
  --set tls.certManager.issuerRef.name=<your-cluster-issuer>
```

The production overlay enables:
- broker leader/standby HA;
- a 3-replica api with synchronous replication;
- collectors in a consumer group with an HPA;
- internal mTLS via cert-manager;
- NetworkPolicies and Prometheus alert rules;
- streamers scraping dcgm-exporter on every GPU node.

[docs/PRODUCTION.md](docs/PRODUCTION.md) covers its prerequisites
(cert-manager, a NetworkPolicy-enforcing CNI, dcgm-exporter), failover
behaviour and its limits, scaling, metrics, upgrades, backup and a runbook.

Other opt-in deployment options:
- **Envoy sidecar** (`api.envoy.*`).
- **Blue/green releases** (`blueGreen.slot` plus a `blueGreen.routerOnly`
  router release). Two independent slot releases sit behind one router
  Service, cut over with one `helm upgrade`.

Both are described in [docs/DESIGN_ANALYSIS.md](docs/DESIGN_ANALYSIS.md)
section 3.

## User workflow & API examples

With the pipeline running (locally, via Compose, or port-forwarded from
Kubernetes) on `localhost:8080`:

```sh
# 1. Discover GPUs
curl http://localhost:8080/api/v1/gpus
curl "http://localhost:8080/api/v1/gpus?hostname=mtv5-dgx1-hgpu-031"

# 2. Query one GPU's telemetry in a time window. The streamer stamps each
#    row with the *current* time (not the CSV's), so query around now -
#    e.g. today in UTC:
curl "http://localhost:8080/api/v1/gpus/<uuid>/telemetry?start_time=$(date -u +%Y-%m-%d)T00:00:00Z&end_time=$(date -u +%Y-%m-%d)T23:59:59Z"

# 3. Narrow by metric, limit the result
curl "http://localhost:8080/api/v1/gpus/<uuid>/telemetry?metric_name=DCGM_FI_DEV_GPU_UTIL&limit=10"

# 4. Summaries
curl "http://localhost:8080/api/v1/gpus/<uuid>/summary"
curl "http://localhost:8080/api/v1/fleet/summary"

# 5. Health
curl http://localhost:8080/healthz   # readiness
curl http://localhost:8080/livez     # deeper: calls into the store
```

Replace `<uuid>` with a `uuid` from step 1.

| Endpoint | Returns | Optional parameters |
|---|---|---|
| `GET /api/v1/gpus` | Known GPUs | `hostname`, `model_name` (exact match) |
| `GET /api/v1/gpus/{id}/telemetry` | One GPU's entries, ordered by time | `start_time`, `end_time` (inclusive, RFC3339), `metric_name`, `limit` (oldest first) |
| `GET /api/v1/gpus/{id}/summary` | Per metric: count, min, max, avg, latest value and timestamp | `start_time`, `end_time`, `metric_name` |
| `GET /api/v1/fleet/summary` | Totals of GPUs, hosts and samples; breakdowns by host and model; hotspots (highest latest temperature, power and utilization) | |

Parameters combine with AND. An empty or whitespace-only parameter counts
as absent. Errors are JSON `{"error": "..."}`:
- `400`: an unparseable time, `start_time` after `end_time`, or a
  non-positive `limit`;
- `404`: an unknown GPU;
- `409`: an ambiguous `gpu_id`.

The full spec is in `api/swagger.yaml`.

With API-key auth enabled (`--api-key`, chart `api.auth.enabled`), every
endpoint except `/healthz` and `/livez` needs the key:

```sh
curl -H "X-API-Key: <key>" http://localhost:8080/api/v1/gpus
```

With OIDC enabled, send `Authorization: Bearer <jwt>` instead.

## Repository layout

```
cmd/streamer/        entrypoint: stream a CSV shard (or dcgm-exporter scrapes) over the queue
cmd/collector/       entrypoint: --role=broker (host the queue) or --role=collector (consume + write to the API)
cmd/api/             entrypoint: REST API gateway (swag-annotated)
cmd/loadgen/         end-to-end load generator / benchmark harness
internal/mq/         the custom message queue: partitions, consumer groups, net/rpc transport
internal/telemetry/  CSV row model, loader, sharding, streaming loop, dcgm-exporter parser
internal/collector/  the batched consume loop, static and consumer-group modes
internal/store/      typed entry, in-memory store, WAL, HTTP writer
internal/apiserver/  HTTP handlers, swag annotations, middleware, auth
internal/oidc/       stdlib-only OAuth2/OIDC JWT verifier (JWKS)
internal/ha/         Kubernetes Lease leader election and the leader EndpointSlice
internal/replication/ leader->standby replication log, snapshots, epoch fencing
internal/brokerha/   broker leader/standby built on ha + replication
internal/apiha/      api leader/standby built on ha + replication
internal/tlsutil/    internal mTLS configuration
internal/metrics/    stdlib Prometheus registry
internal/healthz/    /healthz and /livez for the streamer, collector and broker
internal/logging/    --log-level parsing, JSON slog, periodic progress logs
internal/version/    build version (set by ldflags from VERSION)
api/                 generated OpenAPI spec (swagger.json / swagger.yaml)
data/                sample DCGM CSVs used by the streamer
deployments/docker/  one Dockerfile per binary + docker-compose.yml
deployments/helm/gpu-telemetry/ Helm chart (values.yaml demo, values-production.yaml)
scripts/             e2e-k8s.sh (kind/minikube end-to-end) and helm-matrix.py (chart combinations)
docs/                design analysis, production guide, test reports
spec/                the exercise's specification
```

## AI-assisted development workflow

This project was built in collaboration with Claude (Anthropic's Claude
Code). **[PROMPTS_LOG.md](PROMPTS_LOG.md) has the verbatim prompt text for
Entries 1–12**: repository setup, implementation, unit tests, build and
deployment, and the audits that followed. Each entry has a breakdown of
what was generated directly and what needed manual intervention. The two
later passes (5 and 6 under [How the design evolved](#how-the-design-evolved))
are documented in docs/DESIGN_ANALYSIS.md and docs/PRODUCTION.md instead.
This section is the narrative summary.

### By phase

**Repo/project bootstrap.** The initial prompt specified:
- the full directory layout (`cmd/streamer`, `cmd/collector`, `cmd/api`,
  `internal/mq`, `internal/telemetry`, `internal/store`,
  `deployments/docker`, `deployments/helm`, `api/`);
- the Makefile targets;
- the functional requirements for each component: CSV schema inspection
  via `head -n 5`, the custom-MQ constraints, and the streamer, collector
  and API behaviour.

Claude inspected the CSV schema, read the assignment PDF, and then had to
make and document architectural decisions the prompt left open. The most
important: *how do three separate OS processes share one in-memory queue,
and how does a horizontally scaled collector tier share one queryable
store, when the layout has no `cmd/broker` and no external database?* The
decisions reached were the broker as a collector role, and collectors
forwarding to the API over HTTP rather than owning the store. They came
from reasoning through the constraints, not from a single prompt and
response, and were the highest-judgment part of the build.

**Code bootstrap.** Claude wrote all Go source directly from that
architecture in one continuous pass: `internal/mq`, `internal/telemetry`,
`internal/store`, `internal/apiserver` and the three `cmd/*` entrypoints.
It then iterated on `go build ./...` and `go vet ./...` until clean.

A follow-up pass (PROMPTS_LOG.md Entry 2):
- replaced a hand-rolled OpenAPI generator with `swag` annotations;
- added HTTP server timeouts and request logging;
- renamed the module away from the IDE's "AwesomeProject" placeholder.

**Unit tests.** Also written by Claude, package by package, right after
each implementation, then run with `go test -race -cover` and fixed on
failure. One real bug was caught this way, and it is the clearest place a
prompt fell short of correct code on the first pass:
- **The bug.** The first `partition.publish` used a plain three-way
  `select` over the send, `ctx.Done()` and `closed`.
- **Why it was wrong.** Go picks pseudo-randomly among ready `select`
  cases, so a publish racing a broker close could "succeed" instead of
  returning `ErrClosed`.
- **How it showed up.** `go test -race` surfaced it as a flaky
  `TestCloseUnblocksPublishAndNext`.
- **The fix.** Check `closed` before attempting the send. The queue has
  since been rewritten around a mutex, and `publish` still checks `closed`
  first, under the lock.

**Build/deployment environment.** Claude wrote the Makefile, three
multi-stage Dockerfiles (distroless runtime), `docker-compose.yml` and the
Helm chart directly, then checked them rather than taking them on faith.
`helm lint --strict` passed, and `helm template` output was read back at
`replicaCount=10` for both tiers.

No Docker daemon was available at first, so the images went unverified
beyond review, and that was flagged at the time. Later sessions had Docker
and minikube (via Colima). From then on, every change was deployed and
tested live, including scaling to 10/10 and killing the broker
(docs/K8S_E2E_REPORT.md, docs/K8S_E2E_REPORT_2.md).

**What wasn't AI-automated:**
- the architecture for sharing the queue and the store across processes;
- keeping the MQ dependency-free on `net/rpc` rather than a hand-rolled
  wire protocol;
- verifying the pipeline by running the real binaries and checking real
  output (`curl` responses, log lines, process exits), not only
  `go build`/`go test`.

These were deliberate engineering judgment calls on top of what a prompt
alone would produce.

### Where AI output fell short and needed fixes

Each item was found by testing, not by inspection. Items from Entries 1–12
are recorded in PROMPTS_LOG.md; the rest come from the later passes:

- **Queue closing.**
  - *Problem:* the `select` race on publish versus broker close, above.
  - *Fix:* check `closed` before sending.
- **Broker reconnects (Entry 7).**
  - *Problem:* streamers and collectors busy-looped forever after the
    broker restarted, and never recovered without a manual restart.
  - *Fix:* detect the lost connection, reconnect with backoff, and report
    not-ready meanwhile. Verified by killing a broker mid-stream.
- **Liveness probes (Entries 8 and 10).**
  - *Problem:* the first liveness probe watched readiness, so it would
    have killed pods that were correctly reconnecting.
  - *Fix:* liveness was first removed, then rebuilt on a separate progress
    heartbeat (`/livez`).
- **Malformed rows.**
  - *Problem:* nacking them caused a redelivery livelock.
  - *Fix:* ack and count them instead.
- **Nack retries.**
  - *Problem:* a collector re-fetched with no backoff while the API was
    down, about 57k attempts in 10 s (docs/TEST_REPORT.md).
  - *Fix:* exponential backoff.
- **Graceful shutdown.** The full list of seven findings is in
  docs/DESIGN_ANALYSIS.md section 2. The main ones:
  - `cmd/api` exited before the WAL closed;
  - a cancelled fetch could lose a dequeued message;
  - the broker dropped its buffers on restart;
  - a replacement api pod could compact the WAL while the old one was
    still writing (fixed with a `flock`).
- **Lost batches on a crash.**
  - *Problem:* a collector that crashed mid-batch lost that batch.
  - *Fix:* in-flight tracking with a visibility timeout and redelivery.
- **Upgrades.**
  - *Problem:* `--reuse-values` broke upgrades from older charts.
  - *Fix:* the docs now use `--reset-then-reuse-values`.
- **Live HA testing found bugs the unit tests didn't:**
  - *Rollouts that never finished.* HA standbys were never Ready, so a
    rolling update could not complete. Fixed by routing through a
    leader-managed EndpointSlice.
  - *A rejected EndpointSlice.* Its label value was invalid (`422` from a
    real API server); the test fake now validates label values.
  - *Leadership regained with empty state.* A restarted leader reclaimed
    its own lease, because a StatefulSet pod keeps its name. Fixed with
    per-process identities and up-to-date-only takeover.
  - *TLS races.* Shared `tls.Config`s were mutated by the HTTP/2 setup.
    Fixed by cloning them.
- **Test-harness race.** The e2e script waited on a pod list that an
  upgrade was replacing. It now waits on rollouts.
- **A misleading loss counter.**
  - *Problem:* a collector that could neither store nor hand back a batch
    counted it as `lost`, logged an ERROR and fired a critical alert. That
    was correct before redelivery existed; afterwards the broker still held
    the batch and redelivered it.
  - *Fix:* it is now `unconfirmed`, a WARN and a warning-level alert. A test
    proves the batch is redelivered.

### How the design evolved

The current design was reached in passes:

1. **Core pipeline (Entries 1–3).** Static shards, a channel-based queue,
   an in-memory store, the Dockerfiles, the Helm chart and `/healthz`.
2. **Query features and storage hardening (Entry 4).**
   - `metric_name`, `limit`, `hostname` and `model_name` filters;
   - the `/summary` and `/fleet/summary` endpoints;
   - bounded retention, idempotent writes, and NaN/Inf rejection;
   - an ingest size cap.
3. **Reconnects and live Kubernetes verification (Entries 5–9).**
4. **Production hardening and boundary audits (Entries 10–12).**
   - a WAL with compaction, and `/livez`;
   - structured logging and `/stats`;
   - resource limits, PDBs, config checksums, and API-key auth.
5. **Observability, shutdown, security and scale.**
   - log levels and Prometheus metrics;
   - the graceful-shutdown fixes;
   - restricted pods, OIDC, NetworkPolicies, Envoy and blue/green;
   - batch RPCs (6.3k → 650k msgs/s) and the gRPC analysis.
6. **Production readiness.**
   - redelivery and consumer groups;
   - broker and api HA with replication;
   - internal mTLS and Prometheus metrics with alerts;
   - the dcgm-exporter source and the production overlay;
   - CI with kind end-to-end tests.

Point-in-time verification reports from along the way are in `docs/`
(`TEST_REPORT.md`, `K8S_E2E_REPORT*.md`, `FRESH_CHECKOUT_REPORT.md`). Their
numbers are for the commit each one names.
