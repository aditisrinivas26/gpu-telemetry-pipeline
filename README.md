# Elastic GPU Telemetry Pipeline

A telemetry pipeline for an AI cluster: one or more **Streamers** replay DCGM
GPU metrics from CSV, a **custom message queue** (no Kafka/RabbitMQ/ZeroMQ)
connects them to one or more **Collectors**, which parse and persist the
data, and an **API Gateway** exposes it over REST with an auto-generated
OpenAPI spec.

```
┌───────────┐      ┌───────────┐      ┌─────────────┐      ┌───────────┐      ┌─────────┐
│ Streamer  │ ───▶ │           │ ───▶ │  Collector  │ ───▶ │    API    │ ◀─── │  client │
│ (1..10)   │      │   Broker  │      │  (1..10)    │ HTTP │  Gateway  │ REST │         │
│ Streamer  │ ───▶ │ (internal/│ ───▶ │  Collector  │ POST │ (in-mem   │ ───▶ │         │
│   ...     │      │     mq)   │      │     ...     │      │  store)   │      │         │
└───────────┘      └───────────┘      └─────────────┘      └───────────┘      └─────────┘
  cmd/streamer     cmd/collector        cmd/collector         cmd/api
                    --role=broker        --role=collector
```

## Architecture & design considerations

### Custom message queue (`internal/mq`)

The queue is a small, from-scratch library (no external MQ) with a
Kafka-flavored mental model, kept deliberately minimal:

- **Topics & partitions.** A `Topic` is split into a fixed number of
  `partition`s, each a single bounded Go channel. Messages are routed to a
  partition by hashing a caller-supplied key (FNV-1a), so all telemetry for
  one GPU (keyed `hostname/gpu_id`) lands on the same partition and is
  therefore delivered in order to whichever collector owns that partition.
- **Bounded buffers & backpressure.** Each partition's channel has a fixed
  capacity. `Publish` blocks once it's full - there is no unbounded
  queueing anywhere, so a slow consumer applies real backpressure to
  producers instead of the process's memory growing without limit.
- **Context cancellation & timeouts.** Every blocking call
  (`Publish`/`Next`) takes a `context.Context` and honors cancellation and
  deadlines via `select`.
- **Ack / error handling, at-least-once.** Delivered messages are tracked
  as in flight until the consumer calls `Ack` (done) or `Nack`
  (redeliver now, ahead of newer messages, in offset order). If neither
  arrives within the **visibility timeout** (`--visibility-timeout`,
  default 30 s), say because the consumer crashed, the broker redelivers
  the message itself. `TestCrashedConsumerBatchIsRedelivered` proves a
  crashed consumer's batch is no longer lost.
- **Clean `Close()`, zero goroutine leaks.** `Broker.Close()` only closes a
  shared signal channel; the library itself spawns no background
  goroutines; every blocked `Publish`/`Next` unblocks immediately. The
  network server (`Server`, below) tracks every accepted connection and
  closes them on `Close()`, and `Close()` waits (`sync.WaitGroup`) for the
  accept loop and all per-connection handlers to actually return before
  returning itself. `internal/mq/rpc_test.go` has a test
  (`TestServerCloseLeavesNoGoroutines`) that asserts `runtime.NumGoroutine()`
  returns to baseline after `Close()`, including with long-poll fetches
  in flight.
- **Ordered, gapless offsets.** A per-partition 1-slot semaphore
  serializes "assign offset, then enqueue", so offsets always match
  delivery order even with many concurrent publishers, and an abandoned
  publish never burns an offset
  (`TestOffsetsMatchDeliveryOrderUnderConcurrentPublishers`). Ordering guarantees, and why strict FIFO isn't
  needed, are covered in [docs/DESIGN_ANALYSIS.md](docs/DESIGN_ANALYSIS.md)
  section 7.
- **Batch RPCs.** `PublishBatch`, `FetchBatch` (long-poll for the first
  message, then drain what's already buffered, never waiting for a batch to
  fill), `AckBatch` and `NackBatch` amortize the ~100 µs `net/rpc` round
  trip over up to 4,096 messages. That took a partition consumer from ~5k
  to ~385k msgs/s.
- **Graceful drain.** `Broker.StartDraining` makes the RPC
  `Publish`/`PublishBatch` return `ErrDraining`, while fetches and acks keep
  working. The broker's SIGTERM path waits (`--drain-timeout`) for
  collectors to empty the buffers instead of dropping them.
- **Up to 10 streamers / 10 collectors.** Partition *assignment* is static
  and computed by `mq.AssignPartitions(numPartitions, shardIndex,
  shardCount)`: with N partitions and K collector replicas, replica `i`
  owns every partition `p` where `p % K == i`. Streamers shard the CSV's
  *rows* the same way (`telemetry.Shard`), so K streamer replicas publish a
  disjoint K-way split of the file with no double-publishing. Both scale
  independently from 1 to 10 by changing one Helm value.

**Library or service?** The project brief allows either. `internal/mq`'s
core (`Broker`/`Topic`/`partition`) is a pure in-memory library with no
networking. Because `cmd/streamer`, `cmd/collector` and `cmd/api` are
separate OS processes (and separate Kubernetes Deployments), something has
to carry messages between them, so `internal/mq` also
includes a thin network layer (`server.go`/`client.go`) built on the
standard library's `net/rpc` (gob-encoded TCP, no third-party dependency):
`Server` exposes a `Broker`, `Client` is the producer/consumer handle.
There is **no separate `cmd/broker` binary** - the broker role is just
another mode of the collector binary (`cmd/collector --role=broker`),
since the project layout didn't call for a fourth command and the broker
is, conceptually, "where collectors consume from." In Kubernetes this runs
as its own single-replica Deployment (see `deployments/helm`).

### Telemetry Streamer (`internal/telemetry`, `cmd/streamer`)

`telemetry.LoadCSV` reads the whole CSV into memory once (a few thousand
rows - cheap), skipping and counting any malformed lines rather than
aborting. `telemetry.Loop` then streams forever: it replays rows in order,
wrapping back to the start once it reaches the end (simulating a
continuous feed from a finite sample file), replacing only `timestamp`
with `time.Now().UTC().Format(time.RFC3339Nano)` before handing the row to
a publish callback, then waiting `--interval` before the next row.
RFC3339Nano, not plain RFC3339 (1-second resolution), specifically because
`store.MemoryStore.Put` dedupes retries by an exact `(uuid, metric_name,
timestamp)` match (see "Bounded retention"/"Idempotent writes" below): at
any sub-second `--interval` - routine in this project's own testing,
20-50ms - a second-resolution timestamp would make two genuinely distinct
samples of the same metric landing in the same wall-clock second collide
onto an identical stored string, which `Put` would then silently collapse
as a duplicate retry instead of a new time-series point. `time.Parse(time
.RFC3339, ...)` - used by `store.ParseEntry` and the API's `start_time`/
`end_time` query parsing - already parses an RFC3339Nano string correctly,
so nothing downstream needed to change to stay compatible. The
on-the-wire message is the row re-encoded as a single CSV record (same
quoting rules as the source file), so the collector can decode it with the
same `encoding/csv` machinery. Graceful shutdown is
`signal.NotifyContext(SIGINT, SIGTERM)`: the loop's `publish` callback
returns `ctx.Err()` once the context is cancelled, `Loop` returns, and
`main` exits after logging how many messages it sent.

### Collector & Store (`internal/store`, `cmd/collector`)

A collector instance subscribes to the partitions `mq.AssignPartitions`
gives it and, per message: decodes the CSV row, calls `store.ParseEntry`
to validate and type-convert it (bad UUID, unparseable timestamp, or
non-numeric value => a descriptive error), and on success forwards the
typed `Entry` to the store. Malformed rows are logged and **`Ack`ed**
(permanently dropped, counted) rather than `Nack`ed: a row that fails to
decode or validate will fail exactly the same way every time it's
redelivered, so `Nack`-ing it would requeue it straight back onto the
(now-empty) buffer and the same consumer would refetch and re-fail it
immediately - a livelock, not a retry. `Nack` is reserved for genuinely
transient failures (a store write that might succeed if retried), where
the broker's best-effort redelivery gives it another chance. This
distinction is covered by a regression test
(`internal/collector`'s `TestConsumePartitionDropsMalformedWithoutRedelivery`).

The consume loop lives in `internal/collector` (`PartitionConsumer`), so
`cmd/loadgen` benchmarks exactly the code production runs. It works in
**batches** (`--batch-size`, default 100, chart `collector.batchSize`):
fetch up to N messages, write all valid ones with one `POST` of a JSON
array (one HTTP request, and one fsync when the store is WAL-backed), then
Ack the batch. If the store write fails, the batch is Nacked and the
consumer **backs off** exponentially (100 ms → 5 s) before fetching again;
it used to hot-loop. On SIGTERM, the batch in flight is always finished:
fetches run under a deadline, never a cancelled context, so the broker
can't dequeue a message into a reply nobody reads. See
docs/DESIGN_ANALYSIS.md section 2.

`store.MemoryStore` is a mutex-guarded map of per-GPU, time-sorted slices
(binary-search insertion on write, binary-search range queries on read),
satisfying "list all GPUs" and "query one GPU's telemetry ordered by time
with inclusive start/end filters" directly.

**Bounded retention.** Each GPU's slice is capped at `--max-samples-per-gpu`
(`cmd/api`, default `store.DefaultMaxSamplesPerGPU` = 10000): once a GPU's
retained entry count would exceed the cap, `Put` evicts the oldest entries
to make room, so a collector streaming forever cannot grow one GPU's
history - and therefore the process's memory - without bound.
`GPU.SampleCount` is deliberately *not* decremented by eviction, so within
one process it answers "how many samples has this GPU reported" even once
old ones have rolled off. It is per process, not durable: after a restart
it is rebuilt from the replayed WAL, which compaction has already reduced
to the retained window. So after a restart it equals the retained count,
not the all-time count.

**Idempotent writes.** A collector can retry the same message (e.g. an ack
that got lost in flight) and would otherwise double-count it. `Put`
treats an incoming entry as a duplicate retry - and overwrites the
existing one in place rather than appending a second copy - exactly when
its `(uuid, metric_name, timestamp)` triple matches an already-stored
entry; genuinely distinct metrics sampled at the same instant (e.g.
`DCGM_FI_DEV_GPU_UTIL` and `DCGM_FI_DEV_GPU_TEMP` both timestamped the
same second) are unaffected, since they differ by `metric_name`. This
keeps `SampleCount` and chronological ordering accurate regardless of how
many times a message is redelivered.

**Design choice:** because
collector replicas are separate processes/pods, and the exercise doesn't
call for a shared database, the collector doesn't hold the canonical store
itself - it forwards validated entries over HTTP to the API gateway
(`store.HTTPWriter` → `POST /internal/v1/telemetry`), which owns the one
`MemoryStore` instance that answers reads. This keeps `internal/store`'s
core logic (parsing, the sorted-slice store, the inclusive-range query)
fully unit-testable with no network involved, while still letting up to 10
independently-scaled collector pods feed one consistent view.

**Durable writes (`internal/store/wal.go`), opt-in via `--wal-path`.**
`MemoryStore` being a single in-process instance was a documented known
limitation: restart `cmd/api` and every sample it held was gone.
`store.PersistentStore` wraps `MemoryStore` with a small, stdlib-only
write-ahead log - no embedded database, no new dependency, since
`go.mod` has stayed dependency-free since this project's first pass, and
"survive an ordinary restart" doesn't need a full persistent query
engine, just a durable record `MemoryStore`'s own (already correct,
already tested) logic can replay on startup. `Put` appends the entry to
the WAL file (fsync'd before returning) *before* applying it to the
in-memory index - write-ahead, not write-behind - so a crash between the
two can only ever lose the in-memory update, which the next start's
replay re-derives from the WAL anyway; `ReplayWAL` re-runs every entry
through the exact same `MemoryStore.Put` a live write would, so dedup/
retention/eviction behave identically whether an entry arrived live or
via replay. `--wal-path` is empty by default (in-memory only, exactly
the original behavior); the Helm chart turns it on by default via a
mounted PVC (`api.persistence.enabled`, default `true`) - see
"Known limitations" for what this does *not* solve (no multi-replica
write path).

**Compaction, so the WAL doesn't just grow forever.** Without it, the
file would accumulate one line per `Put` - including retried/duplicate
writes `MemoryStore` dedupes in memory, and samples it's since evicted
via `--max-samples-per-gpu` - indefinitely. `WAL.Compact(entries)`
rewrites the file down to exactly what's currently retained
(`MemoryStore.AllEntries()`), crash-safely: the new contents are written
and `fsync`'d to a temp file first, and only then atomically
`os.Rename`'d into place, so a crash at any point either leaves the
original file exactly as it was (temp file abandoned, harmless) or the
fully-compacted one (nothing in between is ever observable).
`NewPersistentStore` calls this once automatically right after every
replay - free, since replay already read the whole file into memory -
bounding growth across restarts with no configuration; `--wal-compact-interval`
(off by default; the Helm chart sets it to `1h`) additionally
compacts on a running interval, for a process that doesn't restart often
enough for that alone to be enough. `PersistentStore` serializes `Put`
against `Compact` with its own lock (spanning both of `Put`'s two steps -
the WAL append and the in-memory apply), closing the one race a naive
implementation would have: a `Compact` running in the gap between those
two steps could otherwise snapshot memory before an already-durably-
appended write was applied to it, then discard the file that write was
in - the one case this lock exists specifically to make impossible.

### API Gateway (`internal/apiserver`, `cmd/api`)

Plain `net/http` with Go 1.22+'s pattern-based `ServeMux`:

- `GET /api/v1/gpus` - list known GPUs, optionally filtered by exact
  `?hostname=` and/or `?model_name=` (either, both, or neither; the
  unfiltered response is unchanged from before this filter existed).
- `GET /api/v1/gpus/{id}/telemetry` - a GPU's entries ordered by time,
  optionally restricted to an inclusive `[start_time, end_time]` window, an
  exact `?metric_name=` (e.g. `DCGM_FI_DEV_GPU_UTIL`), and/or a
  `?limit=` (a positive integer; the oldest-first `limit` entries within
  the rest of the filter). All four query parameters are independently
  optional and combine with AND semantics.
- `GET /api/v1/gpus/{id}/summary` - per-metric statistics (`count`, `min`,
  `max`, `avg`, `latest_value`, `latest_timestamp`) for one GPU over the
  same optional `[start_time, end_time]`/`metric_name` filters.
- `GET /api/v1/fleet/summary` - a fleet-wide overview: total GPUs, total
  hosts, total samples, breakdowns by hostname and model_name, and
  "hotspots" (the GPU currently reporting the highest latest value) for
  `DCGM_FI_DEV_GPU_TEMP`, `DCGM_FI_DEV_POWER_USAGE`, and
  `DCGM_FI_DEV_GPU_UTIL`.
- Plus the internal ingest endpoint and `/healthz`.

All of this is wrapped in a small request-logging middleware, behind an
`http.Server` with explicit `ReadTimeout`/`WriteTimeout`/`IdleTimeout` (not
just the header timeout) so a slow or hung client can't pin a connection's
goroutine indefinitely. Inputs are validated explicitly: a missing/empty
GPU id, an unparseable `start_time`/`end_time`, `start_time` after
`end_time`, or a non-positive/non-integer `limit` all return `400` with a
JSON `{"error": "..."}` body (`apiserver.ErrorResponse`); an unknown GPU
returns `404` (on `/telemetry` and `/summary`); an ambiguous `gpu_id`
(shared by more than one GPU across hosts) returns `409`; a window that's
valid but matches nothing returns `200` with `[]`, not an error. An
empty-or-whitespace-only query parameter (`?metric_name=%20`) is treated
as absent, not as an error or a literal empty-string filter. The internal
ingest endpoint accepts either one JSON entry or a JSON array of up to
`store.MaxIngestBatch` (1000) entries. A batch is applied with one
`store.PutAll`, which means a single lock acquisition and, with a WAL, a
single fsync (group commit). The body is wrapped in `http.MaxBytesReader`
(4 MiB), and the endpoint returns `413` for an oversized body or batch
rather than reading an unbounded amount into memory.

Public endpoints can require an `X-API-Key`, an **OAuth 2.0 / OIDC JWT
bearer token** (`--oidc-issuer`/`--oidc-audience`, validated by the
stdlib-only `internal/oidc`), or either one. Graceful shutdown fails
`/healthz` first, keeps serving through `--drain-delay`, drains in-flight
requests (`--shutdown-timeout`), and only then closes the WAL. All of this
is covered in docs/DESIGN_ANALYSIS.md sections 2 and 4.

The public endpoints are documented with
[swaggo/swag](https://github.com/swaggo/swag) annotations written directly
above their handler functions and above `cmd/api`'s `main()` (general API
info) - see `internal/apiserver/handlers.go` and `cmd/api/main.go`.
`make openapi` runs `swag init -g cmd/api/main.go --output api
--outputTypes json,yaml --parseInternal`, auto-installing a pinned `swag`
version into `$GOPATH/bin` the first time it's needed, and writes
`api/swagger.json` + `api/swagger.yaml`. Because annotations live on the
handlers themselves, the spec can't describe anything the code doesn't
actually do - there's no separate hand-maintained route table to drift out
of sync. The internal ingest endpoint deliberately carries no swag
annotations, so it's excluded from the generated spec. `swag` is used as a
codegen tool only (`--outputTypes json,yaml` skips the generated-Go-file
option), so it never becomes a runtime dependency of the built binaries -
`go.mod` stays stdlib-only.

### Health checks

`cmd/api` already runs a full HTTP server, so its `/healthz` is just
another route (see `internal/apiserver`). `cmd/streamer` and
`cmd/collector` (in both its `broker` and `collector` roles) don't
otherwise listen on any port, and the runtime image is distroless (no
shell), so an exec-based probe isn't an option either. `internal/healthz`
gives all three a tiny opt-in `/healthz` HTTP endpoint instead:
`--health-addr` (empty/disabled by default, so local multi-process runs on
one host - see "Sample user workflow" below - don't fight over a port) is
set explicitly in the Helm chart for every component, reporting `503`
until setup finishes (broker listener up / topic ensured / CSV loaded and
broker dialed) and `200` afterwards. For `cmd/streamer`/`cmd/collector`
specifically, it also flips back to `503` for as long as they're
reconnecting after losing their connection to the broker (see "Trade-offs"
below), and - for all three - the instant a shutdown signal is received -
so Kubernetes stops considering a pod ready without waiting for it to
fully exit or reconnect.

`/healthz`'s ready/not-ready flag legitimately goes `503` during a
normal, self-recovering broker reconnect - not just at startup or
shutdown - so the Helm chart never points a `livenessProbe` at it: doing
so would make Kubernetes kill a perfectly healthy, correctly-retrying pod
the moment an outage outlasted the probe's failure threshold, undoing the
whole point of reconnecting gracefully (this was Entry 8's fix - remove
`livenessProbe` entirely, since no distinct-from-readiness signal existed
yet). A later pass (Entry 10) added that signal properly instead of
leaving liveness unmonitored: `internal/healthz.Server.Beat()` (called at
every real unit of forward progress - a published row, a fetch attempt, a
broker-dial retry attempt) and `StartSelfBeat` (a ticker floor under
components like the broker whose own loop can go a long time with no
return, e.g. a long-polling, genuinely-idle partition fetch) back a
separate `/livez` endpoint, reporting unhealthy only once
`DefaultLivenessWindow` (30s) passes with no beat at all - which only
happens on an actual hang, not a graceful retry. `cmd/api` gets its own
`/livez` (in `internal/apiserver`, not `internal/healthz`) that calls
`ListGPUs` with a bounded timeout, specifically because its `/healthz`
never touches the store and so can't observe a wedged lock. (Its
`/healthz` is `200` except during a graceful shutdown's drain window,
when it deliberately returns `503 draining` so the pod leaves the
Service's endpoints before its listener closes.) Every component's `livenessProbe` points at `/livez`, its
`readinessProbe` at `/healthz` - deliberately different endpoints
everywhere, not the same one twice.

### Trade-offs: scale, performance, backpressure & availability

- **Scale (1-10 streamers, 1-10 collectors).** Both tiers scale by changing
  one Helm value (`streamer.replicaCount` / `collector.replicaCount`),
  which renders one single-replica Deployment per shard with its
  `--shard-index` baked into `args` at `helm template`/`helm install` time
  (`templates/streamer-deployment.yaml` / `collector-deployment.yaml`,
  both using `range ... until`) - `internal/mq.AssignPartitions` and
  `internal/telemetry.Shard` then use that index to compute a disjoint
  slice of partitions/rows. The trade-off is that this assignment is
  **static**: scaling requires a `helm upgrade` (which adds/removes
  per-shard Deployments and every surviving shard keeps its same index)
  rather than a live rebalance - acceptable for the exercise's "up to 10,
  not dynamically fluctuating under load" framing, but not a drop-in
  replacement for a real consumer-group protocol. The `[1, 10]` bound
  itself is enforced in three places that all agree: `cmd/streamer`'s/
  `cmd/collector`'s own `validateShardCount` (crashes a misconfigured
  pod loudly, with a clear log line, if violated); the Helm chart
  (`templates/_helpers.tpl`'s `gpu-telemetry.validate`, which `fail`s the
  *render itself* - `helm lint`/`helm template`/`helm install` all catch
  it before any pod is even created) for `streamer.replicaCount`,
  `collector.replicaCount`, **and** `api.replicaCount` (which must be
  exactly `1` - unlike the shard counts, nothing in `cmd/api` itself
  enforces this, since there's no equivalent "shard index" concept
  there to validate; the Helm-level check is the only guard, closing
  what would otherwise be a silent-wrong-data footgun - see "Known
  limitations"); and this README.
- **Zero-owned-shard edge case, handled the same way on both tiers.**
  `internal/mq.AssignPartitions` can return zero partitions for a given
  collector shard (if `collector.replicaCount` exceeds the topic's
  partition count); `internal/telemetry.Shard` - which hashes rows by
  `Hostname`, not position - can likewise leave a streamer shard with
  zero rows if `streamer.replicaCount` exceeds the CSV's number of
  distinct hosts. Both are reachable, valid configurations, not bugs,
  and both are now handled identically: log it plainly, report `/healthz`
  ready (there's nothing wrong, just nothing to do), and idle until a
  shutdown signal - not exit. The collector side was always built this
  way; the streamer side originally exited with an error instead, which
  on an input exercising this case would have crash-looped that shard's
  Deployment forever (Kubernetes restarting a pod whose outcome a
  retry can never change) - confirmed by deliberately constructing a
  2-host CSV and running all 10 shard indices against it: 8 correctly
  logged `"owns zero rows; idling"` and stayed up, rather than exiting.
- **Performance.** The CSV is loaded into memory once per streamer
  (a few thousand rows - trivial), so steady-state streaming is just a
  timer tick plus a channel send/RPC call, not repeated disk I/O. The
  store's per-GPU slices use binary-search insertion and binary-search
  range queries, so both ingestion and `start_time`/`end_time` queries are
  `O(log n)` to locate a position (insertion is still `O(n)` to shift the
  slice - fine at this project's data volumes; a production rewrite would
  reach for a structure with `O(log n)` insertion too, e.g. a skip list or
  a real time-series store, if profiling ever showed it mattered).
- **Backpressure.** Every partition is a fixed-capacity queue (a ready
  slice bounded by `pipeline.bufferSize`, plus the in-flight messages
  awaiting ack); `Publish` blocks once it's full instead of growing memory
  without bound.
  This means a slow collector tier directly slows down streamers (by
  design - better to have producers wait than for the broker process to
  run out of memory), and it's why the broker's partition count and buffer
  size (Helm `pipeline.partitions`, `pipeline.bufferSize`) are the two knobs that
  matter most for sizing a real deployment: too few partitions and
  collector replicas beyond that count sit idle (`mq.AssignPartitions`
  gives them nothing); too small a buffer and a brief collector hiccup
  stalls every streamer sharing that partition.
- **Availability** (the default single-node install; for leader/standby
  HA of the broker and the api see "Production deployment" below and
  [docs/PRODUCTION.md](docs/PRODUCTION.md)). The broker is a single replica (an
  at-least-once in-memory queue needs one place that owns "what hasn't
  been acked yet") and the API gateway's store is intentionally a single
  in-memory instance (there's no shared backend for multiple API replicas
  to agree on). Both are therefore single points of failure in this
  exercise's design - a restart loses in-flight (unacked) messages and any
  telemetry not yet durably stored elsewhere. Streamers and collectors, by
  contrast, are stateless and horizontally redundant: losing any one of up
  to 10 replicas costs only its shard's throughput, not correctness, and
  Kubernetes restarts that shard's single-replica Deployment with the same
  `--shard-index` it always had (baked into the Deployment's spec, not
  derived from anything at runtime). A streamer/collector doesn't even
  need to be restarted when the *broker* is what comes back - both detect
  a lost connection (`mq.IsConnectionLost`) and reconnect on their own via
  the same retry-with-backoff dial used at startup, flipping `/healthz` to
  not-ready for the duration rather than crashing or spinning; confirmed
  live by killing and replacing a broker mid-stream (see PROMPTS_LOG.md
  Entry 7 and docs/K8S_E2E_REPORT_2.md). See "Known limitations" below for
  what a production hardening pass would change first.

### Known limitations (explicitly out of scope for this exercise)

> Several items below were closed by the production pass and are
> available opt-in (see "Production deployment" and
> [docs/PRODUCTION.md](docs/PRODUCTION.md)):
> - api HA (a StatefulSet with synchronous replication);
> - broker HA (leader/standby via a Lease);
> - consumer groups instead of static partition assignment;
> - redelivery of a crashed consumer's batch;
> - internal mTLS, including an authenticated ingest endpoint.
>
> The original text is kept where it still describes the *default*
> single-node install.

- In the default install, `cmd/api` is not horizontally scaled (`api.replicaCount`
  stays at 1) - durability across a *restart* is now solved by
  `--wal-path`/`store.PersistentStore` (see "Collector & Store" above),
  but that's a single append-only file with no concurrent-writer
  protocol, so it doesn't make a *second concurrent replica* safe; two
  `cmd/api` processes writing the same WAL file would corrupt it. Scaling
  `cmd/api` out would need a real shared backend (behind the same
  `store.Store` interface, which was kept behind an interface for exactly
  this reason) or a WAL-per-replica-plus-merge scheme, neither of which
  this pass implements. The Helm chart now `fail`s its own render if
  `api.replicaCount` is ever set to anything but `1` (see "Trade-offs"
  above), so this stays a documented design boundary rather than a value
  someone could quietly set wrong and get silently inconsistent query
  results from (no scheduling conflict to notice it by, unlike the PVC
  case below, if `api.persistence.enabled` were also off).
- ~~The WAL file only grows~~ - fixed: see "Compaction" above
  (`WAL.Compact`, called automatically after every replay and optionally
  on `--wal-compact-interval`).
- The api pod's PVC is annotated `helm.sh/resource-policy: keep` (see
  `deployments/helm/gpu-telemetry/templates/api-pvc.yaml`) so a `helm
  uninstall`, or toggling `api.persistence.enabled` back to `false`,
  doesn't delete it or the telemetry on it - but that also means it's
  never cleaned up automatically either; deliberately discarding old
  telemetry needs an explicit `kubectl delete pvc`.
- If `api.persistence.enabled` (the chart's default) and the cluster has
  no usable `StorageClass` (no default, and `api.persistence
  .storageClassName` wasn't set to one that exists), nothing fails
  loudly: `helm install`/`upgrade` only create objects, they don't wait
  for them, so the PVC is created but stays `Pending` forever and the
  api pod never schedules - `kubectl get pvc,pods` is how you'd notice
  (also printed in `NOTES.txt` after every install/upgrade). Not
  something the chart can safely detect and fail on at render time
  (`helm template`/`helm lint` run with no cluster connection at all, so
  there's no reliable "no default StorageClass" signal available then
  that wouldn't also misfire during every offline render) - documented
  instead.
- In the default install, the broker is a single replica (a single point
  of failure), and partition assignment is static (set by replica count).
  `broker.ha.enabled` adds a synchronously replicated standby, and
  `collector.mode: group` gives broker-managed partition leases with live
  rebalancing.
- Collector→API ingestion is at-least-once, not exactly-once: a collector
  that times out waiting for an ingest ack but whose write actually landed
  will retry. `MemoryStore.Put` now dedupes retries that are identical in
  `(uuid, metric_name, timestamp)` (see "Bounded retention" /
  "Idempotent writes" above), so a retried sample overwrites in place
  rather than double-counting - but a retry that legitimately carries a
  *different* value for the same instant (e.g. a collector that reads a
  changed value on redelivery) will silently win over whichever write
  landed last, since there's no vector clock or write-time tiebreaker to
  distinguish "retry of the same observation" from "a newer observation
  that happens to share a timestamp".
- ~~A collector's `Nack`-triggered redelivery had no backoff~~. Fixed: the
  collector now backs off exponentially (100 ms → 5 s) after a failed store
  write (`TestPartitionConsumerBacksOffAndRedeliversOnWriteFailure`). The
  original note follows for the record. A collector's `Nack`-triggered
  redelivery of a message whose write to the API failed had no backoff: if the API is down for a sustained
  period, the collector retries as fast as the broker will redeliver,
  observed live at ~57k redelivery attempts in under 10 seconds against a
  deliberately-killed API (`docs/TEST_REPORT.md`). This is distinct from
  - and smaller in impact than - the live-broker-connection-loss busy
  loop fixed in PROMPTS_LOG.md Entry 7 (which had no backoff at all and
  never recovered without a manual restart): here the broker's own
  bounded buffer and `Nack`'s best-effort semantics already cap how fast
  this can spin, and it resolves itself the moment the API comes back,
  but it would still be worth a capped backoff if this were hardened
  further.
- ~~A collector that crashed mid-batch lost that batch.~~ Fixed: the
  broker now tracks in-flight messages and redelivers them after the
  visibility timeout, or immediately when a consumer-group member's lease
  expires (`TestCrashedConsumerBatchIsRedelivered`,
  `TestExpiredMemberIsReassignedAndItsBatchRedelivered`). A collector
  that loses its broker connection mid-batch still retries the store
  write itself. docs/DESIGN_ANALYSIS.md section 2 has the full
  failure-mode table.
- HA replication is synchronous only to *in-sync* standbys: a standby
  that stops pulling for 5 s is dropped from the sync set, so that a dead
  standby can't stall ingest. A leader failure inside that window can
  lose the writes accepted during it. This is alerted on, and
  docs/PRODUCTION.md "Limits of the HA design" covers it.
- WAL replay tolerates corruption: torn, garbage or over-long lines are
  skipped, counted and logged rather than failing startup. Skipped lines
  are, by definition, entries that can't be recovered.
- Per-GPU retention is bounded (`--max-samples-per-gpu`, default 10000):
  queries and summaries only ever see the most recent window of samples
  for a given GPU, not its full lifetime history, once that cap is
  exceeded. `SampleCount`/`total_samples` aren't reduced by eviction
  within a process, but after a restart they're rebuilt from the
  compacted WAL, so they then equal the retained count (see "Bounded
  retention" above).
- `GET /api/v1/gpus/{id}/telemetry` resolves `{id}` against `uuid` first,
  then falls back to `gpu_id` only if exactly one known GPU has it -
  `gpu_id` repeats across hosts (every host has a "gpu 0"), so an ambiguous
  `gpu_id` returns `409 Conflict` rather than guessing which host was
  meant. Callers that care about a specific host should query by `uuid`.

### Production hardening pass

A later pass (PROMPTS_LOG.md Entries 10+) closed several gaps a
production deployment - as opposed to this exercise's original scope -
would need. What changed, and what's a documented recommendation instead
of a code change:

- **Liveness, done properly.** Every component's `livenessProbe` used to
  be removed entirely (Entry 8) because the only signal available
  (`/healthz`'s readiness flag) legitimately goes "not ready" during a
  normal reconnect, and a liveness probe watching that would kill a
  healthy, correctly-retrying pod. Now there's a real, separate signal:
  `internal/healthz.Server.Beat()`/`StartSelfBeat` track actual forward
  progress (a published row, a fetch attempt, a retry - not just
  "ready"), exposed as `/livez`, and `cmd/api` gets its own `/livez` that
  calls into the store (unlike `/healthz`, which never touches it and so
  can't see a wedged lock). `livenessProbe` is back in the chart,
  pointed at `/livez`, not `/healthz`.
- **Structured logging.** Every `log.Printf`/`log.Fatalf` call across
  `cmd/*` and `internal/apiserver` is now `log/slog` with a JSON handler
  (stdlib, no new dependency) - queryable by field (`collector_id`,
  `partition`, `err`, ...) rather than grepped by substring.
- **Observability.** `internal/mq`'s per-partition `Stats()` (buffered/
  capacity/delivered/acked/nacked/dropped) existed but was never exposed
  anywhere; the broker now serves it as JSON on `GET /stats` (on the same
  `--health-addr` listener, no new port).
- **Durability.** See "Collector & Store" above - `--wal-path`, on by
  default in the chart via a PVC.
- **Resource requests/limits** are set for every component (previously
  `resources: {}` everywhere - no scheduling guarantee, no OOM ceiling).
- **PodDisruptionBudget**, one per component (`maxUnavailable: 1`, not
  `minAvailable` - every component here is single-replica per shard, and
  a `minAvailable: 1` PDB on a 1-replica workload can never be
  voluntarily disrupted at all, which blocks legitimate node drains
  forever waiting on a budget that can never be satisfied).
- **`checksum/config` annotations** on broker/collector/streamer (not
  `cmd/api`, which takes no ConfigMap values) so a `helm upgrade` that
  only changes a ConfigMap value (e.g. `pipeline.interval`) actually
  rolls the pods that read it, instead of silently not taking effect
  until something else happened to restart them.
- **Optional API-key auth** (`api.auth.enabled`, off by default so the
  documented zero-config curl workflow keeps working) on the public query
  endpoints via `X-API-Key`, constant-time-compared
  (`internal/apiserver/auth.go`). Deliberately *not* extended to the
  internal ingest endpoint - that's a cluster-internal trust boundary,
  better enforced with a `NetworkPolicy` restricting who can reach it
  than by distributing the same key to every collector too (not
  implemented in that pass; there is now an opt-in `networkPolicy.enabled`,
  see "Observability, shutdown, security & scale pass" below).
- **TLS: recommended at the ingress/mesh layer, not implemented in-app.**
  (Since then, the opt-in Envoy sidecar, `api.envoy.tls`, terminates TLS
  or mTLS in the api pod without touching the app; see below.)
  Terminating TLS inside `cmd/api` would mean this repo owning
  certificate issuance, rotation and Secret-mounting - solved better and
  more conventionally by an Ingress controller (`cert-manager` +
  ingress-nginx, say) or a service mesh sidecar in front of the plain-HTTP
  `ClusterIP` Service already here, which is what a real cluster would
  put in front of any internal HTTP service, not just this one.
- **HPA: deliberately not added *for static shards*, because it doesn't
  fit them** (since then, `collector.mode: group` makes collectors one
  scalable Deployment, with an optional HPA or KEDA ScaledObject). A `HorizontalPodAutoscaler` scales the `replicas` field
  of *one* Deployment/StatefulSet; `cmd/streamer`/`cmd/collector` are N
  independent single-replica Deployments (one per shard, with
  `--shard-index` baked in at template time - see "Trade-offs" above), so
  there's no single object an HPA could resize - it would need to create
  or delete whole Deployments, which isn't what an HPA does. Making these
  genuinely HPA-compatible would mean a real architectural change (e.g. a
  StatefulSet with ordinal-derived shard indices, replacing the
  `helm upgrade --set replicaCount=N` scaling model this chart uses
  today) - out of scope here; adding an HPA object that doesn't actually
  work would be worse than not having one.

### Observability, shutdown, security & scale pass

A further pass covered seven areas.
**[docs/DESIGN_ANALYSIS.md](docs/DESIGN_ANALYSIS.md) has the full analysis
and every measured number**; in summary:

- **Logging.** `--log-level=debug|info|warn|error` on every binary (chart
  `pipeline.logLevel`), with one level policy (`internal/logging`):
  - INFO is lifecycle events plus time-based progress summaries with
    rates (`--progress-interval`).
  - DEBUG is per-row, per-message and per-ingest-request detail.
  - Internal ingest and probe requests no longer log at INFO; previously
    the API logged one line per telemetry row.
  - The broker also serves Prometheus `/metrics`, with queue depth per
    partition.
- **Graceful shutdown.** Real bugs fixed (the full list of seven findings
  is in the doc), including:
  - `cmd/api` exited before `Shutdown`/WAL close finished.
  - A collector could lose a message the broker had already dequeued for
    a cancelled fetch.
  - The broker dropped its buffers on every restart; it now drains.
  - A deleted or evicted api pod's replacement could replay and compact
    the WAL while the old pod was still writing, losing those writes. A
    `flock` on the WAL now enforces a single writer.

  Grace periods are now set in the chart and validated against the drain
  and shutdown timeouts at render time.
- **Security.**
  - A restricted Pod Security Standard by default on every pod:
    non-root, `readOnlyRootFilesystem`, all capabilities dropped,
    `seccompProfile: RuntimeDefault`.
  - Opt-in OAuth 2.0 / OIDC bearer tokens (`api.oidc.*`): JWKS discovery
    and rotation; `iss`/`aud`/`exp`/`nbf`/scope checks; asymmetric
    algorithms only.
  - Opt-in NetworkPolicies (`networkPolicy.enabled`) fencing the broker
    and the unauthenticated ingest endpoint.
- **Envoy sidecar** (`api.envoy.enabled`): TLS or mTLS, timeouts, retries,
  JSON access logs, and a hard 403 on `/internal/*` at the edge.
- **Blue/green** (`blueGreen.slot` plus a `blueGreen.routerOnly` release):
  two independent slot releases and a router Service, cut over atomically
  with one `helm upgrade`, without sharing a WAL or shard indices.
- **gRPC vs `net/rpc` vs REST.** The per-call round trip was the
  bottleneck, not the encoding, so batching captured about 98% of the
  available gain without changing transports. gRPC is recommended first
  for a streaming broker consume path, not as a blanket rewrite.
- **Scale.**
  - `make bench` runs per-layer benchmarks; `make loadtest` (`cmd/loadgen`)
    runs the real broker, collector loop and API end to end.
  - Batching took end-to-end throughput from about 6.3k to about 650k
    msgs/s on one machine. A 2 GB run (12.95M rows) sustained 654k msgs/s
    with bounded memory.
  - With the WAL: 213 → 72k msgs/s.
  - The analysis covers what "nanoseconds" really applies to (atomics:
    4 ns; an RPC: 100 µs; an fsync: 4 ms), sizing formulas, and what
    1M/s and 10M/s would actually require.
- **Dynamic scaling and FIFO.** Why static shards can't be driven by an
  HPA, and the design for queue-depth autoscaling (consumer groups and
  leases, using the new `/metrics`). Why per-GPU ordering, not strict
  FIFO, is the right guarantee, and where Nack reordering is absorbed by
  the time-sorted store.

### Pushing images to a registry / Artifactory

Every verification in this repo (`PROMPTS_LOG.md`, `docs/K8S_E2E_REPORT*
.md`) deployed locally: `make docker-build` followed by
`eval $(minikube docker-env)` (or `kind load docker-image`), so the three
images are built directly into the cluster's own container runtime and
`values.yaml`'s bare `repository:tag` (no registry host) resolves them
with no push step at all. That's deliberate for this exercise and not a
gap to fix - nothing in the brief asks for a registry, and local
build-and-load is the simplest path to "see it actually running."

For a real remote cluster (not local minikube/kind), the images do need
to go somewhere that cluster can reach - a container registry, which can
be a public one (GitHub Container Registry, Docker Hub) or a private one
(an internal Artifactory/Harbor/Nexus instance):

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

`global.imageRegistry` (added alongside this pass) is read by every
component's image reference (`templates/_helpers.tpl`'s
`gpu-telemetry.image`), so this is the one value to set rather than
overriding `streamer.image.repository`/`collector.image.repository`/
`api.image.repository` separately. If your registry needs
authentication, create a pull secret (`kubectl create secret
docker-registry regcred ...`) and pass `--set
global.imagePullSecrets[0].name=regcred`; every pod template references
it.

## Repository layout

```
cmd/streamer/     entrypoint: stream a CSV shard over the queue
cmd/collector/    entrypoint: either --role=broker (host the queue) or
                  --role=collector (consume + forward to the API)
cmd/api/          entrypoint: REST API gateway (swag-annotated)
internal/mq/      the custom message queue (library + net/rpc transport)
internal/telemetry/ CSV row model, loader, sharding, streaming loop
internal/store/   typed telemetry entry, in-memory store, HTTP writer
internal/apiserver/ HTTP handlers, swag annotations, logging middleware, auth
internal/collector/ the collector's batched consume loop (shared with cmd/loadgen)
internal/healthz/ opt-in /healthz endpoint for the streamer/collector/broker
internal/logging/ --log-level parsing, JSON slog setup, periodic progress logs
internal/oidc/    stdlib-only OAuth2/OIDC JWT bearer-token verifier (JWKS)
cmd/loadgen/      end-to-end load generator / benchmark harness
docs/             test reports and docs/DESIGN_ANALYSIS.md
api/              generated OpenAPI spec (swagger.json / swagger.yaml)
data/             sample DCGM CSVs used by the streamer
deployments/docker/ one Dockerfile per binary + a docker-compose.yml for local use
deployments/helm/gpu-telemetry/ Helm chart for the whole stack
```

## Build & test

```sh
go mod tidy          # stdlib only - no external modules, this is a no-op
make build            # -> bin/streamer, bin/collector, bin/api
make test             # go test -race -cover ./... + a total coverage line
make bench            # per-layer micro-benchmarks (see docs/DESIGN_ANALYSIS.md)
make loadtest         # end-to-end load test; e.g. make loadtest LOADGEN_ARGS="--bytes=2GB"
make openapi          # (re)generate api/swagger.json and api/swagger.yaml via swag
make docker-build      # build the three container images (tagged VERSION and latest)
make helm-check       # helm lint + 514 chart option combinations (needs a cluster for the schema check)
```

`make test` runs every package's unit tests with the race detector (215
top-level tests, zero race warnings as of this pass). Per-package coverage
(`internal/healthz` varies by about ±1% between runs, because some of its
paths are timing-dependent):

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

The low `cmd/*` numbers are flag parsing and process wiring: HA and TLS
setup, signal handling, the broker's EndpointSlice loop. That code is
exercised by the live and CI end-to-end runs (`scripts/e2e-k8s.sh`) rather
than unit tests; the logic it wires together lives in the `internal/*`
packages above.

The three `cmd/*` packages are thin flag-parsing `main` functions over
already-tested internal packages; each now also has direct unit coverage
of its testable seams (`cmd/api`'s `buildServer`, `cmd/collector`/
`cmd/streamer`'s `validateShardCount`/`validateRole` flag validators and
`dialBrokerWithRetry`, `cmd/api`'s graceful-shutdown `serve`, and
`cmd/collector`'s `/metrics` formatter; the consume loop itself moved to
`internal/collector`), plus
`internal/mq`'s `IsConnectionLost`, but `main()` itself - which binds real
sockets, dials a real broker, and blocks on OS signals - is intentionally
left to the live smoke test below rather than mocked out. Total coverage
reads slightly lower than earlier passes specifically because of this:
the reconnect-on-live-connection-loss loops added to `cmd/streamer`'s and
`cmd/collector`'s `main()` (PROMPTS_LOG.md Entry 7) add lines that only a
live broker restart exercises, which is deliberately not force-fit into a
unit test - see "Use of AI assistance" below for how that fix was
actually verified instead.

`make openapi` installs `swag` (pinned version) into `$GOPATH/bin` on
first use - no manual tool installation step is required.

## Production deployment

The steps below install the simple single-node demo. For a real cluster,
use the production overlay:

```sh
helm install gpu-telemetry deployments/helm/gpu-telemetry \
  -f deployments/helm/gpu-telemetry/values-production.yaml \
  --set tls.certManager.issuerRef.name=<your-cluster-issuer>
```

It enables:
- broker leader/standby HA;
- a 3-replica api with synchronous replication;
- collectors in a consumer group with an HPA;
- internal mTLS via cert-manager;
- NetworkPolicies and Prometheus alert rules;
- streamers scraping NVIDIA dcgm-exporter on every GPU node.

[docs/PRODUCTION.md](docs/PRODUCTION.md) covers prerequisites, failover
behaviour and its limits, scaling, metrics, upgrades, backup and a runbook.

Every push runs CI (`.github/workflows/ci.yml`):
- unit tests on both `go.mod`'s minimum (Go 1.23) and the latest stable Go;
- `make helm-check` (19 must-fail validations and 514 option combinations
  validated against a real API server);
- end-to-end tests on a 3-node kind cluster with Calico
  (`scripts/e2e-k8s.sh`): the README install; the production overlay
  with leader kills, a collector crash, NetworkPolicy and mTLS checks, and
  a no-data-loss check; and a 10-minute soak with repeated failovers.

## Installation workflow (Kubernetes / Helm)

Assumes a cluster already exists and `kubectl`/`helm` point at it (e.g.
`minikube start` or `kind create cluster` first, if you don't have one yet).

```sh
# Local minikube/kind: load the images into the cluster's own runtime -
# no registry needed. For a remote cluster instead, see "Architecture &
# design considerations" > "Pushing images to a registry / Artifactory".
eval $(minikube docker-env) && make docker-build
# kind instead (the chart deploys the VERSION tag, 1.0.0, by default):
#   make docker-build && kind load docker-image \
#   gpu-telemetry-streamer:1.0.0 gpu-telemetry-collector:1.0.0 gpu-telemetry-api:1.0.0

helm install gpu-telemetry deployments/helm/gpu-telemetry \
  --set streamer.replicaCount=3 \
  --set collector.replicaCount=3

kubectl port-forward svc/gpu-telemetry-gpu-telemetry-api 8080:8080
```

Scaling streamers/collectors (up to 10 each, per the exercise's cap) is a
`helm upgrade gpu-telemetry deployments/helm/gpu-telemetry
--reset-then-reuse-values --set streamer.replicaCount=... --set
collector.replicaCount=...` away - each replica is rendered as its own
single-replica Deployment with `--shard-index` baked into its args at
template time, so no manual per-replica configuration, and no particular
Kubernetes version's downward-API surface, is needed.

**Upgrading an existing release:** use `--reset-then-reuse-values`
(Helm ≥ 3.14), not `--reuse-values`. `--reuse-values` reuses *only* the
release's stored values, so values keys added by a newer chart don't exist
at all, and the templates fail with a nil-pointer error. This was reproduced
upgrading a release installed from an older version of this chart.
`--reset-then-reuse-values` starts from the new chart's defaults, then
applies the release's previous values and any `--set`.

## Sample user workflow

Locally, without Kubernetes:

```sh
make build

./bin/collector --role=broker --listen-addr=:9090 --partitions=4 &
./bin/api --addr=:8080 &
./bin/collector --role=collector --broker-addr=localhost:9090 \
  --api-addr=http://localhost:8080 --shard-index=0 --shard-count=1 &
./bin/streamer --csv=data/dcgm_metrics_20261216_current_date.csv \
  --broker-addr=localhost:9090 --interval=50ms --shard-index=0 --shard-count=1 &

curl http://localhost:8080/api/v1/gpus
curl "http://localhost:8080/api/v1/gpus?hostname=mtv5-dgx1-hgpu-031"
# The streamer stamps each row with the *current* time (not the CSV's), so
# query a window around now - e.g. today in UTC:
curl "http://localhost:8080/api/v1/gpus/<uuid>/telemetry?start_time=$(date -u +%Y-%m-%d)T00:00:00Z&end_time=$(date -u +%Y-%m-%d)T23:59:59Z"
curl "http://localhost:8080/api/v1/gpus/<uuid>/telemetry?metric_name=DCGM_FI_DEV_GPU_UTIL&limit=10"
curl "http://localhost:8080/api/v1/gpus/<uuid>/summary"
curl "http://localhost:8080/api/v1/fleet/summary"
curl http://localhost:8080/livez    # deeper than /healthz - actually calls into the store

# With --api-key set on the api binary (off by default - see
# "Production hardening pass" above), every curl above except /healthz
# and /livez needs:
curl -H "X-API-Key: <key>" http://localhost:8080/api/v1/gpus

# With --health-addr set on the broker/collector (--role=broker shown):
curl http://localhost:9190/stats    # per-partition queue depth/delivered/acked/nacked/dropped
curl http://localhost:9190/metrics  # the same, in Prometheus text format

# Per-message diagnostics on any binary (default is info):
./bin/collector --role=collector --log-level=debug ...

# End-to-end load test (self-contained: starts its own broker/collectors/api):
go run ./cmd/loadgen --messages=1000000          # or --bytes=2GB, --rate=100000 --duration=30s, --wal
```

Or with Docker Compose (builds all three images and wires one broker, two
collector shards, two streamer shards and the API together):

```sh
docker compose -f deployments/docker/docker-compose.yml up --build
```

This exact workflow (broker, api, one collector, one streamer, against the
real 2,470-row sample CSV) was run manually end-to-end while building this
project: it streamed 5,209 messages with zero malformed rows and zero
write errors, `GET /api/v1/gpus` returned 247 distinct GPUs, time-windowed
queries matched expected inclusive bounds, and `SIGINT` to all four
processes produced a clean, log-confirmed shutdown with no leftover
processes.

It was run again after the telemetry-query/fleet-analytics/storage-
hardening pass (`PROMPTS_LOG.md` Entry 4), this time for `SIGTERM`: broker,
api, one collector and one streamer against the same CSV at
`--interval=50ms`, hit with `curl` against every endpoint above
(`?hostname=`, `?metric_name=&limit=`, `/summary`, `/fleet/summary`, plus
a deliberately oversized ingest POST), then `SIGTERM`'d. `limit=0`
correctly returned `400`; the oversized POST correctly returned `413`;
`/fleet/summary` reported accurate `total_gpus`/`total_hosts` and a
populated `hotspots` list; and all four processes logged a clean shutdown
("shutting down (processed=... malformed=0 write_errors=0)" for the
collector, matching log lines for the other three) with no leftover
processes afterward.

## Use of AI assistance

This project was built in collaboration with Claude (Anthropic's Claude
Code). **[`PROMPTS_LOG.md`](PROMPTS_LOG.md) has the verbatim prompt text
for every round of work** plus a per-prompt breakdown of what was
generated directly vs. what needed manual intervention; this section is
the narrative summary. Roughly, by phase:

**Repo/project bootstrap.** The initial prompt specified the full
directory layout (`cmd/streamer`, `cmd/collector`, `cmd/api`,
`internal/mq`, `internal/telemetry`, `internal/store`,
`deployments/docker`, `deployments/helm`, `api/`), the Makefile targets,
and the functional requirements for each component (CSV schema inspection
via `head -n 5`, the custom-MQ constraints, the streamer/collector/API
behavior). Claude inspected the CSV schema, read the assignment PDF, and
then had to make and document several architectural decisions the prompt
left open - most importantly, *how do three separate OS processes share
one in-memory queue, and how does a horizontally-scaled collector tier
share one queryable store, given the layout explicitly has no `cmd/broker`
and no external database?* The decisions reached (broker-is-a-collector-
role; collector forwards to API over HTTP rather than owning the store
directly) are documented above and were made by reasoning through the
constraints rather than from a single prompt/response - this was the
highest-judgment part of the build.

**Code bootstrap.** All Go source (`internal/mq`, `internal/telemetry`,
`internal/store`, `internal/apiserver`, and the three `cmd/*` entrypoints)
was written directly by Claude from the architecture above, in one
continuous pass, then compiled and iterated on immediately
(`go build ./...`, `go vet ./...`) until clean. A follow-up pass (Entry 2
in `PROMPTS_LOG.md`) replaced the initial hand-rolled OpenAPI generator
with `swag` annotations, added production HTTP-server timeouts and request
logging, and renamed the project's GoLand/module identity away from the
IDE's default "AwesomeProject" placeholder.

**Unit tests.** Also written directly by Claude, package by package,
immediately after each package's implementation, then run with
`go test -race -cover` and fixed on failure. One real bug was caught this
way: the first version of `partition.publish` used a plain 3-way
`select { case ch<-msg: ...; case <-ctx.Done(): ...; case <-closed: ... }`,
which let a publish that found room in the buffer race against (and
sometimes win over) an already-closed broker, since Go picks
pseudo-randomly among simultaneously-ready `select` cases - a close
happening concurrently with a publish could silently "succeed" instead of
returning `ErrClosed`. `go test -race` surfaced this as a flaky
`TestCloseUnblocksPublishAndNext` failure (not every run - exactly the
kind of bug that's easy to miss by inspection and that the test suite
exists to catch). The fix was a non-blocking priority check of the
`closed` channel before attempting the send; this is called out directly
in `internal/mq/partition.go`'s comments. This is the one place a prompt
("write the bounded-buffer publish/next logic") fell short of correct
code on the first pass and needed a manual-style follow-up fix driven by
test output, not a second guess.

**Build/deployment env.** The Makefile, three Dockerfiles (multi-stage,
`golang:1.23-alpine` build stage (since moved to `golang:1.27-alpine`: images are built with a supported, security-patched Go; `go.mod` keeps 1.23 as the minimum) → `distroless/static-debian12:nonroot`
runtime), `docker-compose.yml`, and the Helm chart (broker/api Deployments,
one range-generated single-replica Deployment per streamer/collector
shard, `_helpers.tpl`, `values.yaml`, `NOTES.txt`) were all written
directly by Claude, then validated (`helm lint`, `helm template`) rather
than taken on faith - `helm lint --strict` passed with no errors and
`helm template` was read back (including at `replicaCount=10` for both
tiers) to confirm the generated manifests (image references, env vars,
per-shard `--shard-index` values) looked correct before being treated as
done. Actual `docker build`/cluster deployment was not run in this
environment (no running Docker daemon available at the time), so the
images themselves are unverified beyond manual review of the Dockerfiles -
flagged here rather than glossed over. A later pass (Entry 3 in
`PROMPTS_LOG.md`) added `internal/healthz` plus `readinessProbe`/
`livenessProbe` wiring for the streamer/collector/broker in the chart,
after confirming - by reading the existing repo, not by assumption - that
the Dockerfiles, replica-count scaling, and most of the README content
this round asked for already existed from Entries 1-2.

*(Update, Entries 6-9: a Docker daemon and a real Kubernetes cluster
- `minikube` via Colima - did eventually become available in a later
session, so `make docker-build` and a full live deployment, including
scaling to 10/10 replicas and killing/replacing the broker pod, have
since actually been run; see `docs/K8S_E2E_REPORT.md`,
`docs/K8S_E2E_REPORT_2.md`, and `PROMPTS_LOG.md`.)*

**What wasn't AI-automated:** the actual choice of architecture for
cross-process queue + store sharing (described above), the decision to
keep the MQ dependency-free and build the RPC layer on `net/rpc` rather
than hand-rolling a wire protocol, and verifying the full pipeline by
actually running all four binaries locally and inspecting real output
(`curl` responses, log lines, process exit) rather than only trusting
`go build`/`go test` - all were deliberate engineering judgment calls
applied on top of what a prompt alone would produce, not generated
unsupervised and taken at face value.

**Telemetry query enhancements, storage hardening & fleet analytics**
(Entry 4 in `PROMPTS_LOG.md`). A large follow-up pass added `metric_name`/
`limit` filtering and `hostname`/`model_name` filtering to the existing
endpoints, two new read endpoints (per-GPU `/summary`, fleet-wide
`/fleet/summary`), bounded per-GPU retention with oldest-first eviction,
idempotent duplicate-write handling, NaN/Inf rejection in
`store.ParseEntry`, an `http.MaxBytesReader` cap on the ingest endpoint,
and the accompanying unit/integration tests, `swag`/Helm/live-smoke
verification. As with earlier entries, Claude read the current state of
every file it was about to touch before changing it (not assumed from the
spec files or from memory of having written it originally), which is what
caught that `store.Reader`'s method signatures needed to change
(`ListGPUs`/`Query` gained filter structs) rather than growing a second,
parallel set of filtered methods alongside the originals - a cleaner
result than the prompt's phrasing ("add optional query parameters")
would have produced on its own if applied as a literal diff. Docker
images could not be rebuilt/verified in this pass either (still no
running Docker daemon in this environment); `helm lint --strict` and
`helm template --set streamer.replicaCount=10 --set
collector.replicaCount=10` stood in for it, as in every prior entry, and
the live smoke test (see "Sample user workflow" above) exercised every
new endpoint, the `400`-on-invalid-`limit` path, and the `413`-on-oversized-
ingest path against the real binaries, not just `go test`.
