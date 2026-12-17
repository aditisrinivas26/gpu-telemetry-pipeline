# Design analysis: observability, shutdown, deployment patterns, security, transport, scale and ordering

This document answers seven production-readiness questions about the
pipeline. For each one it says what was **changed in code** (with the
tests that pin it), what was **measured**, and what is a **documented
recommendation** rather than an implementation. Every number below was
produced in this repository by `go test -bench` or `cmd/loadgen`. The
machine was a 12-core Apple M2 Pro with 32 GB of RAM and macOS APFS on SSD,
running Go 1.27 with `GOMAXPROCS=12`. All components ran on that one machine
over loopback TCP. Read the absolute figures as an upper bound for one
broker plus one API on one host with zero network latency. The ratios
between them are what carry over to a cluster.

> **How this relates to the README.** This analysis was written during the
> observability, shutdown, security and scale pass. The production pass
> that followed implemented several of its recommendations: redelivery
> with a visibility timeout, consumer groups, broker and api HA, and
> internal mTLS. The sections below are updated to match. Where they
> describe how the code used to behave, they say so. The
> [README](../README.md) describes the current design, and
> [PRODUCTION.md](PRODUCTION.md) the production deployment.

Contents:

1. [Logging and observability](#1-logging-info--debug-and-observability)
2. [Graceful shutdown](#2-graceful-shutdown)
3. [Blue/green and an Envoy sidecar](#3-bluegreen-deployment-and-the-envoy-sidecar)
4. [Security and OAuth 2.0 / OIDC](#4-security-and-oauth-20--oidc)
5. [gRPC vs `net/rpc` vs JSON/HTTP](#5-grpc-vs-netrpc-vs-jsonhttp)
6. [2 GB ingestion, 1M/s and 10M/s, "nanoseconds", load testing](#6-2-gb-ingestion-1-millions-and-10-millions-and-processed-in-nanoseconds)
7. [Dynamic scaling and FIFO ordering](#7-dynamic-scaling-and-mq-fifo-ordering)

---

## 1. Logging (INFO & DEBUG) and observability

### What was wrong

- **No log levels at all.** Every binary installed `slog.NewJSONHandler(os.Stdout, nil)`, so the level was fixed at INFO and there was no way to turn on diagnostics.
- **The API logged every ingest at INFO.** `withRequestLogging` wrote one INFO line per request, and a collector made one `POST /internal/v1/telemetry` per telemetry row, so the API produced one log line per message. At 10k msg/s that is 10k JSON lines/s from a single pod. It also logged kubelet probes at INFO.
- **Progress logging was count-based.** The streamer logged "published messages" every 500 rows. That is silent at low rates (about one line every 8 minutes at 1 row/s) and floods at high ones (2,000 lines/s at 1M/s). The collector and broker had no progress logging at all, so their throughput was invisible.

### What changed

- `internal/logging`: a shared `--log-level=debug|info|warn|error` flag on all three binaries (and both collector roles). It is rendered from `pipeline.logLevel` in the chart and rejected loudly if invalid. The package doc defines the level policy every call site follows:

  | Level | What | Examples |
  |---|---|---|
  | ERROR | about to exit, or an operation an operator must act on failed | `serve failed`, public-endpoint 5xx |
  | WARN | recoverable: being retried, Nacked, or skipped | lost broker connection, store write failed (batch Nacked), malformed row dropped, auth failure (with reason) |
  | INFO | lifecycle and periodic summaries | listening / consuming partitions `[0 3 6 9]` with `shard_index`/`shard_count`/`batch_size`; WAL replay and compaction; broker draining/drained; `shutdown complete`; public API requests |
  | DEBUG | per-row / per-message / per-internal-request | streamer `published` (key, partition, offset); collector `consumed` (offset, key, bytes) and `stored batch`; API `ingested`, probe requests, `authenticated` (sub) |

- **Request log levels by route** (`internal/apiserver/middleware.go`):
  - Ingest and probes log at DEBUG on success.
  - 401/404 are routine client outcomes and stay at INFO.
  - Other 4xx are WARN and 5xx are ERROR.
  - A `/healthz` 503 is INFO, not ERROR, because it is the *expected* response during a graceful drain. The live minikube test first showed it at ERROR, which was then fixed.
- **Time-based progress** (`logging.StartProgress`, `--progress-interval`, default 30s) on the streamer, collector and broker. Each line carries counters and a rate, for example `collector progress processed=… malformed=… write_errors=… batches=… rate_per_s=…`. The broker's line is a queue summary: `buffered, capacity, published, delivered, acked, nacked, dropped, publish_rate_per_s`. Log volume is bounded at any throughput.
- DEBUG call sites in hot loops are guarded by `log.Enabled(ctx, slog.LevelDebug)`, so INFO-level production builds pay nothing for them, not even argument boxing.
- **Prometheus `/metrics`**, in stdlib-only text exposition format (`internal/metrics`). It started on the broker, on the existing `--health-addr` port; the production pass added it to every component. The broker's queue series:

  ```
  gpu_telemetry_mq_buffered_messages{topic,partition}
  gpu_telemetry_mq_inflight_messages{topic,partition}
  gpu_telemetry_mq_capacity_messages{topic,partition}
  gpu_telemetry_mq_{published,delivered,acked,nacked,redelivered,dropped}_total{topic,partition}
  ```

  `buffered` is the queue-depth signal for alerting and autoscaling (section 7). `Stats` gained `Published`, which is exact because offsets are gapless (section 7). `dropped_total` stays at 0, since the queue never drops a message; it is kept so existing dashboards don't break. The full list for every component is in [PRODUCTION.md](PRODUCTION.md) "Observability".

### Verified

- `internal/logging` tests check that DEBUG lines are filtered at INFO and that progress lines stop on `Stop`. `TestRequestLogLevel` pins the route-to-level table.
- **Local run:** streamer at `info` streaming 20 rows/s wrote 3 lines in 4.5s. The collector and API at `debug` wrote 138 DEBUG lines each, one per message.
- **Live on minikube:** at INFO the API wrote 3 lines in 50s of steady ingest. Before this change that would have been one line per row.

---

## 2. Graceful shutdown

### Audit findings (bugs, not just gaps)

1. **`cmd/api` exited before it finished shutting down.** `main` ran `Shutdown` in a goroutine and returned as soon as `ListenAndServe` returned `http.ErrServerClosed`. `ListenAndServe` returns that the moment `Shutdown` *starts*, so the process could exit while requests (including collector ingest) were still in flight. The `closer.Close()` that fsyncs and closes the WAL, and stops the compaction ticker, was reached only by luck.
2. **The collector could lose a message on SIGTERM.** It called `consumer.Next(ctx)` with the signal context. Cancelling an in-flight long-poll abandons it on the client, but the broker keeps polling on the call's behalf and dequeues the next message into a reply nobody reads. That message was then counted as delivered and gone for good, because the queue had no in-flight tracking at the time. It has one now; see the failure-mode table below. `TestCancelledFetchLosesMessageButDeadlineFetchDoesNot` reproduces this deterministically.
3. **A deadline race had the same effect.** `RemoteConsumer.Next` asked the broker to poll for exactly the time left on the client's deadline. Both timers expired together, so a message dequeued in the last moment hit the same lost-reply path. `Next` also computed the timeout once, outside its retry loop, so later polls asked for more time than was left.
4. **The broker dropped its buffers on every restart.** SIGTERM closed the listener and every connection immediately, so up to `partitions × bufferSize` buffered messages were lost on every broker restart or rollout.
5. **No grace-period alignment.** The chart didn't set `terminationGracePeriodSeconds` anywhere, and nothing tied it to any shutdown timeout.
6. **`healthz.Close` could hang forever.** It used `Shutdown(context.Background())`, so one stuck probe or `/stats` connection could block process exit until SIGKILL. The health server also had no `ReadHeaderTimeout`.
7. **Pod deletion broke the single-writer WAL (found live).** When an api pod is deleted or evicted (`kubectl delete pod`, a node drain), its ReplicaSet creates the replacement *immediately*; `strategy: Recreate` only applies to rollouts. ReadWriteOnce is per node, so on one node both pods mounted the PVC. The new pod replayed and *compacted* the WAL (an atomic rename) at 07:35:07 while the old one was still draining until 07:35:12. Anything the old process appended after the rename went to an unlinked inode and was lost. The window existed before; the drain delay made it 5s wide.

### What changed

| Component | On SIGTERM now | Bound | Chart |
|---|---|---|---|
| **api** (`cmd/api serve`) | (1) `/healthz` → 503 "draining" (`apiserver.WithReadiness`) while the listener keeps serving; (2) wait `--drain-delay` for the endpoints controller and kube-proxy (and Envoy) to stop routing here; (3) `srv.Shutdown`, which waits for in-flight requests up to `--shutdown-timeout`, then force-close; (4) only then `closer.Close()`, which stops the compaction goroutine, fsyncs and closes the WAL, and releases the WAL lock; (5) `main` returns only after all four steps. A second signal kills immediately. | `drainDelaySeconds` 5 + `shutdownTimeoutSeconds` 15 < `terminationGracePeriodSeconds` 30, **enforced at render time** | `api.*Seconds` |
| **api WAL** | `store.NewPersistentStore` takes an exclusive `flock` on `<wal>.lock` *before* replay and holds it for the store's life. A successor waits, logging "waiting for another process to release the wal lock", until its predecessor exits (the kernel releases a flock even on crash), then replays everything the predecessor wrote. | `store.WALLockTimeout` 2m | n/a |
| **broker** (`--role=broker`) | Readiness off; `StartDraining()` makes `Publish`/`PublishBatch` return `ErrDraining`, while Fetch/Ack/Nack keep working; `WaitDrained` until no partition has a pending message (ready *or* in flight), or `--drain-timeout`; then close. Logs `broker draining pending=N`, then `broker drained`, or a WARN `drain timed out` with the remaining count. In HA mode a stopping leader then releases its Lease, so the standby takes over at once with whatever remains. | `drainTimeoutSeconds` 15 < grace 30, enforced | `broker.drainTimeoutSeconds` |
| **collector** | Fetches run under `context.WithoutCancel(ctx)` with a 1s deadline (the `internal/collector` package's `FetchWindow` variable), never a cancelled context, and the broker polls for `deadline − 250ms` (`fetchReplyGrace`), so it always answers while the client still listens. A batch already fetched is always written and Acked, or Nacked, under fresh bounded contexts (5s write, 2s ack) before `Run` returns. `ctx` is checked only between batches. | ~1s idle, ≤ ~8s mid-batch; grace 30 | `collector.terminationGracePeriodSeconds` |
| **streamer** | Stops within one `--interval`. While the broker is draining, `IsDraining` rows are counted (`dropped_while_broker_draining`) and dropped with a single INFO line rather than a WARN per row; the CSV is replayed anyway. | grace 15 | `streamer.terminationGracePeriodSeconds` |
| **health server** | `Close` is bounded (2s, then force-close); `ReadHeaderTimeout` 5s. | 2s | n/a |
| **Envoy sidecar** | Native `preStop: sleep` (Kubernetes ≥ 1.30) keeps the proxy up through the api's drain window. Without it, Envoy exits on SIGTERM at the same instant as the api and cuts off requests the api is still draining. | `preStopSleepSeconds` 20 < grace, enforced | `api.envoy.preStopSleepSeconds` |

**Ack/Nack on shutdown:** the in-flight batch is finished, never abandoned. **Ticker and goroutine teardown:**
- `StartSelfBeat` is joined by `healthz.Close`.
- The periodic WAL compaction goroutine is stopped and joined by the api's closer, which `serve` now actually waits for.
- `logging.Progress` goroutines are stopped and joined on every exit path.

### Verified

- **Unit tests:**
  - `TestServeDrainsInFlightRequestsBeforeClosingStore`: readiness flips first; a new request during the drain delay is still served; the in-flight request completes; the store is closed only after it.
  - `TestServeClosesWALOnShutdown`: everything ingested before SIGTERM is replayable afterwards.
  - `TestPartitionConsumerFinishesInFlightBatchOnShutdown`: SIGTERM mid-write waits for the write and acks.
  - `TestPartitionConsumerStopsPromptlyWhenIdle`: stops within `FetchWindow`.
  - `TestDrainingRejectsPublishesAndWaitDrained`.
  - `TestCancelledFetchLosesMessageButDeadlineFetchDoesNot`.
  - `TestPollTimeoutLeavesReplyGrace`.
  - `TestSecondStoreWaitsForFirstToClose`: the overlap seen live; the successor replays all 15 entries, including 5 written while it waited.
- **Live on minikube** (Kubernetes v1.34):
  - Deleting the broker pod logged `broker draining` → `broker drained` → `broker shutting down` with published 183 = acked 183, dropped 0. Streamers and collectors reconnected on their own.
  - Deleting the api pod logged `/healthz` 503 for the 5s drain, then `shutdown complete`. The pod was gone after 6s, and the replacement `replayed wal entries=183`.
  - The pod-deletion overlap (finding 7) was observed in this run. The flock fix was written afterwards.
  - **The flock fix, re-verified live:**
    - I deleted the api pod under traffic at 3/3 shards. At t+3s the replacement was running while the old pod was still `Terminating`, and it logged `waiting for another process to release the wal lock`. It replayed only after the old pod exited, and was ready at t+22s.
    - I then stopped every producer and let the queue drain. The store's `total_samples` then equalled the broker's `acked_total`: 51,687 = 51,687, with 0 dropped.
    - The same check after two earlier api-pod deletions gave 50,887 = 50,887 and 51,525 = 51,525.
    - At 10/10 shards the overlap couldn't happen on the single node: the replacement sat in `FailedScheduling: Insufficient cpu` until the old pod released its CPU request. That's why the lock was exercised at 3/3.

### Failure modes: what the code does today vs. what is only recommended

| Event | Implemented behavior | Covered by |
|---|---|---|
| Collector gets SIGTERM mid-batch | Finishes the write, then Acks the batch (or Nacks it so the broker redelivers). Nothing is lost. | `TestPartitionConsumerFinishesInFlightBatchOnShutdown` |
| Broker connection dies mid-batch; store write succeeds | Entries are stored, but the Ack is lost. The broker still holds the batch in flight, so it redelivers it after the visibility timeout, and the store's `(uuid, metric, timestamp)` dedup absorbs the duplicate. | `TestCrashedConsumerBatchIsRedelivered` (redelivery); store dedup tests |
| Broker connection dies mid-batch; store write fails | The Nack can't reach the broker. The collector retries the write locally (`LocalWriteRetries` = 3, with backoff), which covers a crashed non-HA broker that has lost its copy. If every retry fails, it counts the entries as `unconfirmed` and logs a WARN. They aren't lost: the broker still holds the batch in flight and redelivers it after the visibility timeout. They are lost only if the broker crashed too, in the default single-broker install. (This counter was originally `lost`, logged at ERROR and alerted as critical, from before redelivery existed, when the collector really did hold the only copy.) | `TestBatchSurvivesConnectionLossWhenStoreRecovers`, `TestUnstorableBatchIsCountedWhenEverythingFails`, `TestUnconfirmedBatchIsRedeliveredWhileTheBrokerLives` |
| Collector **crashes** (SIGKILL, OOM) mid-batch | **Redelivered** (implemented in the production pass). The broker tracks delivered-but-unacked messages and redelivers them after `--visibility-timeout` (30 s), or immediately when a consumer-group member's lease expires. Before this, the batch was lost. | `TestCrashedConsumerBatchIsRedelivered`, `TestExpiredMemberIsReassignedAndItsBatchRedelivered`; live `kill -9` of a collector (2 messages redelivered, published = acked = stored) |
| Broker crashes | Default install: everything buffered is lost (single in-memory broker). With `broker.ha.enabled`, the standby, which received every publish before it was acknowledged, takes over with every unacknowledged message. | `TestFailoverKeepsEveryUnackedMessage`; CI e2e (leader kill under load, no-loss check) |
| api crashes mid-append | A torn final WAL line is skipped on replay, and the post-replay compaction removes it before any new append. | `TestTornTailIsCompactedAwayBeforeNewAppends` |
| WAL write fails part-way (e.g. a full PVC) | The file is truncated back to its pre-write size, so no torn record is left for the next append to be glued onto. The write error is returned; the collector Nacks and retries. | code path only; a partial write isn't reproducible in a unit test |
| Corrupt or over-long WAL lines | Skipped, counted and logged at WARN; every valid line around them still replays. Before this audit, a line over 1 MiB made replay fail, so the api could never start again. | `TestReplaySkipsCorruptionWithoutFailingStartup` |
| api pod replaced while the old one drains | The successor waits on the WAL flock, then replays everything. | `TestSecondStoreWaitsForFirstToClose`, live minikube run |
| api restarts with a large WAL | A `startupProbe` (10 min budget) holds off liveness until replay finishes. Before this, the liveness probe killed the pod mid-replay (nothing listens until replay is done), so it could never start again. | live minikube run (reproduced on the old chart; fixed chart replayed 740k entries and became ready) |
| api memory as retention fills | Memory limit 1536 Mi (was 512 Mi), with `GOMEMLIMIT` set from it. Under the old chart the pod was `OOMKilled` inside its own cgroup at ~522 MB RSS and crash-looped on every replay. | live minikube run; kernel log |

**Implemented since this analysis was first written:**
- Broker in-flight tracking (visibility timeout).
- Consumer groups.
- Broker leader/standby replication.
- api leader/standby replication.

docs/PRODUCTION.md lists their limits: synchronous only to *in-sync* standbys, and a Lease rather than a quorum.

**Still only recommended:**
- `ReadWriteOncePod` on CSI storage.
- A replicated log with a quorum (Kafka/Raft-class) instead of leader/standby, if losing the writes of a lagging-standby window is unacceptable.

**Recommended on a CSI storage class:** also set the PVC's access mode to `ReadWriteOncePod` (GA in Kubernetes 1.29). The scheduler then refuses to start the second pod at all, which is defence in depth on top of the flock. minikube's hostpath provisioner isn't CSI, so the chart keeps `ReadWriteOnce` by default.

---

## 3. Blue/green deployment and the Envoy sidecar

### Invariants that constrain any pattern here

- **The api's WAL has exactly one writer.** One RWO PVC per api, now also flock-guarded. Two api processes must never share a WAL.
- **Each broker owns its own in-flight messages.** Two independent brokers can't be one queue. An HA leader/standby pair is still one queue: only the leader serves.
- **In static mode, shard indices are fixed.** Each streamer/collector Deployment's `--shard-index` is baked in at render time, so two copies of "shard 2" consuming the same broker would split that shard's partitions between them unpredictably. Group mode removes this constraint, but two slots still need separate brokers, by the previous invariant.

The consequence: a blue/green slot must be a **complete, independent pipeline**, not a second copy of the api behind a shared broker or PVC. Rolling updates within one slot work as follows:
- the single api and the single broker use `Recreate`;
- with HA, the broker rolls one pod at a time and the api StatefulSet rolls its replicas in order;
- the stateless shards roll normally.

### Implemented (opt-in): slot releases plus a router release

```sh
helm install gpu-blue   deployments/helm/gpu-telemetry --set blueGreen.slot=blue
helm install gpu-green  deployments/helm/gpu-telemetry --set blueGreen.slot=green   # e.g. new image tag
helm install gpu-router deployments/helm/gpu-telemetry --set blueGreen.routerOnly=true --set blueGreen.router.activeSlot=blue
# cut over (and roll back) atomically:
helm upgrade gpu-router deployments/helm/gpu-telemetry --reset-then-reuse-values --set blueGreen.router.activeSlot=green
```

- **`blueGreen.slot`** labels every pod `app.kubernetes.io/slot`. It is a pod-template label only, never part of a selector, because selectors are immutable and the per-release Services already select by `app.kubernetes.io/instance`.
- **`blueGreen.routerOnly`** renders only `templates/router-service.yaml`: a stable Service (`gpu-telemetry-active`) that selects `name=gpu-telemetry, component=api, slot=<activeSlot>`.
  - The router is its **own** release on purpose. If it lived in the blue release, uninstalling blue after a cutover would delete the router and cause an outage.
  - Cutover is a selector change. kube-proxy swaps endpoints, and connections already open to the old slot finish normally (the api's drain logic handles them when that slot is later removed).
- **Every per-slot object stays per-slot:** release-prefixed names, PVC, ConfigMap, NetworkPolicies (selectors include `instance`), PDBs.
- **New render-time checks:** `slot` must be `""`, `blue` or `green`; `activeSlot` must be `blue` or `green`.
- **Verified live:** router endpoints went `blue api pod` → `green api pod` → back to blue after rollback. Each switch was one `helm upgrade`; a curl through the router after the switch was answered by green.

**Caveats** (the honest part):

- **History.** Green's api starts with its own empty WAL; in the live test, green served its own 14 GPUs, not blue's history. Options:
  - Accept the gap, since telemetry is time-windowed and green fills its own window.
  - Start green from a copy of blue's volume: `api.persistence.dataSource` passes through a CSI clone or `VolumeSnapshot` of blue's PVC. The copy is crash-consistent, which WAL replay already tolerates by skipping a truncated last line. It needs a CSI driver with clone/snapshot support.
  - Proper fix: a shared time-series backend behind `store.Store` (see "Known limitations" in the README). That is the only way both slots can see one history.
- **Sources.** Both slots' streamers stream at once; here they are simulators, so that's harmless. Real DCGM exporters push to one endpoint, so in production the *producer* side would point at the router (or both brokers) rather than each slot replaying its own CSV.
- **Cost.** Blue/green doubles the footprint during the overlap: two brokers and two sets of shards.

### Implemented (opt-in): Envoy sidecar (`api.envoy.enabled`)

A static-config Envoy container in the api pod (`templates/envoy-configmap.yaml`), with no control plane, so it works on any cluster:

- **Edge port** (Service port `edge`, default 8443):
  - TLS, or **mTLS** with `tls.requireClientCert` (client certs validated against the Secret's `ca.crt`, subject in access logs), minimum TLSv1.2.
  - `routeTimeout`, plus `retries` × `perTryTimeout` on `connect-failure,reset,refused-stream,5xx`. That is safe because the public API is GET-only.
  - Circuit breakers.
  - `request_headers_timeout` and idle timeouts.
  - JSON access logs on stdout (method, path, status, flags, duration, upstream time, retry attempts, client, request id).
- **`/internal/*` returns 403 at the edge.** The unauthenticated ingest endpoint can never be reached through the proxy. `normalize_path`, `merge_slashes` and rejecting escaped slashes close the obvious bypasses; live, `/api/../internal/…`, `//internal/…` and `/%69nternal/…` all returned 403.
- **Collectors keep using the plain app port** inside the cluster (Service port `http`).
- **The admin interface** listens on `127.0.0.1` only.
- **Pod rolls when the config changes** (`checksum/envoy`). Readiness is a TCP check, because with mTLS the kubelet has no client certificate.
- **Verified:**
  - Both generated configs (plain, and TLS+mTLS) pass `envoy --mode validate` (v1.31.2).
  - Live on minikube: 2/2 containers Running under the restricted security context; a GET through `edge` returned 200; the `/internal/*` variants above returned 403; JSON access-log lines appeared.

**Where a sidecar does *not* fit here.**
- **The broker's `net/rpc` stream.** Envoy's `tcp_proxy` could add mTLS to the broker connections, but it can't do request-level retries or timeouts on a custom binary protocol. Retrying a raw `Publish` would duplicate messages.
- **Egress from collectors to the api.** That would need a sidecar per collector pod, which a mesh does better.

mTLS on *every* internal hop no longer needs a sidecar: the production pass added it in-app (`tls.enabled`, `internal/tlsutil`), covering streamer and collector to broker, standby to leader, and collector to api. A mesh (Istio or Linkerd) remains the alternative where the platform already runs one. The Envoy sidecar's job is the one externally exposed hop.

---

## 4. Security and OAuth 2.0 / OIDC

### Posture before this pass (reviewed)

| Control | Status |
|---|---|
| Images | distroless `nonroot` (65532), static binaries, no shell ✔ |
| Pod/container securityContext | **only `fsGroup`**: no `runAsNonRoot`, seccomp, dropped capabilities or read-only root FS ✘ |
| Public reads | optional `X-API-Key`, constant-time compare ✔ |
| Internal ingest `/internal/v1/telemetry` | unauthenticated by design; README *recommended* a NetworkPolicy, but none existed ✘ |
| Request limits | `http.MaxBytesReader` (1 MiB); server `ReadHeaderTimeout`/`ReadTimeout`/`WriteTimeout`/`IdleTimeout` ✔ (health server had no header timeout ✘) |
| TLS | none in-app; recommended at the ingress/mesh layer |
| User identity | none: one shared key, no per-user identity, expiry or revocation ✘ |

### What changed

- **Restricted Pod Security Standard by default** (`podSecurityContext`, `containerSecurityContext` in values), on every pod:
  - Pod: `runAsNonRoot: true`, `runAsUser/runAsGroup: 65532`, `seccompProfile: RuntimeDefault`.
  - Container: `allowPrivilegeEscalation: false`, `readOnlyRootFilesystem: true`, `capabilities.drop: [ALL]`.
  - `fsGroup: 65532` added only when the PVC is mounted.
  - Verified live: all 8 pods, plus the Envoy sidecar, Running under it, with the WAL writable on the PVC.
- **OAuth 2.0 / OIDC bearer tokens**: `internal/oidc`, stdlib-only, wired by `cmd/api --oidc-issuer/--oidc-audience/--oidc-jwks-url/--oidc-required-scopes` and chart `api.oidc.*`. Validation order:
  1. **Structure and size:** at most 16 KiB, three segments.
  2. **Algorithm allow-list:** RS256/384/512, PS256, ES256/384 only. `none` and every `HS*` are rejected unconditionally, so the classic algorithm-confusion attack (an HS256 token "signed" with the provider's RSA public key) is impossible. Tested explicitly.
  3. **Key:** looked up by `kid` in the JWKS, which is discovered from `issuer/.well-known/openid-configuration` (the discovered `issuer` must match) or set explicitly. The key's `kty`/`alg` must fit the token's `alg`. RSA keys must be ≥ 2048 bits. EC points are validated on-curve. JWS ECDSA signatures are parsed as fixed-width `r||s`, not ASN.1.
  4. **Signature.**
  5. **Claims, only after the signature checks out:** exact `iss`; `aud` (string or array) must contain the configured audience, without which a token minted for another app at the same IdP would be accepted; `exp` required; `nbf`/`iat` not in the future, with 60s leeway; optional required scopes (`scope` string or `scp` array).
  6. **JWKS caching and rotation:**
     - An unknown `kid` triggers one refetch, rate-limited to every 30s, so random `kid`s can't turn the API into an amplifier against the IdP.
     - Keys are refetched after 1h regardless, so retired keys stop being trusted.
     - A known key keeps working through an IdP outage.
     - Keys are fetched **lazily**, so the api starts, and serves probes and API-key clients, even while the IdP is unreachable.
- **Combining credentials** (`requireAuth`):
  - With API key and OIDC both configured, either credential is accepted. That lets clients migrate from a shared key without a flag day.
  - A *presented but invalid* credential is rejected outright and never falls through to the other one.
  - Failures return 401 with an RFC 6750 `WWW-Authenticate: Bearer realm=…, error="invalid_token"` challenge. The reason is logged at WARN, but the response body stays generic so it can't be used as a validation oracle.
  - Validated claims are available to handlers via `apiserver.ClaimsFrom(ctx)`.
- **Internal ingest is fenced by NetworkPolicy, and authenticated by mTLS when `tls.enabled`.** With TLS on, ingest requires a client certificate signed by the internal CA (`WithIngestClientCert`); without one it returns 401. `networkPolicy.enabled` adds ingress-only policies:
  - Broker MQ port: only this release's streamer and collector pods, and the other broker.
  - API app port, which also serves ingest: only this release's collectors and the other api replicas, plus `networkPolicy.apiClients` (or same-namespace pods) when Envoy is off. With Envoy on, public clients get only the `edge` port, which also 403s `/internal/*` at L7.
  - API replication port: api replicas only.
  - Health/metrics ports stay open for probes and scraping.
  - Egress is untouched, so the api can reach the IdP's JWKS endpoint.
  - Enforcement depends on the CNI. minikube's default CNI doesn't enforce NetworkPolicy, so the first live run only showed the policies install. CI now runs on kind with Calico and checks enforcement: a pod outside the release can't reach the broker port or the api replication port, ingest without a client certificate gets 401, and plaintext is refused (`scripts/e2e-k8s.sh`).
- **Why mTLS rather than tokens for ingest?** Collector-to-API is service-to-service inside one trust domain. The strong options there are mTLS identity (a mesh, or an Envoy sidecar on collectors) or Kubernetes projected ServiceAccount tokens validated with `TokenReview`. Both add per-request cost on the hottest path. The OIDC verifier *could* validate ServiceAccount tokens, since the cluster's issuer publishes a JWKS, but distributing user-facing OIDC configuration to every collector would conflate two trust boundaries. mTLS gives a service identity at handshake cost only, with no per-request check, so that is what was built.
- **Body limit:** raised to 4 MiB for batch ingest, still bounded, with at most `store.MaxIngestBatch` (1000) entries per request (413 beyond that).

### Verified

- **`internal/oidc` tests (86% coverage), against an in-process fake IdP:**
  - RS256/PS256/RS512/ES256 accepted; discovery and JWKS fetched once and cached.
  - Rejected: garbage, oversized, `alg: none`, HS256 confusion, tampered payload, wrong key with a known `kid`, RS256 against an EC `kid`, wrong or missing `iss`/`aud`, expired, missing `exp`, future `nbf`/`iat`, missing scope.
  - Leeway, `aud`/`scp` arrays.
  - Rotation: an unknown `kid` is refused inside the refresh interval, then accepted after it, and the retired key is then refused.
  - IdP down gives `ErrKeysUnavail`; an explicit JWKS URL skips discovery; config validation.
- **`internal/apiserver` tests:** bearer-only, key-or-bearer (a bad key never falls through to a good token), the challenge header, no reason leaked in the body, ingest and probes unauthenticated.
- **End to end:**
  - **Local:** real binaries against a fake OIDC provider serving discovery and JWKS.
  - **On minikube:** the same provider as an in-cluster pod, with the chart's `api.auth` and `api.oidc` both enabled. In both:
    - A valid RS256 token returned 200, and so did the API key.
    - Expired, wrong-audience, missing-scope and tampered tokens all returned 401.
    - A bad key alongside a valid token returned 401.
    - The `WWW-Authenticate` challenge was present, and each failure reason was logged at WARN.
    - Collectors kept ingesting with no credential.
- **Envoy TLS + mTLS on minikube**, with a throwaway CA:
  - A valid client certificate plus API key returned 200; without the key, 401; `/internal/*` returned 403.
  - No client certificate, a self-signed "rogue" certificate, plaintext, and TLS 1.1 were all refused at the handshake.
  - The access log recorded `client_cert_subject: CN=e2e-client`.

---

## 5. gRPC vs `net/rpc` vs JSON/HTTP

Measured per-hop costs (loopback, so pure software overhead with no network latency):

| Hop | Today | Per message, unbatched | Batched (this pass) |
|---|---|---|---|
| streamer → broker | `net/rpc`+gob `Publish` | **102 µs** (9.8k msg/s per connection; 21k/s with 8 goroutines pipelining one connection) | `PublishBatch` ×100: 2.0 µs → **502k msg/s**; ×1000: 548k msg/s |
| broker → collector | `net/rpc` `Fetch` + `Ack` | **201 µs** (5.0k msg/s per partition consumer) | `FetchBatch`+`AckBatch` ×100: 2.6 µs → **385k msg/s** |
| collector → api | JSON/HTTP POST, keep-alive | **111 µs** (9.0k entries/s per connection) | JSON array ×100: 2.8 µs → **356k entries/s** |
| api handler alone | JSON decode + store | 2.2 µs | 0.8 µs per entry → 1.24M entries/s per core |

**What the numbers say.** The per-call round trip, not the encoding, was the bottleneck: roughly 50–100 µs of syscalls, scheduling and framing on loopback. On a real pod network it is 200–500 µs. gob and JSON *encoding* cost about 0.5–1 µs per message. CPU profiling of `cmd/loadgen` agrees: 55% of samples in `syscall` and only about 5% in `putLocked` plus JSON combined. **Batching removed about 98% of the cost on every hop without changing the transport**, which reframes the gRPC question.

**Where gRPC would genuinely help:**

1. **Broker streaming.** A bidirectional `Subscribe` stream (the broker pushes batches, the consumer sends acks on the same stream) removes the remaining request/response long-poll entirely, and with it the lost-reply hazard of section 2: no reply can be orphaned, because delivery and ack share one flow-controlled stream. HTTP/2 flow control would also give real per-consumer backpressure, which `net/rpc` doesn't have.
2. **Deadlines and cancellation propagate to the server.** With `net/rpc`, a client-side cancel doesn't reach the server; this is exactly why section 2 needed `fetchReplyGrace` and `WithoutCancel`. gRPC deadlines cancel the server handler.
3. **A typed, versioned, cross-language contract.** gob is Go-only and its schema is implicit. A real DCGM exporter (C++/Python) or a non-Go consumer can't speak it, and protobuf can. That matters the moment producers aren't this repo's streamer.
4. **Ecosystem:** TLS/mTLS, health checking (`grpc.health.v1`), interceptors for auth and tracing, Envoy's gRPC-aware routing and retries, and load balancing.

**Where it wouldn't help, or would cost more than it saves:**

- **The public REST API.** It's read-only, consumed by `curl`/dashboards/browsers, and documented with OpenAPI (`make openapi`). JSON/HTTP is the right contract. gRPC-gateway or Connect could serve both, but that's a dependency for a problem nobody has.
- **Collector → API ingest throughput.** At 356k entries/s per connection batched, JSON isn't the bottleneck; the api's single store lock and the fsync are (section 6). Switching to protobuf would cut encode CPU by maybe 3–5×, a few percent of end-to-end time.
- **The stdlib-only constraint.** gRPC means `google.golang.org/grpc` and `protobuf`, plus `protoc` codegen in the build: the first dependencies this `go.mod` would ever have. That's a deliberate, visible cost, and worth paying only together with point 3 (non-Go producers) or point 1 (streaming).

**Recommendation.**
- Keep JSON/HTTP for the public API, and for ingest.
- If the broker is kept rather than replaced by Kafka/NATS (see section 6), the first gRPC candidate is the broker's consume path, as a streaming `Subscribe` with in-stream acks, followed by producers once non-Go producers exist.
- Don't rewrite everything: batching (done) captured the big win cheaply.

---

## 6. 2 GB ingestion, 1 million/s and 10 million/s, and "processed in nanoseconds"

### Repeatable harness

- **Micro-benchmarks:** `make bench` (`go test -run '^$' -bench . -benchmem ./internal/...`). These cover the mq (in-process and RPC, single and batched), telemetry encode/decode, the store (in-order and out-of-order puts, batch puts, WAL single and batched), the api handler, and the HTTP writer over loopback.
- **End-to-end:** `make loadtest` / `go run ./cmd/loadgen` runs the **real** broker, the **production collector consume loop** (`internal/collector`, extracted from `cmd/collector` for exactly this reason), the real `HTTPWriter`, and the real ingest handler and store, over loopback TCP. It reports publish and end-to-end msgs/s, MB/s, heap, allocations and GCs, as text plus one JSON line for scripts. Useful flags:
  - `--bytes=2GB`, `--messages`, `--duration`, `--rate` (target msgs/s)
  - `--producers`, `--publish-batch`, `--collectors`, `--partitions`, `--batch-size`, `--gpus`, `--wal`
  - `--cpuprofile`, `--memprofile`
  - `--mode=publish --broker-addr=…` measures a deployed broker through `kubectl port-forward`.
  - `cmd/loadgen`'s own test runs a 5k-message pipeline (memory and WAL) and asserts exactly-once storage, so the harness can't rot.

### Measured end to end (single process, loopback)

| Scenario | End-to-end throughput |
|---|---|
| Original path: per-message publish, fetch, ack, POST; memory store | **6,270 msg/s** |
| Original path + WAL (fsync per entry) | **213 msg/s** |
| Batched (publish ×100, collector ×500), memory | **652k msg/s** (1M messages in 1.54 s) |
| Batched, memory, publish ×1000 | **860k msg/s** |
| Batched + WAL (fsync per ingest batch) | **72k msg/s** |
| **2 GB**: 12.95M rows, 2,048 MB of CSV, memory store | **654k msg/s, 103.5 MB/s, 19.8 s**; heap 642 MB (bounded by retention) |
| **2 GB with WAL**: 12.95M rows, fsync per ingest batch | **98.6k msg/s, 131 s**; 3.39 GB WAL (about 1.66 bytes per CSV byte); heap 810 MB |
| Restart on that 3.4 GB WAL (`cmd/api --wal-path`) | ready after **24.5 s** (all 12.95M entries replayed); peak RSS 1.77 GB; post-replay compaction shrank the file to **398 MB** (the 1.52M retained entries) |
| Target `--rate=1000000` for 10 s | **655k msg/s**: saturated |
| Target `--rate=100000` for 10 s | 99.9k msg/s: met exactly |

Scaling the collector count from 1 to 10 in-process changed nothing: 646k → 658k. Two reasons:

- Everything shares 12 cores.
- The ceiling is the single broker and single api process. The api's `MemoryStore` takes one global mutex per batch, and the broker has one `net/rpc` server.

Batch sizes were what mattered: collector batch 1 / 10 / 100 / 500 gave 8.3k / 72k / 389k / 651k msg/s, and publish batch 1 / 10 / 100 / 1000 gave 11k / 100k / 650k / 860k.

**Efficiency fixes found by profiling:**

- **CSV encode/decode garbage.** `encoding/csv` allocates a 4 KiB buffer per `Writer`/`Reader`, and `Row.Encode`/`DecodeRow` built a new one for every message. Now pooled, with a reused reader proven empty via `InputOffset` and errors re-parsed fresh so messages are byte-identical:
  - Encode: 668 → 346 ns and 4,368 → 224 B per row.
  - Decode: 930 → 271 ns and 5,864 → 208 B per row.
- **Ingest body read:** pre-sized from `Content-Length`. `io.ReadAll`'s doubling had been 13% of all bytes allocated.
- **HTTP connection churn.** `HTTPWriter` used `http.DefaultTransport`, which keeps 2 idle connections per host, while a collector runs one goroutine per partition (up to 10). Every request past the second opened a new TCP connection. It's now 32 idle per host.
- **Store-failure retry storm.** The collector Nacked and refetched immediately when the API was down: about 57k retries in 10 s, a "Known limitation". It now backs off exponentially from 100 ms to 5 s, resetting on success (`TestPartitionConsumerBacksOffAndRedeliversOnWriteFailure`).

### "Processed in nanoseconds": what actually takes nanoseconds

| Operation | Measured |
|---|---|
| `atomic.Int64.Add` (counters) | **4 ns** |
| uncontended `sync.Mutex` lock+unlock | **8 ns** |
| FNV-1a partition hash of `host/gpu` | **9 ns** |
| `store.ParseEntry` (validate + parse float/time, 0 allocs) | **70 ns** |
| `MemoryStore.Put`, in order | **140 ns** (7.1M entries/s inside the lock with `PutBatch`) |
| in-process publish → consume → ack, with in-flight tracking | **~600 ns** (317 ns on the earlier channel-based queue, which had no in-flight tracking) |
| CSV encode / decode a row (after pooling) | 346 / 271 ns |
| JSON-marshal an entry | 488 ns |
| `MemoryStore.Put`, out of order into a full 10k history | **17 µs** (O(n) slice shift) |
| `net/rpc` round trip, loopback | **~100 µs** |
| HTTP POST round trip, loopback, keep-alive | **~111 µs** |
| `fsync` (macOS `F_FULLFSYNC`) | **~4 ms** (Linux NVMe is typically 0.05–1 ms) |
| pod-to-pod network round trip | 0.1–0.5 ms (not measured here) |

So "processed in nanoseconds" is true only of the in-memory bookkeeping: counters, hashing, map and slice updates, and parsing. A message's *journey* is microseconds to milliseconds, dominated by round trips and fsync, each of which costs 100 to 10,000 times more than all the Go work done on the message. The design response is to amortize: batching at every hop, plus group commit for fsync. That gets the per-message *amortized* cost down to roughly 1–3 µs.

### Sizing formulas (from the measurements)

- **Broker memory** ≈ `partitions × bufferSize × ~300 B` (`Message` struct plus a ~165 B payload). The default 10 × 256 is under 1 MB. To absorb a `T`-second collector stall at rate `R`, `bufferSize ≥ R × T / partitions`. For example, 1M/s, 1 s, 20 partitions gives 50k per partition, about 300 MB, so raise `broker.resources.limits.memory` from 256 Mi accordingly.
- **API memory** ≈ `GPUs × maxSamplesPerGPU × ~400–500 B` per entry, including slice slack. Measured: 1.52M retained entries ≈ 600 MB heap.
  - Replay temporarily needs more: 1.77 GB peak RSS replaying a 3.4 GB, 12.95M-entry WAL, unthrottled and without `GOMEMLIMIT`.
  - The chart's former 512 Mi limit was below the default retention for the 152-GPU sample fleet, and was OOM-killed live. The chart now sets 1536 Mi plus `GOMEMLIMIT`.
  - Retention fills at `R / GPUs` samples per second per GPU, so at high rates memory is set by retention, not by rate.
- **WAL size** ≈ 262 B per entry, and it grows at `R × 262 B/s` between compactions. At 1M/s that is about **940 GB/hour**. The chart's 1 Gi PVC and 1 h compaction interval are sized for this demo (around 1 msg/s per shard), not for high rates, and would fill in about 4 s at 1M/s.
- **fsync budget:** throughput ≈ `batch × 1/fsync_latency`. On macOS: 500 / 4 ms ≈ 125k/s theoretical, 72k measured. On Linux NVMe at ~0.2 ms: about 2.5M/s theoretical, bounded by encoding long before then.
- **Partitions and consumers:** one batched partition consumer moved 385k msg/s on loopback. In a cluster, with 0.3 ms RTT and real CPU limits, plan on about 50–100k msg/s per partition consumer. Partitions cap consumer parallelism, so `partitions ≥ ceil(R / per-partition rate)`. In static mode collectors beyond `partitions` sit idle (`AssignPartitions`); in group mode the chart refuses to scale past `partitions`.

### 1 million msgs/s: what it would take with this architecture

- **Batching everywhere:** done. The streamer still publishes one row per `--interval` because it simulates an exporter; producers at this rate must use `PublishBatch` (as `loadgen` does).
- **20–40 partitions** at 50k msg/s each, so `pipeline.partitions: 32`. Collectors in group mode, scaled up to the partition count (the production overlay allows 16 on 32 partitions). Collector `batchSize` 500–1000.
- **One broker at about 1M/s** is at the edge of its measured single-process ceiling (650–860k with co-located load). Plan two broker processes, each owning half the partitions, which needs a partition→broker map in clients. This is the point where a real log (Kafka, Redpanda, NATS JetStream) becomes cheaper than extending this broker: replication, durable segments and consumer groups come with it.
- **API store at 1M/s is the real wall.**
  - The single `MemoryStore` mutex tops out around 7M puts/s in theory, but JSON decode plus HTTP per entry is about 3 µs of CPU, so roughly 3 cores just for ingest.
  - Retention memory: a fleet producing 1M samples/s is about 100k GPUs at 10 samples/s each, and 100k × 10k samples × 450 B = **450 GB**. That's impossible in one process, and it means the in-memory store design itself, not the transport, is what breaks at 1M/s.
  - Needed: a horizontally scalable TSDB behind `store.Store`, such as Prometheus remote-write into Mimir/VictoriaMetrics, or ClickHouse. Gorilla-style compression gets to about 1.4 B/sample, and downsampling handles long ranges.
- **Network:** 1M × 165 B ≈ 1.3 Gbit/s per hop uncompressed, and the CSV-with-labels payload is mostly repeated labels. Batch-level compression (zstd) or a binary schema would cut it 5–10×.

### 10 million msgs/s

This is a different system class, not a tuning exercise:

- **Data rate:** about 1.65 GB/s raw (13 Gbit/s) per hop before replication, about 140 TB/day.
- **Ingest:** a partitioned, replicated log (Kafka/Redpanda) with hundreds of partitions, for example 200 partitions at 50k/s each. Producers batch with compression, and consumer groups rebalance dynamically.
- **Consumers:** 50–200 instances, autoscaled on consumer lag (section 7).
- **Storage:** a distributed TSDB with sharding and replication. With compression at ~1.4 B/sample that is about 14 MB/s of durable writes after compression, which is very manageable, compared with about 2.6 GB/s if stored as this repo's JSON WAL.
- **Query API:** stateless replicas over the TSDB, scaled horizontally. `api.replicaCount` is no longer pinned to 1, because the store is external.
- **Edge aggregation:** pre-aggregation at the exporter (DCGM's own sampling interval, or per-node rollups) is usually the biggest win. Many fleets don't need every sample of every metric at full resolution.

The parts of this repo that survive at 10M/s:
- the `store.Store` interface seam;
- the batch-everywhere discipline;
- the collector's batch-Ack/Nack-with-backoff loop;
- the WAL group-commit idea;
- graceful drain.

The parts that don't:
- a leader/standby broker (now implemented), whose throughput is still one process's;
- the single-process in-memory store per api replica.

Static partition assignment is no longer a limit at this scale: consumer groups replace it.

### Other scale notes

- **The streamer loads the whole CSV into memory** (`telemetry.LoadCSV`), so a 2 GB CSV would need about 3.1 GB of heap per streamer. That figure is measured: 631 MB of heap for a 408 MB, 1M-row CSV of real-format rows, about 1.55× the file size, loaded in about 1 s. A streaming reader (re-opening and seeking on loop) is the fix if the input is ever that large. `loadgen` generates rows instead, which is why the 2 GB test didn't hit this.
- **`--max-samples-per-gpu` eviction** is O(1) amortized for in-order data (a reslice), but out-of-order inserts cost O(retained) each (17 µs at 10k). Timestamp-sorted ingestion per partition, covered in section 7, keeps the common case on the fast path.

---

## 7. Dynamic scaling and MQ FIFO ordering

### Static shards (the default), and why they can't be autoscaled

In `collector.mode: static`, each streamer and collector shard is its own single-replica Deployment, with `--shard-index=i --shard-count=N` rendered into its args by `helm template`:

- **Collectors:** `mq.AssignPartitions(P, i, N)` gives partition `p` to collector `p mod N`, computed locally, with no coordination and no broker-side membership.
- **Streamers:** `telemetry.Shard` gives host `h` to streamer `hash(h) mod N`.
- **Scaling changes `N`, and changing `N` reshuffles everything.** Every surviving shard's assignment changes, so all of them must restart with the new `--shard-count`. `helm upgrade` does exactly that, through a changed args hash; a live rebalance isn't possible.
- **An HPA can't drive it.** An HPA resizes `replicas` of *one* Deployment, but here there are N Deployments of 1 replica each, and the index is baked into each one. A StatefulSet with ordinal-derived indices would still need `N` in every pod, so scaling would still restart every pod.

Static mode stays the default because it is the exercise's model and needs nothing from the broker. Consumer groups are the dynamic alternative.

### Dynamic scaling: consumer groups (`collector.mode: group`)

Implemented in `internal/mq/groups.go` (broker side), `internal/collector/group.go` (collector side) and `templates/collector-group.yaml` (Deployment, HPA, KEDA `ScaledObject`).

1. **Membership.** A collector calls `JoinGroup` and heartbeats every third of its session timeout (`collector.sessionTimeout`, default 15 s).
   - When a member joins, leaves, or misses heartbeats for the session timeout, the broker bumps the group's *generation* and reassigns partitions round-robin over the sorted member IDs.
   - Collectors need no index, so they run as one Deployment with `replicas: N`.
2. **Fencing.** Every group fetch carries the member's generation and is refused unless that member owns the partition in the current generation. A replaced owner gets `ErrNotAssigned`, an expired one `ErrUnknownMember`. So two members can never consume one partition concurrently after a rebalance.
   - On revocation a collector finishes and acks its in-flight batch before moving on (`ErrRevoked`). This is the graceful-shutdown loop from section 2.
3. **Delivery safety.** Delivered messages are tracked in flight until acked.
   - An expired member's in-flight messages are redelivered immediately.
   - Any other unacked message is redelivered after the visibility timeout (`broker.visibilityTimeout`, default 30 s).
   - Before this, a consumer that *crashed* mid-batch lost that batch. Rebalancing makes that matter more, because consumers come and go more often.
4. **Autoscaling.** `collector.autoscaling` renders either an HPA on CPU (needs metrics-server), or a KEDA `ScaledObject` (`collector.autoscaling.keda`) using the Prometheus scaler on `sum(gpu_telemetry_mq_buffered_messages)` with a per-replica target.
   - The chart refuses `maxReplicas > pipeline.partitions`, since extra consumers would own nothing.
   - Partitions must therefore be over-provisioned up front. Changing the partition count re-hashes keys and breaks per-GPU ordering (below), so it's a planned operation, not an autoscaling one.

**The signal.** The broker's `/metrics` exports `gpu_telemetry_mq_buffered_messages{partition}`, and the rate of `published_total` is the producer rate.
- Scale up, or alert, when `sum(buffered) / sum(capacity)` stays above about 50%, or when backlog divided by consumption rate exceeds an SLO such as 5 s. The chart's PrometheusRule alerts at 80%.
- Scale down when the backlog has been about 0 for 10 minutes, with a stabilization window so it doesn't flap.
- A rate-based alternative: `desired = clamp(ceil(publish_rate / per_collector_capacity × 1.3), 1, partitions)`, using `rate(gpu_telemetry_mq_published_total[1m])`. It reacts *before* the backlog builds, which suits a known, steady producer population. In practice, combine both: rate for steady state, queue depth to catch stalls.

**Not built:**
- **Sticky assignment.** A rebalance can move more partitions than strictly necessary. Because each collector finishes its in-flight batch first, this costs a brief pause, not correctness.

**Streamers.** Scaling them doesn't fit. In production they *are* the DCGM exporters: with `streamer.source: dcgm` the chart runs one per GPU node as a DaemonSet, so their count is the node count, not a scaling decision. In CSV mode they're simulators sharded by host, and making them elastic would need hosts leased the way partitions are.

### Is FIFO ordering needed?

**What matters is per-GPU, per-metric ordering, not global ordering.** Telemetry consumers ask "this GPU's samples between t1 and t2". Interleaving between GPUs is irrelevant.

What the system guarantees:

1. **Per-key routing.** The streamer publishes with key `Hostname + "/" + GPUID`. `partitionFor` (FNV-1a mod P) sends every sample of a GPU to the same partition, so a GPU's samples are totally ordered within one partition.
2. **Per-partition FIFO for first delivery, with offsets that match delivery order.**
   - Originally, `publish` incremented the offset atomically and *then* did the channel send. Two concurrent publishers to one partition (streamers sharing a partition, or `PublishBatch` calls) could take offsets 5 and 6 and enqueue 6 before 5. Offsets then didn't match delivery order, breaking `Message.Offset`'s documented "per-partition sequence number" contract and any gap or duplicate detection built on it. A failed or abandoned publish also burned an offset.
   - The first fix serialized assign-and-enqueue with a per-partition 1-slot semaphore. The queue has since been rewritten as a mutex-guarded ready slice plus an in-flight map. The offset is assigned and the message appended under that one lock, so offsets are gapless and strictly match delivery order.
   - Tests: `TestOffsetsMatchDeliveryOrderUnderConcurrentPublishers` (16 publishers × 500, consumed offsets exactly 1..8000 in order) and `TestAbandonedPublishLeavesNoOffsetGap`.
   - Cost: an in-process publish → consume → ack, lock and in-flight bookkeeping included, measures about 600 ns (`BenchmarkInProcessPublishNext`). That is negligible next to a 100 µs RPC.
   - Batches preserve order. `nextBatch` takes from the front of the ready queue, `FetchBatch` returns slice order, and the collector writes a batch with one `PutBatch` in that order.
3. **One consumer per partition.** Static assignment guarantees it, and in group mode generation fencing does. There are no competing consumers reordering a partition.

Where order *can* break, and why that's acceptable:

- **Redeliveries go to the front of the queue, in offset order.** That applies to a Nack, an expired visibility timeout, or a released member. A retried message is therefore not overtaken by newer messages from the same partition that haven't been delivered yet.
  - **This changed.** The original channel-based queue requeued a Nack at the *tail*, behind newer messages, to avoid head-of-line blocking.
  - **Why front-of-queue is now the better trade.** A message is only nacked on a *transient* store failure, which affects every message equally: if the api is down, nothing on the partition can succeed anyway. Malformed rows, the only kind of poison message here, are acked and dropped, never nacked, so they can't loop. Retrying the oldest message first therefore costs no throughput and keeps first-delivery order.
  - **Where reordering can still happen.** A consumer that is slow rather than dead may outlive its visibility timeout, so its batch is redelivered while the original is still writing it. That produces a duplicate, and possibly a brief reorder, both absorbed by the store (next point). Raise `broker.visibilityTimeout` if batches routinely take that long.
- **Out-of-order arrival is harmless at the store.**
  - `MemoryStore.Put` inserts by timestamp with binary search (`sort.Search`) and dedupes by `(uuid, metric, timestamp)`. A late or redelivered sample lands in its correct position, and queries and summaries always return time-ordered data regardless of arrival order.
  - The costs are performance, not correctness. An out-of-order insert costs O(retained) (17 µs vs 140 ns). And a sample older than the GPU's retention window is inserted and immediately evicted.
- **Timestamps come from the source**, the streamer's `time.Now()` at publish, not from arrival. Ordering is therefore defined by event time, which is the correct notion for telemetry. Nothing downstream depends on arrival order.
- **Changing `pipeline.partitions` re-hashes keys.** For a moment, a GPU's old samples (still buffered in partition A) and new ones (in partition B) are consumed in parallel. The store absorbs this, but it's why partition count should be fixed up front.
- **A broker failover** (HA) restores every unacknowledged message on the new leader in offset order, then redelivers it. Messages a consumer had already written but not yet acked arrive again, as duplicates, which the store dedupes.

**Conclusion:** strict, global FIFO is **not** needed. **Per-key ordering of first deliveries is provided**, and is provably correct at the offset level. Retries keep that order because they go to the front of the partition. Event-time ordering is enforced where it matters, at the store. If a future consumer needs strict per-key in-order processing even across a slow consumer's redelivery (for example, computing deltas between consecutive samples at ingest), the right tool is *per-key* sequencing at the consumer: track the last offset applied per key, and drop or park anything older.
