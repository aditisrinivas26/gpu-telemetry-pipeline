# Running the pipeline in production

`values.yaml`'s defaults are the single-node demo the README walks through. The README's "Architecture & design trade-offs" covers how each component works. This document covers running the production shape.
[`values-production.yaml`](../deployments/helm/gpu-telemetry/values-production.yaml)
turns on everything below. Every item is tested in CI on a 3-node kind
cluster with Calico (`.github/workflows/ci.yml`, `scripts/e2e-k8s.sh`).

```sh
helm install gpu-telemetry deployments/helm/gpu-telemetry \
  -f deployments/helm/gpu-telemetry/values-production.yaml \
  --set tls.certManager.issuerRef.name=<your-cluster-issuer> \
  --set global.imageRegistry=<registry>/<path>
```

Prerequisites:
- Kubernetes ≥ 1.30 (for the `preStop: sleep` action used with the optional Envoy sidecar).
- A default StorageClass, or set `api.persistence.storageClassName`.
- cert-manager, or `tls.secretName` pointing at an existing Secret with `tls.crt`/`tls.key`/`ca.crt`.
- A CNI that enforces NetworkPolicy.
- For `streamer.source: dcgm`, NVIDIA dcgm-exporter on the GPU nodes (port 9400).
- Optional: the Prometheus Operator (alerts) and KEDA (queue-depth autoscaling).

## What runs

| Component | Production shape | Failure behaviour |
|---|---|---|
| streamer | DaemonSet on GPU nodes scraping dcgm-exporter (`streamer.source: dcgm`) | Stateless. A missed scrape is superseded by the next one; a lost broker connection reconnects. |
| broker | 2 pods, leader + standby, via a Kubernetes Lease | The leader replicates every publish to the standby *before* acknowledging it. If the leader dies, the standby takes over once the lease expires (15 s) and clients reconnect; about 25–30 s of publish failures was measured for a crash on minikube, and a graceful restart hands over immediately with every unacknowledged message. Clients reconnect on their own; the broker Service has no selector and the leader keeps its EndpointSlice pointed at itself, so both pods stay Ready (rollouts and PDBs work) while traffic reaches only the leader. |
| collector | One Deployment in a consumer group, scaled by HPA (CPU) or KEDA (queue depth) | A crashed collector's partitions are reassigned after `collector.sessionTimeout` (15 s), and its in-flight batch is redelivered at once. A silent one is redelivered after `broker.visibilityTimeout` (30 s) at the latest. |
| api | StatefulSet of 3, one WAL volume each, leader elected via a Lease | The leader writes locally (fsync) and replicates synchronously before answering. Standbys serve reads and forward writes. If the leader dies, a standby takes over; it already holds every acknowledged write. |

**Delivery guarantee: at-least-once, end to end.**
- A publish that was acknowledged reaches the store.
- Duplicates can happen: after a failover, after a visibility-timeout redelivery, or when a collector retries. The store dedupes on `(uuid, metric, timestamp)`, so they are harmless.

### Limits of the HA design (read before relying on it)

- **Replication is synchronous to *in-sync* standbys only.** A standby that stops pulling for 5 s is marked lagging and the leader continues without it (logged at WARN, and `gpu_telemetry_*_in_sync_standbys` drops to 0, which alerts). If the leader then dies before the standby catches up, the writes accepted in that window are lost. This is a deliberate availability-over-durability choice. The strict alternative would block all ingest whenever a standby is down.
- **Only an up-to-date candidate may take over.** Lease identities are per *process* (`<pod>_<nonce>`), and a candidate may claim an expired lease only if it fully replicated from that lease's epoch. So a leader that crashes and restarts in place doesn't reclaim leadership with an empty queue or a stale WAL; the synced standby does. This was verified on minikube with an in-place container kill of the broker leader, and by deleting the api leader (a StatefulSet recreates it under the same name). If *no* eligible candidate exists, for example because every replica restarted, any candidate takes over after a cold-start grace (2 × the lease duration). In that case unreplicated data can be lost, and a WARN says so.
- **Two brokers are a leader and a standby, not a quorum.** Split-brain is prevented by the Lease, i.e. by the Kubernetes API server, and by the leader stepping down when it can't renew. It is not prevented by voting between brokers. A leader partitioned from the API server stops serving within `RenewDeadline` (10 s), before anyone else can acquire the lease.
- **Failover is not instant.** On a crash, clients see errors until the lease expires (15 s), the leader updates the EndpointSlice (≤ 2 s) and clients redial (backoff ≤ 5 s); about 25–30 s was measured on minikube. Streamers drop the rows they can't publish in that window, which counts toward `publish_failures`. Collectors retry.
- **api writes have one leader.** Write throughput is one replica's (see `docs/DESIGN_ANALYSIS.md` section 6). Reads scale with replicas.
- **The api store is still in memory per replica**, bounded by retention: memory ≈ `GPUs × maxSamplesPerGPU × ~450 B`. Fleets beyond a few hundred GPUs at full retention need a time-series database behind `store.Store`; that is a recommendation, not implemented.

## Security

- **mTLS on every internal hop** (`tls.enabled`): streamer/collector ↔ broker, broker standby → leader, collector → api, api standby → api leader, Envoy → api. One certificate carries the fixed SAN `gpu-telemetry.internal` (`tls.serverName`), which every client verifies. The broker *requires* a client certificate. The api *requires* one on the internal ingest endpoint, and accepts but doesn't require one elsewhere, so kubelet probes and public clients work.
- **Public API authentication:** `api.auth` (API key) and/or `api.oidc` (JWT bearer tokens). See `docs/DESIGN_ANALYSIS.md` section 4.
- **NetworkPolicy** (`networkPolicy.enabled`), ingress only:
  - Broker port: from streamers, collectors and the other broker.
  - api app port: from collectors, the other api replicas, and `networkPolicy.apiClients`.
  - Replication port: api replicas only.
  - Health/metrics ports: open.
- **Pods** run under the restricted Pod Security Standard. ServiceAccount tokens are mounted only on broker and api pods in HA mode. Their Role allows `get/create/update` on Leases, plus, for broker HA, on EndpointSlices (the leader points the broker Service at itself), and nothing else.
- **Not included:** image signing and scanning, and secret rotation beyond what cert-manager does for the internal certificate. Use your platform's tooling for these.

## Scaling

- **Collectors** (`collector.mode: group`): set `replicaCount`, or enable `collector.autoscaling` (HPA on CPU, needs metrics-server) or `collector.autoscaling.keda` (`ScaledObject` on `sum(gpu_telemetry_mq_buffered_messages)`, needs KEDA and Prometheus). Scaling past `pipeline.partitions` is pointless, and the chart refuses it.
- **Partitions** (`pipeline.partitions`) cap consumer parallelism. Changing them re-hashes keys, so plan the count up front (32 in the production overlay). See `docs/DESIGN_ANALYSIS.md` section 6 for sizing.
- **Broker buffer memory** ≈ `partitions × bufferSize × ~300 B` (32 × 2048 ≈ 20 MB).

## Observability

Every component serves Prometheus metrics; `metrics.podAnnotations` adds `prometheus.io/*` scrape annotations.

| Series | Meaning |
|---|---|
| `gpu_telemetry_mq_buffered_messages`, `_inflight_messages`, `_capacity_messages` | queue depth per partition (autoscaling and backlog alerts) |
| `gpu_telemetry_mq_{published,delivered,acked,nacked,redelivered}_total` | queue traffic |
| `gpu_telemetry_broker_leader`, `_in_sync_standbys`, `_standby_synced`, `_pending_messages` | broker HA state |
| `gpu_telemetry_collector_{processed,malformed,write_errors,unconfirmed,batches}_total`, `_assigned_partitions` | collectors |
| `gpu_telemetry_streamer_{published,publish_failures}_total`, `_scrapes_total{result}`, `_scrape_seconds` | streamers |
| `gpu_telemetry_api_http_requests_total{route,code}`, `_http_request_duration_seconds{route}` | api traffic and latency |
| `gpu_telemetry_api_{gpus,retained_entries,leader,in_sync_standbys}` | api store and HA state |

`metrics.prometheusRule.enabled` installs alerts for:
- no broker leader;
- no in-sync standby (broker or api);
- queue backlog over 80%;
- sustained redeliveries;
- unconfirmed collector batches;
- api write errors and unavailability.

Logs are JSON. INFO carries lifecycle events and 30 s progress summaries; DEBUG carries per-message detail. Every api response carries an `X-Request-ID`, which also appears in Envoy's access log.

## Upgrades

- Use `helm upgrade … --reset-then-reuse-values` (Helm ≥ 3.14), never `--reuse-values` (see README "Kubernetes (Helm)").
- **Broker (HA):** pods roll one at a time (`maxUnavailable: 1, maxSurge: 0`). A gracefully stopping leader releases its lease, so the standby takes over immediately.
- **api (HA):** the StatefulSet rolls replicas one at a time. A replica returns to readiness only after re-syncing from the leader.
- **Image tags** default to the chart's `appVersion`, so a chart version pins its images. Override with `<component>.image.tag`.

## Backup and restore

Each api replica's WAL (`/data/telemetry.wal`) is a complete, self-contained copy of the retained window. Pick whichever fits:

- **CSI VolumeSnapshots** of any replica's `data-…-api-N` PVC, for example on a schedule with your snapshot controller.
- **Restore** by creating a PVC from a snapshot, then either:
  - for a single-replica install: `api.persistence.dataSource`;
  - for HA: pre-create `data-<release>-gpu-telemetry-api-0` from the snapshot before installing; the other replicas copy from whichever replica becomes leader.

There is no backup of in-flight queue state beyond the standby broker. It is transient by design, and producers resend on the next scrape.

## Runbook

| Alert or symptom | Check | Action |
|---|---|---|
| BrokerNoLeader | `kubectl get lease <release>-gpu-telemetry-broker -o yaml`, broker pod logs | Both broker pods down or unable to reach the API server. Restore one; it elects itself and starts empty unless the standby was in sync. |
| BrokerStandbyNotInSync | standby logs (`replication follower lagging`) | Standby pod crashlooping or starved. Fix it; it re-snapshots on its own. |
| QueueBacklog | `/stats` on the broker leader, collector `write_errors` | Collectors too few (scale) or the api slow/failing (check api logs and `write_errors`). |
| Redeliveries | collector restarts, batch latency | Collectors crashing or exceeding `visibilityTimeout`. Raise it, or lower `collector.batchSize`. |
| CollectorUnconfirmedEntries | collector WARN logs `batch unconfirmed`; broker `redelivered_total` | The api *and* the broker were unreachable from a collector for the whole local-retry budget. Investigate the network. The broker redelivers the batch after the visibility timeout, so nothing is lost unless the broker crashed too (a single non-HA broker); then check for a broker restart at the same time. |
| api standby not ready | `kubectl logs …api-N` (`replication snapshot complete`?) | Still copying the retained window from the leader. Large windows take longer; the startupProbe allows 10 min. |
