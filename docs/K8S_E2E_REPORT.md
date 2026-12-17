# Kubernetes End-to-End Deployment Report

> **Point-in-time report.** This describes the repository at commit `ceea783` (2026-12-16),
> before the production pass (redelivery, consumer groups, HA, mTLS). Its
> numbers and "known limitations" are for that commit; README.md describes
> the current design.

## 1. Executive Summary

**Status: PASS WITH ONE FINDING** (a real startup-ordering defect, found
and confirmed live — not fixed in this pass pending your call on whether
to patch it; see §4).

This is the **first time** this project's Helm chart and Docker images
have been deployed to an actual running Kubernetes cluster and exercised
end-to-end. Every prior verification pass (`PROMPTS_LOG.md` Entries 1–5)
was limited to `helm lint`/`helm template` (static manifest checks only)
because no container runtime was available in that environment. Here, a
real `minikube` cluster was started, all three images were built and ran
as real pods, and the full pipeline (streamer → broker → collector → API)
was driven with live `curl` traffic, scaled up/down, and failure-injected.

| | |
|---|---|
| Date/time | 2026-12-16 |
| Cluster | `minikube` v1.37.0, driver `docker` (via Colima), 2 vCPU / 3.5 GB |
| Kubernetes | client v1.35.6 / server v1.34.0 |
| Helm | v3.18.3 |
| Images | `gpu-telemetry-{streamer,collector,api}:latest`, built directly into minikube's Docker daemon via `eval $(minikube docker-env) && make docker-build` |
| Chart | `deployments/helm/gpu-telemetry` installed as release `gpu-telemetry` in namespace `gpu-telemetry` |
| Outcome | Full pipeline reached steady state at 3/3, 10/10, and 2/2 streamer/collector replica counts; self-healed from pod and API deletion; clean `helm uninstall` | 

## 2. Environment Setup

Docker was not running at the start of this pass (consistent with every
prior entry's "no Docker daemon available" note) — the difference this
time is that a daemon could actually be started locally:

```text
$ colima start                     # provides a local Docker daemon via a Lima VM
$ minikube start --driver=docker --cpus=2 --memory=3500
  minikube v1.37.0 on Darwin 26.5.1 (arm64)
  * Starting "minikube" primary control-plane node ...
  * Enabled addons: default-storageclass, storage-provisioner, registry
  * Done! kubectl is now configured to use "minikube" cluster
$ kubectl get nodes
  NAME       STATUS   ROLES           VERSION
  minikube   Ready    control-plane   v1.34.0
```

Images were built **inside** minikube's own Docker daemon (`eval $(minikube
docker-env)`) so the chart's `pullPolicy: IfNotPresent` could find them
with no registry push needed:

```text
$ eval $(minikube docker-env) && make docker-build
...
gpu-telemetry-api         latest   9.9MB
gpu-telemetry-collector   latest   13.1MB
gpu-telemetry-streamer    latest   12.8MB
```

This is itself new verification: **every prior `PROMPTS_LOG.md` entry
explicitly flagged `docker build` as never having been run.** It built
cleanly on the first attempt from the existing Dockerfiles, with no
changes needed.

## 3. Deployment & Scaling Results

### 3.1 Initial install (default values: 3 streamer / 3 collector / 1 api / 1 broker)

```text
$ helm install gpu-telemetry deployments/helm/gpu-telemetry -n gpu-telemetry
NAME: gpu-telemetry
STATUS: deployed
```

All 8 Deployments eventually reached `Running`/`1/1` — **but 6 of them
(all 3 streamer + all 3 collector pods) crash-looped twice first**; see
§4 for the root cause. Kubernetes' automatic restart-with-backoff
resolved it within ~50 seconds with no manual intervention, and this is
the only non-clean result in this entire report.

### 3.2 Scale-up to 10/10 (the documented maximum)

```text
$ helm upgrade gpu-telemetry deployments/helm/gpu-telemetry -n gpu-telemetry \
    --reuse-values --set streamer.replicaCount=10 --set collector.replicaCount=10
```

Result: **22 Deployments, 22 pods, all `1/1 Running`, zero restarts** —
confirmed by `kubectl get pods` and a full log scan across every
streamer/collector pod for `error|fatal|panic|refused`, which came back
empty. (The difference from §3.1: the broker was already up and ready
when these 20 new pods started, so the startup race in §4 never
triggered.) `GET /api/v1/gpus` and `GET /api/v1/fleet/summary` both
returned correct, growing totals (247 GPUs, 692 samples, 31 hosts) under
the full 22-pod topology.

### 3.3 Scale-down to 2/2

```text
$ helm upgrade gpu-telemetry ... --reuse-values --set streamer.replicaCount=2 --set collector.replicaCount=2
```

Result: Helm correctly pruned the now-unwanted shard Deployments (indices
2–9) and left exactly 6 pods (2 streamer + 2 collector + broker + api) —
confirmed by `kubectl get pods` returning exactly 6 entries. No orphaned
Deployments were left behind.

### 3.4 Pod self-healing (collector)

```text
$ kubectl delete pod gpu-telemetry-gpu-telemetry-collector-0-...
```

Kubernetes recreated the pod immediately; its first log line confirmed it
resumed **the exact same partition assignment** (`[0 2 4 6 8]`) with no
coordination step needed, as designed (the shard index is baked into the
Deployment spec, not derived at runtime).

### 3.5 API pod deletion (the documented single point of failure)

```text
$ kubectl delete pod -l app.kubernetes.io/component=api
```

Kubernetes recreated the API pod within ~8 seconds and `/healthz` returned
`200` again. As documented in `README.md`'s "Known limitations", the
in-memory store has no persistence: the GPU count visibly reset (247 → 44
and climbing again) because the new pod started with an empty store and
had to rebuild from the live stream — exactly the designed trade-off,
confirmed for the first time against a real pod replacement rather than
only a manual process restart.

(Separately: `kubectl port-forward` pinned to the original API pod's IP
and did not follow the replacement — a `kubectl` client behavior, not an
application bug. Restarting the port-forward against the Service
resolved it immediately.)

### 3.6 Teardown

```text
$ helm uninstall gpu-telemetry -n gpu-telemetry
release "gpu-telemetry" uninstalled
$ kubectl get pods -n gpu-telemetry
No pods found
```

Clean removal, no leftover pods, no leftover PVCs/ConfigMaps (the chart
defines none that outlive the release).

## 4. Finding: cold-start crash-loop on a fresh `helm install`

**Severity: real, but self-healing — not a data-loss or correctness bug.**

On the very first `helm install`, all 6 streamer/collector pods (but
*not* the broker or API) crash-looped exactly twice before stabilizing:

```text
streamer[...]: connect to broker gpu-telemetry-gpu-telemetry-broker:9090:
  dial tcp 10.111.194.104:9090: connect: connection refused
```

**Root cause:** `cmd/streamer` and `cmd/collector` both dial the broker
once at startup and exit (non-zero) if that dial fails, with no retry
loop — they rely entirely on Kubernetes' pod-level `restartPolicy`/
CrashLoopBackOff to try again later. On a fresh install, Kubernetes
starts every Deployment's pods at roughly the same time, so the broker's
listener is frequently not yet bound when the first streamer/collector
pods attempt to connect. This is a **startup ordering race**, not a
capacity or logic bug — confirmed by §3.2, where scaling the same
Deployments up when the broker was already running produced **zero**
restarts across 20 new pods.

This was not caught by any prior verification pass because `helm lint`/
`helm template` only check that manifests are well-formed — they cannot
exercise container startup order, which only a real cluster does.

**Not fixed in this pass**, per the same judgment used in Entry 5's audit
report: this is a newly-discovered operational gap, not a failing
test/check that the task asked to patch. Two standard fixes exist if
you'd like this hardened:
- add a short dial-retry-with-backoff loop in `cmd/streamer`/
  `cmd/collector` before giving up (most robust, fixes the restart cost
  everywhere, not just k8s), or
- add an `initContainer` (e.g. a `nc -z`/`wait-for-it`-style check) to the
  streamer/collector Deployment templates that blocks until the broker's
  port is reachable (k8s-specific, no code change).

## 5. What this run does and does not prove

- **Proves:** the Docker images build correctly from the existing
  Dockerfiles; the Helm chart deploys a working pipeline end-to-end on
  real Kubernetes; scaling (up and down, including to the documented
  10-replica maximum) works correctly including Deployment pruning; the
  static partition/shard assignment survives pod replacement with no
  coordination; the API's documented SPOF/data-loss behavior under pod
  replacement matches what `README.md` already says; `helm uninstall`
  leaves nothing behind.
- **Does not prove:** behavior on a multi-node cluster (minikube here is
  single-node); behavior under real resource pressure (no CPU/memory
  `resources:` limits are set in the chart, so nothing here exercised
  scheduling under constraint); long-running retention/eviction at scale
  (this run was short); or anything about a real container registry push
  (images were built directly into the cluster's own Docker daemon, not
  pulled from a registry, since the chart was already configured for
  `pullPolicy: IfNotPresent` with locally-available images).

## 6. Raw Evidence

```text
$ kubectl get pods -n gpu-telemetry   # after initial install stabilized
NAME                                                       READY   STATUS    RESTARTS
gpu-telemetry-gpu-telemetry-api-...                        1/1     Running   0
gpu-telemetry-gpu-telemetry-broker-...                     1/1     Running   0
gpu-telemetry-gpu-telemetry-collector-0-...                1/1     Running   2
gpu-telemetry-gpu-telemetry-collector-1-...                1/1     Running   2
gpu-telemetry-gpu-telemetry-collector-2-...                1/1     Running   2
gpu-telemetry-gpu-telemetry-streamer-0-...                 1/1     Running   2
gpu-telemetry-gpu-telemetry-streamer-1-...                 1/1     Running   2
gpu-telemetry-gpu-telemetry-streamer-2-...                 1/1     Running   2

$ kubectl get events -n gpu-telemetry --sort-by=.lastTimestamp | grep BackOff
Warning   BackOff   pod/...streamer-1...    Back-off restarting failed container streamer ...
Warning   BackOff   pod/...streamer-2...    Back-off restarting failed container streamer ...
Warning   BackOff   pod/...collector-2...   Back-off restarting failed container collector ...
Warning   BackOff   pod/...streamer-0...    Back-off restarting failed container streamer ...
Warning   BackOff   pod/...collector-1...   Back-off restarting failed container collector ...
Warning   BackOff   pod/...collector-0...   Back-off restarting failed container collector ...

$ kubectl get pods -n gpu-telemetry   # after scale-up to 10/10
# 22 pods total, every RESTARTS column = 0

$ curl http://localhost:18081/api/v1/fleet/summary
{"total_gpus": 247, "total_hosts": 31, "total_samples": 692, ...}

$ curl -o /dev/null -w "%{http_code}" http://localhost:18081/api/v1/gpus/0/telemetry
409   # ambiguous gpu_id, correctly rejected, matches README/Entry-5 behavior

$ helm uninstall gpu-telemetry -n gpu-telemetry
release "gpu-telemetry" uninstalled
$ kubectl get pods -n gpu-telemetry
No pods found
```

## 7. Recommendation

The pipeline is functionally correct end-to-end on real Kubernetes. The
one thing worth fixing before calling the Helm chart production-grade is
the cold-start race in §4 — it's cheap to fix either way, and today it
costs every fresh install ~50 seconds of crash-loop noise (and would do
the same on any real cluster, not just this one) before the pipeline
becomes healthy. Say the word if you'd like me to implement either fix.
