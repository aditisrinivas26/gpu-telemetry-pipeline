# Fresh-checkout verification report

> **Point-in-time report.** This report describes the repository at commit `7aa751f`
> (2026-12-17). Its test counts and coverage figures ("138 tests", "matches
> README") are for that commit. Later work added tests, flags and chart
> options; README.md's "Build & test" section has the current figures, and
> docs/DESIGN_ANALYSIS.md covers the later changes.

**What this is.** A `git clone` of
`https://github.com/aditisrinivas26/gpu-telemetry-pipeline.git` into a brand
new, empty temporary directory — not the existing working copy — followed by
literally executing every command README.md documents, in order, with no
pre-existing `bin/`, Docker images, Helm releases, or local state. The goal:
simulate exactly what a new user hitting "clone and follow the README" would
experience, and flag anywhere the documented steps don't work as written.

First pass found the repo (at commit `ed3c2c3`) genuinely broken on the
Kubernetes path. Both root causes were isolated, fixed (one line each),
verified live, then applied to this repository and re-verified live a
second time, end to end, against the now-fixed code. This document reflects
the final, fixed, applied state.

## Fixed: the Helm install previously failed on every attempt

As committed at `ed3c2c3`, `helm install gpu-telemetry
deployments/helm/gpu-telemetry` — the exact command README.md's
"Installation workflow (Kubernetes / Helm)" section tells a new user to
run — failed every time, with any `replicaCount`, on any cluster:

```
Error: INSTALLATION FAILED: unable to build kubernetes objects from release
manifest: error validating "": error validating data: apiVersion not set
```

`helm template ... | kubectl apply -f -` failed identically. `helm lint
--strict` and plain `helm template` (no live cluster) showed **no error at
all** — those checks validate template syntax and YAML well-formedness, not
rendered objects against the Kubernetes API schema, and both bugs below
render as syntactically valid YAML. That's why this escaped every prior
verification pass in PROMPTS_LOG.md / `docs/K8S_E2E_REPORT*.md`.

### Root cause 1 — `templates/configmap.yaml`: a trim marker glued a comment onto `apiVersion:`

```yaml
# ...CSV into the streamer image (see deployments/docker/Dockerfile.streamer)
# avoids that risk entirely. See README "Known limitations".
{{- include "gpu-telemetry.validate" . -}}
apiVersion: v1
```

The trailing `-}}` on the `include` stripped the newline **after** it, so
the rendered output was literally:

```yaml
# avoids that risk entirely. See README "Known limitations".apiVersion: v1
kind: ConfigMap
...
```

`apiVersion: v1` ended up *inside* the preceding YAML comment — the
rendered ConfigMap had no visible `apiVersion` key at all. This file always
renders (no `if`), so this alone broke every install.

**Fix applied:** dropped the trailing trim — `{{- include
"gpu-telemetry.validate" . }}` instead of `... -}}`.

### Root cause 2 — `templates/collector-deployment.yaml` / `streamer-deployment.yaml`: an orphaned comment-only document

Both files opened with a multi-line `#`-comment explaining the per-shard
`range` pattern, directly followed by `{{- range $i := until (...) }}` whose
loop body opens with its own `---`:

```yaml
# Renders one single-replica Deployment per shard (collector.replicaCount,
# 1-10) for the same reason as streamer-deployment.yaml: ...
{{- $fullname := include "gpu-telemetry.fullname" . }}
{{- range $i := until (int .Values.collector.replicaCount) }}
---
apiVersion: apps/v1
```

Helm concatenates every template file's render into one manifest, inserting
its own `---` + `# Source: ...` boundary before each file's content. Because
each file's *own* first real `---` came from the loop body (not from the
file boundary), the result was a standalone chunk — Helm's own file
separator, then six lines of plain `#` comment, then the loop's `---` —
containing no `apiVersion` at all: a comment-only, invalid YAML "document".

**Fix applied:** converted the leading explanatory block from a plain `#`
comment to a Helm template comment (`{{/* ... */}}`), which Go's template
engine never emits to output at all.

### Exhaustive re-check for the same two patterns elsewhere

Both patterns (`-}}` immediately followed by `apiVersion`/`kind` on the next
line; a plain `#` comment block directly followed by `{{- range`) were
grepped for across every template in `deployments/helm/gpu-telemetry/templates/`.
No other occurrences exist. `helm template` was re-rendered and checked for
any document missing `apiVersion` across `replicaCount` 1 and 10,
`api.auth.enabled=true`, and `api.persistence.enabled=false` (individually
and combined) — zero bad documents in every combination.

## Found and fixed: `docker compose up` crash-looped both streamers

Not part of the original Kubernetes finding — surfaced while re-verifying
every README-documented workflow after applying the fixes above.
`docker compose -f deployments/docker/docker-compose.yml up --build`
(README's "Sample user workflow" alternative) started all 6 containers, but
both `streamer-0` and `streamer-1` exited immediately with code 1:

```
level":"ERROR","msg":"load csv failed", ... ,"csv_path":"data/dcgm_metrics_20261216_current_date.csv",
"err":"telemetry: open data/dcgm_metrics_20261216_current_date.csv: no such file or directory"
```

`Dockerfile.streamer` bakes the CSVs in at `/data` and its default `CMD`
points `--csv` at `/data/dcgm_metrics_20261216_current_date.csv`, but
`docker-compose.yml`'s `command:` override for both streamer services
replaces that `CMD` entirely and never re-supplies `--csv`, so the binary
fell back to its flag's own default (`cmd/streamer/main.go`'s relative
`data/dcgm_metrics_20261216_current_date.csv`) — which doesn't exist at that
relative path inside the container.

**Fix applied:** added `"--csv=/data/dcgm_metrics_20261216_current_date.csv"`
to both `streamer-0` and `streamer-1`'s `command:` lists in
`docker-compose.yml`.

## Verified live, end to end, after all fixes were applied to this repository

- `make test`: unchanged, `138 tests`, zero race warnings, coverage
  identical to before (these are Helm/Compose-only changes — no Go code
  touched).
- `helm lint --strict`: clean.
- Live on minikube, images built via `eval $(minikube docker-env) &&
  make docker-build`, exactly as README's (now-corrected) K8s section
  recommends:
  - `helm install --set streamer.replicaCount=3 --set collector.replicaCount=3`
    → `STATUS: deployed`, **8/8 pods `Running`, 0 restarts** within ~35s,
    PVC bound (`StorageClass: standard`).
  - Port-forward + curl: `/healthz` → `ok`, `/livez` → `alive`,
    `/api/v1/gpus` → 147 GPUs, `/fleet/summary` populated,
    `/telemetry?limit=0` → `400` as documented.
  - `helm upgrade --set streamer.replicaCount=10 --set collector.replicaCount=10`
    → scaled cleanly to **22/22 pods Running**.
  - Render-time validation guards still fire correctly post-fix:
    `streamer.replicaCount=11` and `api.replicaCount=2` both still `fail`
    the render with their original, correct error messages.
  - Toughest combined variant — `replicaCount=10/10`,
    `api.auth.enabled=true`, `api.persistence.enabled=false` — installed
    cleanly to **22/22 pods Running**; unauthenticated request → `401`,
    request with the generated `X-API-Key` → `200`, `/healthz` still
    unauthenticated → `200`.
  - Clean teardown every time: `helm uninstall` + `kubectl delete pvc`
    (PVC correctly survives uninstall via `helm.sh/resource-policy: keep`).
  - Cluster confirmed fully empty (`No resources found`) after each
    teardown.
- Local, non-Kubernetes "Sample user workflow" (broker + api + 1 collector
  + 1 streamer, `--interval=50ms`, real sample CSV): 0 malformed rows, 0
  write errors, clean `SIGTERM`-equivalent shutdown, `GET /api/v1/gpus`
  populated correctly.
- `docker compose up --build` (after the fix above): all 6 containers
  `Up`, `GET /api/v1/gpus` → 152 GPUs.

## README text fix applied (ordering gap)

The K8s install section's code block previously opened with a literal
`make docker-build` (building into whatever Docker daemon is currently
active — the host's, by default), followed only by a **comment**
recommending `eval $(minikube docker-env) && make docker-build` instead for
local clusters. A `#`-prefixed comment in a fenced shell block reads as
documentation, not as the actual next executable step, so a reader who ran
that block top-to-bottom built into the *host* daemon, then `helm install`
would fail to find the images in minikube's internal one. Fixed: the block
now opens directly with `eval $(minikube docker-env) && make docker-build`
(plus the `kind load docker-image` equivalent as a comment), and a one-line
prerequisite note was added that a cluster must already exist
(`minikube start` / `kind create cluster`) before this section's commands.

## Everything else checked, in README order — unchanged, all pass

| README step | Result |
|---|---|
| `go mod tidy` | No-op, as documented (stdlib-only). |
| `make build` | Clean, produces `bin/streamer`, `bin/collector`, `bin/api`. |
| `make test` | `138 tests`, zero race warnings, exact match to every per-package coverage figure README claims. |
| `make openapi` | Regenerates `api/swagger.json`/`.yaml`; `git diff --stat api/` is empty — committed spec matches the code. |
| `make docker-build` | Builds all three images. |
| `docker compose up --build` | Fixed and verified (see above). |

## Minor observations (not blocking)

- `helm install` as literally shown installs into whichever namespace is
  current in the kubeconfig context (no explicit `-n`/`--create-namespace`).
  Works fine, just worth knowing if a reader expects an isolated namespace.
- The `/stats` curl example (`localhost:9190/stats`) in "Sample user
  workflow" is clearly marked conditional ("With `--health-addr` set..."),
  but the broker invocation two lines above it doesn't set `--health-addr`
  or use port `9190` — not wrong (explicitly flagged as a separate,
  optional invocation), just slightly easy to misread as a continuation of
  the command right above it.

## Conclusion

Every workflow README.md documents — local build and test, OpenAPI
generation, Docker image build, the local multi-process binary workflow,
Docker Compose, and the full Kubernetes/Helm install-scale-query-teardown
cycle (including auth and persistence-toggle variants) — was executed
literally from this commit and verified to work. Three real, previously-
undetected bugs were found and fixed in this pass (two blocking every Helm
install, one crash-looping both Docker Compose streamers), each isolated to
its exact root cause, fixed with a minimal one-line change, and reverified
live rather than assumed. A reviewer who clones this repository and follows
README.md exactly, in order, should now be able to get the full pipeline
running — locally, via Docker Compose, or on a real Kubernetes cluster —
with no gaps.
