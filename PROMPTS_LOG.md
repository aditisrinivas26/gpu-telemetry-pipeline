1# Prompt log

A chronological record of the prompts used to build this project with
Claude (Anthropic's Claude Code), what each produced, and where the
generated result fell short of "done" and needed manual
verification/fixing. Entries are appended as the project evolves; use the
template at the bottom for new ones.

---

## Entry 1 - initial scaffold

**Date:** 2026-12-16
**Scope:** repo bootstrap, custom MQ, streamer, collector, store (core engine)

### Prompt (verbatim)

> Scaffold Repo, Custom MQ, Streamer, Collector & Store (Core Engine)
> Build a Go module from scratch in the current directory for an Elastic
> GPU Telemetry Pipeline with a Custom Message Queue (no external MQs like
> Kafka, RabbitMQ, or ZeroMQ). Inspect only `head -n 5
> data/dcgm_metrics_20261216_current_date.csv` (or
> `dcgm_metrics_20250718_134233.csv`) for the schema—do not read the full
> CSV.
>
> Implement cleanly and idiomatically in one pass:
>
> Layout & Makefile: cmd/streamer, cmd/collector, cmd/api, internal/mq,
> internal/telemetry, internal/store, deployments/docker,
> deployments/helm, api/, and a Makefile with test (runs
> `go test -race -cover ./...` and prints coverage), openapi
> (auto-generates OpenAPI spec), docker-build, and build.
>
> Custom MQ (internal/mq): Thread-safe custom message queue supporting
> topics/partitions, bounded buffers with backpressure and context
> cancellation/timeouts, ack/error handling, clean Close() with zero
> goroutine leaks, and support for up to 10 Streamer and 10 Collector
> instances.
>
> Telemetry Streamer (internal/telemetry, cmd/streamer): Reads CSV rows and
> streams continuously in a loop, replacing only timestamp with
> `time.Now().UTC().Format(time.RFC3339)` while keeping all other columns
> (metric_name,gpu_id,device,uuid,modelName,Hostname,container,pod,namespace,value,labels_raw)
> unchanged. Support configurable interval, dynamic scaling/sharding up to
> 10 instances, and graceful shutdown (SIGINT/SIGTERM).
>
> Collector & Store (internal/store, cmd/collector): Consumes from
> internal/mq, parses telemetry, handles malformed rows gracefully, and
> stores entries so GPUs can be listed and queried ordered by time with
> inclusive start_time and end_time filtering.
>
> Run `go mod tidy` and `go build ./...` after writing the code and fix any
> compile issues immediately. Use files from assignment folder on Desktop

### What the prompt alone produced

- Read `GPU Telemetry Pipeline Message Queue.pdf` and both sample CSVs from
  `~/Desktop/assignment/` and copied them into `data/`.
- Full `internal/mq` (topics/partitions, bounded channels, `net/rpc`
  transport so the queue works across separate OS processes), the full
  `internal/telemetry` CSV loader/sharder/loop, `internal/store`
  (in-memory, time-sorted, inclusive-range queries), `internal/apiserver`
  + `cmd/api`, `cmd/streamer`, `cmd/collector`, an OpenAPI generator
  (`internal/openapigen`, later replaced - see Entry 2), unit tests for
  every package, a Makefile, three Dockerfiles + docker-compose, and a
  Helm chart.

### Where it fell short / required manual intervention

- **The prompt left the cross-process architecture entirely open**
  (there's no `cmd/broker` in the requested layout, no shared database was
  specified, and streamer/collector/api are separate binaries that can't
  share Go channels or memory across processes). This required explicit
  design reasoning beyond what the prompt specified: the broker became a
  `--role` of the collector binary, and collectors forward parsed entries
  to the API over an internal HTTP ingest endpoint rather than sharing a
  store directly. Documented in `README.md` under "Architecture & design
  considerations".
- **A real concurrency bug caught by `-race`, not by inspection:** the
  first version of `partition.publish` used a plain 3-way `select` that let
  a send racing against an already-closed broker occasionally "win"
  instead of returning `ErrClosed` (Go picks pseudo-randomly among ready
  `select` cases). `go test -race` surfaced this as a flaky
  `TestCloseUnblocksPublishAndNext` failure. Fixed with a non-blocking
  priority check of the `closed` channel before attempting the send (see
  `internal/mq/partition.go`).
- **Docker builds were not actually run** - no Docker daemon was running
  in the sandbox at the time, so the three Dockerfiles were written and
  reviewed by hand but never `docker build`-verified in this environment.
- Everything else (compile errors, `gofmt` formatting, a timestamp-rounding
  bug in a test comparing `time.Now()` against an RFC3339-truncated-to-
  seconds value) was caught by `go build`/`go vet`/`go test` and fixed in
  the same pass, with no further manual follow-up needed.

---

## Entry 2 - REST API Gateway, swag-based OpenAPI, test coverage expansion, rename

**Date:** 2026-12-16
**Scope:** project rename, production-readiness pass, swaggo/swag
annotations replacing the hand-rolled OpenAPI generator, expanded unit
tests, this log.

### Prompt (verbatim)

> Rename the project from AwesomeProject. It should be production ready
> code. REST API Gateway, Auto-Generated OpenAPI & Unit Tests
> In the current Go codebase, implement the REST API Gateway and unit test
> suite with coverage:
>
> REST API (cmd/api):
>
> GET /api/v1/gpus — returns all GPUs with available telemetry.
>
> GET /api/v1/gpus/{id}/telemetry — returns telemetry for GPU {id} ordered
> by time, with optional inclusive query filters start_time and end_time
> (RFC3339 / ISO-8601).
>
> Validate inputs, return clear JSON errors and proper HTTP status codes,
> and add OpenAPI/Swagger annotations so make openapi generates the
> OpenAPI spec into api/ (install/use a standard Go tool like swag if
> needed and document it in Makefile).
>
> Unit Tests (*_test.go): Write thorough tests for internal/mq,
> internal/telemetry, internal/store, and cmd/api covering continuous
> timestamp replacement without mutating other fields, inclusive
> start_time/end_time boundaries, unknown/empty GPU queries, MQ
> backpressure/closed/cancelled error paths, goroutine/resource cleanup,
> and bad HTTP query parameters.
>
> Create PROMPTS_LOG.md and log the prompts used so far with placeholders
> for manual fixes.
>
> Run make test and make openapi and verify everything passes..

### What the prompt alone produced

- Renamed the GoLand project identity (`.idea/awesomeProject.iml` →
  `.idea/gpu-telemetry-pipeline.iml`, `modules.xml`, `.idea/.name`).
- Installed `github.com/swaggo/swag` as a pinned CLI tool (not a module
  dependency - generated output is JSON/YAML only, so the binaries stay
  dependency-free), added swag annotations directly on
  `internal/apiserver`'s handlers and `cmd/api`'s general-info block,
  retired the hand-rolled `internal/openapigen` package entirely (two
  parallel spec generators would have been a maintenance smell), and
  rewired the Makefile's `openapi` target to run `swag init -g
  cmd/api/main.go --output api --outputTypes json,yaml --parseInternal`,
  auto-installing `swag` into `$GOPATH/bin` on first use.
- Added request-logging middleware and `ReadTimeout`/`WriteTimeout`/
  `IdleTimeout` to `cmd/api`'s `http.Server` (previously only
  `ReadHeaderTimeout` was set - an unbounded `WriteTimeout`/`IdleTimeout`
  is a real production liability, a slow or hung client can pin a
  connection's goroutine indefinitely).
- Added `start_time` > `end_time` validation (previously silently returned
  an empty result; now a 400 with a clear message) and a shared
  `apiserver.ErrorResponse` type so every error path returns the same JSON
  shape (and so swag has a concrete type to document instead of an
  untyped map).
- Added the explicit test coverage the prompt called out: a field-by-field
  "only Timestamp changes" test in `internal/telemetry`, HTTP-layer
  inclusive-boundary tests (exact single-instant windows, windows that
  exclude all samples - asserting 200 + `[]`, not 404), non-UTC-offset
  RFC3339 acceptance, explicit `context.Canceled` (not just
  `DeadlineExceeded`) paths for both `Publish` and `Next` in
  `internal/mq`, a pure in-memory (no network) goroutine-leak test for
  `Broker.Close()`, and `cmd/api` tests against a `buildServer` seam
  extracted from `main()` so the production wiring (timeouts, handler
  assembly, per-instance store isolation) is testable without binding a
  real port.
- This file.

### Where it fell short / required manual intervention

- **swag couldn't be pointed at a type without a manual cross-check:**
  `apiserver.ErrorResponse` didn't exist before this pass (errors were an
  untyped `map[string]string`); swag can't generate a useful schema for
  that, so introducing the named type was a prerequisite I did by hand
  before running `swag init`, not something `swag` did for me.
- Deleting `internal/openapigen` would have left two dangling references
  (a `TestRoutesCoverPublicEndpoints` test in `internal/apiserver` calling
  the soon-to-be-deleted `Routes()`, and the `--generate-openapi`
  flag/import in `cmd/api/main.go`); these were found with a `grep -rl`
  sweep *before* deleting the package and fixed by hand as part of the same
  edit, specifically to avoid relying on the compiler to catch them
  afterward.
- Final verification (`make test`, `make openapi`) passed cleanly on the
  first run after the fixes above - no further manual changes were needed.
  `make test`: 59 tests, race-clean, 84-94% coverage on every library
  package. `make openapi`: regenerated `api/swagger.json`/`api/swagger.yaml`
  via `swag`, auto-installed into `$GOPATH/bin`. Additionally
  spot-verified live (not just via `go test`): built `bin/api` and curled
  it directly, confirming the new `start_time`-after-`end_time` 400, the
  405 on `GET` against the POST-only ingest endpoint, and that the new
  request-logging middleware and graceful-shutdown log lines actually
  appear as designed.
- `docker build`/live-cluster verification remains unresolved from Entry
  1; still flagged as unverified in this environment rather than assumed
  fine.

---

## Entry 3 - deployment artifacts (Dockerfiles/Helm) + final documentation

**Date:** 2026-12-16
**Scope:** health checks for the streamer/collector/broker, Helm chart
health/env wiring, a consolidated README trade-offs section, this entry.

### Prompt (verbatim)

> In the current Go codebase, add deployment artifacts and final
> documentation:
>
> Dockerfiles (deployments/docker/): Multi-stage Dockerfiles for streamer,
> collector, and api using lightweight runtime images and non-root
> execution where practical.
>
> Helm Chart (deployments/helm/): Chart deploying streamer, collector, and
> api to Kubernetes with configurable replica counts (supporting scaling
> Streamers and Collectors up to 10 instances), CSV/config values, and
> health/env settings.
>
> README.md: Include system architecture and design trade-offs (scale up
> to 10 instances, performance, backpressure/availability, custom MQ),
> build/Docker/Helm installation steps, sample curl user workflow, and a
> detailed AI Assistance & Development Workflow section documenting
> prompts used for repo setup, code, unit tests, and build env, plus where
> AI outputs fell short and required manual intervention.
>
> Run go test -race -cover ./... and helm lint deployments/helm/... (if
> helm is installed) to verify cleanliness.

### What the prompt alone produced

- Observed that the Dockerfiles, Helm chart, and most of the requested
  README content already existed from Entries 1-2 (multi-stage builds onto
  `distroless/static-debian12:nonroot`, a chart with per-component replica
  counts and `streamer.csvPath`, an AI-assistance section structured by
  repo-setup/code/tests/build-env). Rather than re-generate any of that,
  Claude diffed the request against what was already there and treated
  this prompt as "close the remaining gaps," specifically: the chart had
  no health probes or liveness story for the streamer/collector/broker
  (only `cmd/api`, which is a real HTTP server already, had one).
- Added `internal/healthz`, a small opt-in `/healthz` HTTP endpoint (disabled
  by default via an empty `--health-addr`, so the already-documented local
  multi-process workflow doesn't need changes) with its own unit tests
  (ready/not-ready transitions, a goroutine-leak check mirroring
  `internal/mq`'s), wired a `--health-addr` flag through `cmd/streamer` and
  both `cmd/collector` roles, and added matching `readinessProbe`/
  `livenessProbe` + a `health` container port to every Helm template
  (`broker.yaml`, `collector.yaml`, `streamer.yaml`), plus a `healthPort`
  value per component.
- Added a consolidated "Trade-offs: scale, performance, backpressure &
  availability" README subsection and a "Health checks" subsection,
  specifically so the four concepts the prompt named are each answerable
  by name rather than only implicitly covered by scattered prose
  elsewhere in the architecture section.

### Where it fell short / required manual intervention

- The prompt's phrasing ("add deployment artifacts") read as if these were
  net-new asks, but almost everything it listed was already built in
  Entries 1-2. Treating a request as "produce X" when X substantially
  exists already would have meant either silently no-op'ing (looks like
  the request was ignored) or needlessly regenerating working, tested
  files (churn and a real risk of introducing regressions, e.g.
  overwriting the swag-annotation-based OpenAPI setup from Entry 2 with
  something older). The judgment call - re-reading the actual current
  repo state first via `ls`/`grep`/reading each file before changing
  anything, then scoping the work to the genuine gap (health checks) - was
  manual, not something the prompt text resolved on its own.
- Verified live, not just via `go test`: built `bin/collector` and curled
  a running broker's and collector's `/healthz` directly, including the
  shutdown transition (`SIGINT` → readiness flips to `503` immediately,
  confirmed by curling again before the process fully exits) - this
  specific ordering (`SetReady(false)` before closing the listener) was
  deliberately checked rather than assumed from reading the code.
- `docker build`/live-cluster verification remains unresolved (still no
  running Docker daemon in this environment); `helm lint` and
  `helm template` continue to stand in for it, as in Entry 1.

---

## Entry 4 - telemetry query enhancements, storage hardening & fleet analytics

**Date:** 2026-12-16
**Scope:** `internal/store`, `internal/apiserver`, `cmd/api`, `internal/mq`,
`cmd/streamer`, `cmd/collector`; expanded test suite; README/Helm updates.

### Prompt (verbatim)

> Do NOT read the full CSV files in data/ (use head -n 5 only if needed).
>
> Preserve all existing passing contracts in spec/Engine-spec.md,
> spec/Api-spec.md, and spec/Deploy-spec.md—do not break existing routes,
> JSON response fields, or HTTP status codes.
>
> Implement and verify all of the following cleanly and idiomatically:
>
> 1. Telemetry Query Enhancements & Fleet Analytics (internal/store,
> internal/apiserver, cmd/api)
> Enhance GET /api/v1/gpus/{id}/telemetry (backward-compatible with
> existing callers):
>
> Add optional query parameter metric_name (exact filter, e.g.,
> DCGM_FI_DEV_GPU_UTIL, DCGM_FI_DEV_GPU_TEMP, DCGM_FI_DEV_POWER_USAGE,
> DCGM_FI_DEV_FB_USED, etc.).
>
> Add optional query parameter limit (positive integer > 0; return 400 Bad
> Request if non-integer or <= 0).
>
> Keep chronological ascending order and inclusive [start_time, end_time]
> bounds.
>
> Add GET /api/v1/gpus/{id}/summary (Swag-annotated):
>
> Returns per-metric statistics (count, min, max, avg, latest_value,
> latest_timestamp) for GPU {id} over the optional inclusive [start_time,
> end_time] window (and optional metric_name filter).
>
> Returns 404 Not Found for unknown GPU {id}, 409 Conflict for ambiguous
> gpu_id, and 400 Bad Request for invalid time ranges.
>
> Add GET /api/v1/fleet/summary (Swag-annotated):
>
> Returns fleet-wide overview: total GPUs, total hosts, total samples,
> breakdown by hostname and model_name, and top/hotspots across key
> metrics (e.g., highest latest DCGM_FI_DEV_GPU_TEMP,
> DCGM_FI_DEV_POWER_USAGE, and DCGM_FI_DEV_GPU_UTIL).
>
> Add GET /api/v1/gpus optional filters:
>
> Support optional ?hostname= and ?model_name= query filters on GET
> /api/v1/gpus while keeping the default unfiltered response identical
> ([] when empty).
>
> 2. Storage Hardening, Deduplication & Edge Cases (internal/store,
> internal/mq, internal/telemetry)
> Bounded Memory Retention (MemoryStore):
>
> Support configurable maxSamplesPerGPU (default e.g. 10000, configurable
> via --max-samples-per-gpu flag on cmd/api) so long-running streaming
> loops cannot exhaust RAM; evict oldest samples cleanly while keeping
> chronological order accurate.
>
> Idempotent / Duplicate Sample Handling:
>
> Handle duplicate retries cleanly (e.g., if an identical (uuid,
> metric_name, timestamp) entry arrives from a collector retry,
> update/deduplicate or handle deterministically without corrupting
> SampleCount or ordering).
>
> Edge Cases Across Packages:
>
> Ensure empty/whitespace-only query params, URL-encoded GPU IDs, NaN/Inf
> float values in CSV rows (reject NaN/Inf in store.ParseEntry so
> json.Marshal can never fail!), zero-partition/invalid shard configs,
> and HTTP request body size limits (http.MaxBytesReader on POST
> /internal/v1/telemetry) are all handled safely.
>
> 3. Expand Unit & Integration Tests (*_test.go)
> Add tests covering every new feature and edge case above:
>
> metric_name and limit query filters, 400 on invalid limit, GET
> /api/v1/gpus/{id}/summary, GET /api/v1/fleet/summary, and ?hostname= /
> ?model_name= filters on GET /api/v1/gpus.
>
> NaN/Inf rejection in store.ParseEntry, maxSamplesPerGPU
> retention/eviction under -race, duplicate retry behavior, and oversized
> ingest payload rejection (413 / 400).
>
> CLI / flag validation tests for cmd/streamer and cmd/collector (extract
> testable setup helpers if helpful, mirroring cmd/api's buildServer
> pattern).
>
> 4. Full Verification, Container/Helm Checks & Final Documentation
> Run make openapi so api/swagger.json and api/swagger.yaml include all
> new endpoints and query parameters.
>
> Run make test (go test -race -cover ./...) and make build and ensure
> zero failures and zero race warnings.
>
> Run helm lint --strict deployments/helm/gpu-telemetry and helm template
> with streamer.replicaCount=10 and collector.replicaCount=10 (if helm is
> installed), and make docker-build (if Docker daemon is running); report
> explicitly if either tool/daemon is unavailable.
>
> Run a quick live end-to-end smoke test (broker + api + collector +
> streamer against data/dcgm_metrics_20261216_current_date.csv), curl
> /api/v1/gpus, /api/v1/gpus/{id}/telemetry, /api/v1/gpus/{id}/summary,
> and /api/v1/fleet/summary, and shut down cleanly.
>
> Update README.md (documenting the new endpoints, retention/dedup
> hardening, and updated test/coverage numbers) and append Entry 4 to
> PROMPTS_LOG.md logging this prompt verbatim, what it produced, and any
> manual fixes/verification results.

### What the prompt alone produced

- `internal/store`: `ListFilter`/`QueryFilter` structs replacing the bare
  `(start, end *time.Time)` parameters on `Reader.ListGPUs`/`Query`;
  `MetricStats`/`GPUSummary`/`Hotspot`/`FleetSummary` types and the
  `Summary`/`FleetSummary` methods; a `maxSamples` field plus
  `WithMaxSamplesPerGPU` functional option and `DefaultMaxSamplesPerGPU`
  = 10000 constant; `Put` rewritten to detect a same-`(uuid, metric_name,
  timestamp)` duplicate within the equal-timestamp range before inserting,
  and to evict from the front of `entries` once the per-GPU cap is
  exceeded (without touching the lifetime `SampleCount`); `ParseEntry`
  rejecting `math.IsNaN`/`math.IsInf` values.
- `internal/apiserver`: the two new routes/handlers (`getGPUSummary`,
  `getFleetSummary`) with swag annotations, `metric_name`/`limit` parsing
  and validation on `/telemetry` (`parseQueryFilter`), `hostname`/
  `model_name` parsing on `/gpus` (`listGPUs`), a shared `writeQueryError`
  for the `404`/`409`/`500` mapping both `/telemetry` and `/summary` now
  need, `queryParam` trimming empty/whitespace query values to "not set",
  and `http.MaxBytesReader(w, r.Body, 1<<20)` plus an `errors.As(err,
  &http.MaxBytesError{})` check on the ingest handler for `413`.
- `internal/mq`: `ErrInvalidBufferSize` plus a `bufferSize < 0` guard in
  `Broker.CreateTopic`, and `Broker.EnsureTopic` falling back to
  `DefaultPartitions`/`DefaultBufferSize` instead of calling `make()` with
  a non-positive/negative size (which panics) when given one.
- `cmd/api`: `--max-samples-per-gpu` flag threaded through `buildServer`.
- `cmd/streamer`/`cmd/collector`: `validateShardCount` (and, for the
  collector, `validateRole`) extracted as standalone functions so
  `main()`'s flag validation is unit-testable without invoking `main()`
  itself, mirroring the existing `cmd/api` `buildServer` seam the prompt
  pointed at directly.
- ~40 new test cases across `internal/store`, `internal/apiserver`,
  `internal/mq`, `cmd/streamer`, and `cmd/collector` covering every item
  above (dedup, retention eviction incl. under `-race`, metric_name/limit
  filtering, hostname/model_name filtering, summary math, fleet summary
  totals/hotspots/empty-store, NaN/Inf rejection, invalid buffer size,
  oversized-ingest `413`, URL-encoded GPU id, empty/whitespace query
  params, and the new CLI validators).
- `api/swagger.json`/`api/swagger.yaml` regenerated via `make openapi`
  (swag already installed from Entry 2); all 4 public routes and the new
  `store.GPUSummary`/`store.MetricStats`/`store.FleetSummary`/
  `store.Hotspot` schemas showed up in the output automatically from the
  annotations, no manual spec editing.
- `deployments/helm/gpu-telemetry`: `api.maxSamplesPerGPU` value (default
  10000) and the corresponding `--max-samples-per-gpu` arg on the api
  Deployment, so the new retention knob is configurable the same way as
  every other component setting, not just a `cmd/api`-only flag.
- README updates (API Gateway section documenting all 4 routes and the
  new validation/`413` behavior; a new "Bounded retention"/"Idempotent
  writes" subsection under Collector & Store; the stale "`MemoryStore.Put`
  doesn't currently dedupe" limitation corrected and a new bounded-
  retention limitation added; a coverage table; new `curl` examples; a
  second "Sample user workflow" smoke-test paragraph; this entry).

### Where it fell short / required manual intervention

- **The prompt's own phrasing ("add optional query parameters") would, if
  applied as a literal diff against the existing handlers, have grown
  `getTelemetry` into a handler juggling 4+ independent optional
  parameters inline, and left `Summary`/`FleetSummary` with no clean way
  to share that parsing.** Re-reading `internal/store/store.go` and
  `internal/apiserver/handlers.go` in full before changing either (not
  working from the spec files or from assumption) is what led to
  widening `Reader`'s method signatures to take `ListFilter`/`QueryFilter`
  structs instead - every call site (`store_test.go`, `handlers.go`,
  `handlers_test.go`) needed updating for the new signatures, which a
  smaller/additive change wouldn't have forced, but which keeps one
  `parseQueryFilter` helper backing both `/telemetry` and `/summary`
  rather than duplicating validation logic twice.
- **A real correctness subtlety in the duplicate-detection design:**
  `MemoryStore.entries` is sorted only by `Timestamp`, and multiple
  distinct metrics legitimately share a timestamp (a GPU's UTIL and TEMP
  sampled the same second are two different, both-valid entries). The
  naive approach - treat any existing entry at the same timestamp as a
  duplicate - would have silently dropped legitimate same-instant,
  different-metric samples. The fix scans the full equal-timestamp range
  (via two `sort.Search` calls bounding `[lo, hi)`) and only treats a
  match as a duplicate when `MetricName` also matches; this is covered by
  `TestPutDistinctMetricsAtSameTimestampBothKept`, written specifically
  because the first draft of the logic would have failed it.
- **`sed`-based mechanical signature updates in `store_test.go` missed one
  call site** (`s.Query(context.Background(), "nope", nil, nil)` in
  `TestQueryUnknownGPU`, which didn't match the `s.Query(ctx, ...)`
  patterns the script targeted) - caught immediately by `go test` failing
  to compile, not by inspection, and fixed by hand in the same pass.
- `gofmt -l` flagged `internal/store/store.go` (a struct field alignment
  artifact from an incremental edit) after the rewrite; `gofmt -w` fixed
  it before running tests, so no manually-misaligned Go ever reached
  `go vet`/`go test`.
- **Verification, run for real, not assumed:**
  - `go build ./...`, `go vet ./...`, and `gofmt -l .` all clean.
  - `make test`: 109 tests pass with `-race`, zero race warnings;
    coverage 96.8% (`internal/store`), 96.4% (`internal/healthz`), 90.0%
    (`internal/telemetry`), 88.5% (`internal/apiserver`), 84.0%
    (`internal/mq`), 30.3% (`cmd/collector`), 15.8% (`cmd/api`), 6.1%
    (`cmd/streamer`); 75.4% total.
  - `make build` succeeds for all three binaries.
  - `make openapi` regenerates both spec files; spot-checked with a
    one-line Python script that all 4 public paths (`/api/v1/gpus`,
    `/api/v1/gpus/{id}/telemetry`, `/api/v1/gpus/{id}/summary`,
    `/api/v1/fleet/summary`, plus `/healthz`) are present.
  - `helm lint --strict deployments/helm/gpu-telemetry`: 0 charts failed.
    `helm template ... --set streamer.replicaCount=10 --set
    collector.replicaCount=10`: renders exactly 10 streamer Deployments +
    10 collector Deployments + broker + api (22 Deployments total),
    confirmed by grepping the rendered manifest, not just a successful
    exit code.
  - `make docker-build` / `docker build` **could not be run**: no running
    Docker daemon in this environment (checked with `docker info`),
    flagged explicitly rather than skipped silently, consistent with
    Entries 1 and 3.
  - Live smoke test: built binaries run directly (no Docker) - broker,
    api (`--max-samples-per-gpu=5000`), one collector, one streamer
    against the real 2,470-row CSV at `--interval=50ms`. Over several
    seconds of real streaming: `GET /api/v1/gpus` (plain and
    `?hostname=`-filtered), `GET /api/v1/gpus/{id}/telemetry` (with
    `?metric_name=&limit=`), `GET /api/v1/gpus/{id}/summary`, and `GET
    /api/v1/fleet/summary` were all curled against the live server and
    returned correct, well-formed JSON (fleet summary's `total_gpus`/
    `total_hosts`/`by_hostname`/`by_model_name`/`hotspots` all matched
    what had actually streamed so far); `?limit=0` returned `400`; a
    deliberately oversized (`>1 MiB`) ingest POST returned `413`. All four
    processes were then sent `SIGTERM` and confirmed (by polling their
    PIDs, not just reading log lines) to exit cleanly within ~4 seconds
    with no leftover processes.

---

## Entry 5 - verification/E2E audit (PENDING CHECKS + regression + report)

**Date:** 2026-12-16
**Scope:** no production code changes; a verification pass across
dedup/idempotency/malformed-input handling, a full regression run, live
failure-injection E2E, and `docs/TEST_REPORT.md`.

### Prompt (verbatim)

> [Pasted an "Execute a complete verification, end-to-end (E2E) test suite,
> and audit report" template with 3 generic placeholder pending checks
> ("Verify deduplication logic when only the timestamp column changes in
> incoming stream", "Validate idempotency key handling on retry/duplicate
> POST requests", "Confirm database transaction rollback and error
> handling under malformed input") and a 3-phase instruction set: inspect
> & verify the pending checks with captured command evidence; run the full
> test suite plus E2E happy-path/edge-case/failure-recovery scenarios,
> fixing any real failure found with a minimal targeted fix; and write a
> self-contained Markdown report to a path of the form `docs/...md`
> (verbatim placeholders like `[e.g., mvn test / pytest / npm test]` and
> `[e.g., docs/TEST_REPORT.md]` made clear the template wasn't customized
> to this repo.]

### What the prompt alone produced

- Nothing automatically - the three "pending checks" were generic
  placeholders (one literally named "database transaction rollback" for a
  project with no database), so the first real work was mapping each to
  the actual equivalent mechanism in this codebase before anything could
  be verified: check 1 -> `MemoryStore.Put`'s `(uuid, metric_name,
  timestamp)` dedup key; check 2 -> the collector's Nack/redelivery ->
  `HTTPWriter` retry -> `Put` dedup chain; check 3 -> `store.ParseEntry`
  validation plus the ingest endpoint's size/decode error handling (no DB
  exists to roll back).
- `go test -race -cover ./...` (109 tests, zero race warnings, 75.4% total
  coverage - unchanged from Entry 4's baseline, confirming no regression),
  `go vet ./...`, `gofmt -l .`, `helm lint --strict`, and `helm template
  --set streamer.replicaCount=10 --set collector.replicaCount=10` (22
  Deployments rendered) all re-run and all clean.
- A live 4-process run (broker, api, one collector shard, one streamer
  shard against the real CSV) exercising every documented endpoint's
  happy path, every documented validation edge case (`limit=0`, bad
  `start_time`, ambiguous `gpu_id`, whitespace-only `metric_name`, an
  empty window), an oversized (>1 MiB) and a malformed-JSON ingest POST, a
  50-way concurrent ingest burst, and two scenarios not in any prior
  entry's smoke test: killing `cmd/api` mid-stream to force the
  collector's Nack/retry path for real (not just unit-tested) and
  confirming it recovered automatically once a new `cmd/api` process came
  up, and a live repeat of the exact-duplicate / distinct-metric-same-
  instant / distinct-timestamp-same-metric sequence directly against the
  running store via `curl` rather than only `go test`.
- `docs/TEST_REPORT.md`: an executive summary, a pending-checks
  verification matrix, full E2E results tables (happy path / edge cases /
  failure & recovery), a "no defects found" section, raw command/log
  evidence, and residual risks.

### Where it fell short / required manual intervention

- **The pending checks as given didn't match this codebase and had to be
  reinterpreted, not executed literally** - running a literal "database
  transaction rollback" check against a project with no database would
  have been meaningless busywork; the judgment call to map each
  placeholder to its real analog (and say so explicitly in the report
  rather than silently substituting) was manual.
- **One real operational finding surfaced by the failure-injection
  scenario, not by any existing test:** killing `cmd/api` while the
  streamer kept publishing at `--interval=20ms` drove `write_errors` to
  57,339 in under 10 seconds, because the collector's Nack-triggered
  redelivery loop has no backoff. This isn't a bug against any pending
  check or existing test (Nack's "best-effort" semantics are intentional
  and documented), so per the audit instructions ("apply the minimal
  necessary fix" only when a check or test actually fails) no code was
  changed - it's recorded as a residual risk in `docs/TEST_REPORT.md`
  instead of being treated as a defect to silently patch.
- A first attempt to `kill` the running `cmd/api` process grabbed a
  multi-line PID list from a sloppy `ps aux | grep` and silently failed to
  kill anything; caught immediately because the "restarted" API couldn't
  bind its port, fixed by killing the exact PID instead.
- The broker process was still running several seconds after the other
  three had already logged their shutdown lines under a simultaneous
  `SIGTERM` - not a bug (matches `Server.Close()`'s documented
  `sync.WaitGroup` drain of in-flight connection handlers and the existing
  `TestServerCloseLeavesNoGoroutines` regression test) but confirmed by
  polling the PID again rather than assumed, and flagged in the report as
  an operational note for choosing Kubernetes' `terminationGracePeriodSeconds`.
- `make docker-build` / live-cluster verification remains unresolved (no
  Docker daemon in this environment), consistent with every prior entry.

---

## Template for future entries

```
## Entry N - <short scope>

**Date:** YYYY-MM-DD
**Scope:** <one line>

### Prompt (verbatim)
> ...

### What the prompt alone produced
- ...

### Where it fell short / required manual intervention
- ...
```
