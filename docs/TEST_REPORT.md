# GPU Telemetry Pipeline — Verification & E2E Test Report

> **Point-in-time report.** This describes the repository at commit `04a1100` (2026-12-16),
> before the production pass (redelivery, consumer groups, HA, mTLS). Its
> numbers and "known limitations" are for that commit; README.md describes
> the current design.

## 1. Executive Summary

**Status: PASS WITH WARNINGS** (see "Residual Risks" — no defects found or
fixed; the warnings are operational observations surfaced by failure
injection, not correctness bugs).

| | |
|---|---|
| Date/time (UTC) | 2026-12-16 |
| Repo | `gpu-telemetry-pipeline` (Go module, stdlib-only) |
| Go version | `go1.27.2 darwin/arm64` |
| Helm | `v3.18.3` (available) |
| Docker daemon | **not available** in this environment (consistent with every prior `PROMPTS_LOG.md` entry) |
| Git state | no commits yet on `main`; all files staged/untracked |
| Test suite | `go test -race -cover ./...` — **all packages pass, zero race warnings** |
| Total coverage | 75.4% (unchanged from `PROMPTS_LOG.md` Entry 4 baseline) |
| Live E2E | broker + api + 1 collector + 1 streamer, run against the real 2,470-row sample CSV | 

The three pending checks supplied for this audit were given as generic
template placeholders (e.g. "database transaction rollback" — this project
has no database). They are mapped below to the real, equivalent mechanisms
in this codebase: store-level deduplication, collector→API retry
idempotency, and malformed/invalid-input handling. No production code was
modified — every check already had correct behavior backed by passing
tests, confirmed again here by live execution against the running
binaries.

## 2. Pending Checks Verification Matrix

| # | Check (as given → mapped to) | Test method | Expected behavior | Actual output / evidence | Status |
|---|---|---|---|---|---|
| 1 | "Verify deduplication logic when only the timestamp column changes in incoming stream" → `MemoryStore.Put`'s `(uuid, metric_name, timestamp)` dedup key | Unit tests `TestPutIsIdempotentOnRetry`, `TestPutDistinctMetricsAtSameTimestampBothKept`, `TestMaxSamplesPerGPUEvictsOldest` (`internal/store/store_test.go`); live `POST /internal/v1/telemetry` sequence (§4.2) | A sample with a *new* timestamp for the same `(uuid, metric_name)` is appended as a distinct entry, not merged/overwritten; only an *identical* `(uuid, metric_name, timestamp)` triple is treated as a duplicate | Live test: 4 POSTs (1 exact retry, 1 distinct metric at the same instant, 1 same metric at a new timestamp) → store held exactly 3 entries, `sample_count: 3`; the new-timestamp sample showed up as its own entry (`value: 20`) alongside the original (`value: 10`), not merged | **PASS** |
| 2 | "Validate idempotency key handling on retry/duplicate POST requests" → collector Nack→redelivery→`HTTPWriter` retry→`MemoryStore.Put` dedup chain | Unit test `TestPutIsIdempotentOnRetry`; `cmd/collector`'s Ack/Nack design (`consumePartition`, doc comment at `cmd/collector/main.go:157-165`); live downstream-outage injection (§4.3) | A collector resending the same sample (e.g. after a lost ack, or after the API was briefly unreachable) must not double-count `SampleCount` or duplicate the entry | Live test: identical `(uuid, metric_name, timestamp)` POSTed twice → 1 stored entry (second write's value won), `sample_count` incremented once, not twice. Separately, killing and restarting `cmd/api` mid-stream caused the collector to log `store write failed ... connection refused` and `Nack` every affected message, but it kept running and resumed successful writes the instant the new API process came up — no manual restart needed | **PASS** |
| 3 | "Confirm database transaction rollback and error handling under malformed input" → there is no database in this design (`internal/store.MemoryStore` is in-process); mapped to `store.ParseEntry` validation + ingest-endpoint input handling | Unit tests `TestParseEntryRejectsNaNInfSoJSONMarshalCannotFail` and friends (`internal/store/entry_test.go`); `TestConsumePartitionDropsMalformedWithoutRedelivery` (`cmd/collector`); live malformed/oversized ingest POSTs (§4.4) | Malformed CSV rows (missing uuid/metric_name, bad timestamp/value, NaN/Inf) are rejected and **Acked** (dropped, not redelivered, to avoid livelock) rather than crashing the collector; a malformed or oversized HTTP ingest body returns `400`/`413`, never a panic or a corrupted store write | Live test: a >1 MiB ingest POST → `413 {"error":"http: request body too large"}`; a non-JSON body → `400` with the decode error; `GET` on the POST-only ingest route → `405`. All three handled without the API process logging a panic or exiting | **PASS** |

## 3. End-to-End Test Results

Pipeline under test: `bin/collector --role=broker` (4 partitions) +
`bin/api --max-samples-per-gpu=500` + one `bin/collector --role=collector`
shard + one `bin/streamer` shard, replaying
`data/dcgm_metrics_20261216_current_date.csv` at `--interval=20ms`.

### 3.1 Happy path

| Scenario | Input | Assertion | Result |
|---|---|---|---|
| Health checks, all 4 processes | `GET :19190/healthz`, `:18080/healthz`, `:19191/healthz`, `:19192/healthz` | all `200` within 3s of start | **PASS** — all `200` |
| List GPUs | `GET /api/v1/gpus` | `200`, non-empty array | **PASS** — `200`, 247 distinct GPUs |
| List GPUs, hostname filter | `GET /api/v1/gpus?hostname=mtv5-dgx1-hgpu-020` | `200` | **PASS** |
| List GPUs, model_name filter | `GET /api/v1/gpus?model_name=NVIDIA+H100+80GB+HBM3` | `200` | **PASS** |
| Telemetry with limit | `GET /api/v1/gpus/{uuid}/telemetry?limit=3` | `200`, exactly 3 entries, ascending by time | **PASS** — 3 entries, timestamps `12:26:48 → 12:26:52 → 12:26:57` |
| Telemetry, metric_name + limit | `GET .../telemetry?metric_name=DCGM_FI_DEV_GPU_UTIL&limit=5` | `200` | **PASS** |
| Per-GPU summary | `GET /api/v1/gpus/{uuid}/summary` | `200`, per-metric count/min/max/avg/latest | **PASS** — 4 metrics, correct counts |
| Fleet summary | `GET /api/v1/fleet/summary` | `200`, totals + hotspots populated | **PASS** — `total_gpus:247`, `total_hosts:31`, `total_samples:891`, 3 hotspots, one per key metric |

### 3.2 Edge cases (boundary / validation)

| Scenario | Input | Expected | Result |
|---|---|---|---|
| Zero limit | `?limit=0` | `400` | **PASS** — `400 "invalid limit \"0\": must be > 0"` |
| Non-integer limit | `?limit=abc` | `400` | **PASS** — `400` |
| Unknown GPU id | `GET /api/v1/gpus/does-not-exist/telemetry` | `404` | **PASS** — `404 "gpu not found"` |
| Ambiguous gpu_id | `GET /api/v1/gpus/0/telemetry` (shared by every host's "gpu 0") | `409` | **PASS** — `409 "...query by uuid instead"` |
| start_time after end_time | both set, start > end | `400` | **PASS** |
| Malformed start_time | `start_time=not-a-date` | `400` with parse detail | **PASS** |
| Whitespace-only metric_name | `metric_name=%20%20` | treated as absent → `200` | **PASS** |
| Window matching nothing | a window from year 2000 | `200` + `[]`, not an error | **PASS** — `200 []` |
| Duplicate retry (exact `(uuid, metric_name, timestamp)`) | two identical ingest POSTs | second overwrites in place, no double count | **PASS** (see §2, check 2) |
| Distinct metric, same instant | two POSTs, same uuid+timestamp, different metric_name | both kept | **PASS** — 2 entries retained |
| Same metric, new timestamp | two POSTs, same uuid+metric_name, different timestamp | both kept as distinct entries | **PASS** |
| Burst / concurrency | 50 concurrent ingest POSTs fired in parallel at the same API instance | all accepted, no corruption/crash | **PASS** — 50/50 `202`, confirmed consistent with `-race`-clean `TestConcurrentPutIsRace`/`TestMaxSamplesPerGPUUnderRace` |

### 3.3 Failure & recovery

| Scenario | Steps | Expected | Result |
|---|---|---|---|
| Oversized ingest body | POST ~2 MB JSON body to `/internal/v1/telemetry` | `413`, body rejected before full decode | **PASS** — `413 {"error":"http: request body too large"}` |
| Malformed JSON ingest body | POST `not json` | `400`, no panic | **PASS** — `400` with decode error |
| Wrong method on ingest route | `GET /internal/v1/telemetry` | `405` | **PASS** |
| Downstream (API) unavailable | `kill -9` the running `cmd/api` process while streamer/collector keep running | collector logs write failures and Nacks affected messages; collector process itself does not crash | **PASS** — collector logged `store write failed ... connection refused` per message and kept running; broker/streamer unaffected |
| Downstream recovery | restart `cmd/api` on the same address, no changes to collector/streamer | collector resumes successful writes automatically, no restart needed; store repopulates | **PASS** — new API instance went `200` on `/healthz` within 3s and `GET /api/v1/gpus` returned 247 GPUs again shortly after, with no collector restart |
| Clean shutdown, all 4 processes | `SIGTERM` broker, api, collector, streamer simultaneously | each logs a shutdown line and exits; no leftover processes | **PASS** — streamer: `shutting down after publishing 5749 messages`; collector: `shutting down (processed=5749 malformed=0 write_errors=57339)`; api: `api: shutting down`; broker: `broker: shutting down`. All 4 PIDs gone within ~9s of the signal (see §5 residual note on broker drain time) |

## 4. Defects Found & Fixes Applied

**None.** Every pending check and every E2E scenario above passed against
the existing code; no production logic was modified during this audit.

## 5. Logs & Command Evidence

```text
$ make test
ok  	gputelemetry/cmd/api	1.671s	coverage: 15.8% of statements
ok  	gputelemetry/cmd/collector	2.613s	coverage: 30.3% of statements
ok  	gputelemetry/cmd/streamer	2.632s	coverage: 6.1% of statements
ok  	gputelemetry/internal/apiserver	3.115s	coverage: 88.5% of statements
ok  	gputelemetry/internal/healthz	3.610s	coverage: 96.4% of statements
ok  	gputelemetry/internal/mq	9.793s	coverage: 84.0% of statements
ok  	gputelemetry/internal/store	5.079s	coverage: 96.8% of statements
ok  	gputelemetry/internal/telemetry	4.564s	coverage: 90.0% of statements
total: 75.4%
```

```text
$ go vet ./...          # clean, no output
$ gofmt -l .            # clean, no output
$ helm lint --strict deployments/helm/gpu-telemetry
1 chart(s) linted, 0 chart(s) failed
$ helm template ... --set streamer.replicaCount=10 --set collector.replicaCount=10 | grep -c '^kind: Deployment'
22
```

```text
# live dedup/idempotency sequence (§2 check 1 & 2), final GET on the test GPU:
[
  {"timestamp":"2026-12-16T13:00:00Z","metric_name":"DCGM_FI_DEV_GPU_UTIL","value":10,...},
  {"timestamp":"2026-12-16T13:00:00Z","metric_name":"DCGM_FI_DEV_GPU_TEMP","value":55,...},
  {"timestamp":"2026-12-16T13:00:05Z","metric_name":"DCGM_FI_DEV_GPU_UTIL","value":20,...}
]
# summary: sample_count: 3 (4 POSTs sent, 1 was a true duplicate retry -> not double-counted)
```

```text
# downstream-outage injection (§3.3)
collector[...]: store write failed for gpu GPU-...: store: ingest request:
  Post "http://localhost:18080/internal/v1/telemetry": dial tcp [::1]:18080: connect: connection refused
...
# after api restart, within ~3s:
GET /api/v1/gpus -> 200, 247 GPUs
```

```text
# shutdown sequence (§3.3)
streamer: shutting down after publishing 5749 messages
collector: shutting down (processed=5749 malformed=0 write_errors=57339)
api: shutting down
broker: shutting down
```

## 6. Residual Risks & Sign-off Notes

- **No backoff on Nack-triggered retries.** During the simulated API
  outage, `write_errors` climbed to 57,339 in under 10 seconds because the
  collector's Nack→redelivery loop (`internal/mq`) retries immediately with
  no delay. This is consistent with the documented design (`Nack` is
  "best-effort" redelivery, not exactly-once), and it did not crash or
  deadlock anything, but a real, sustained downstream outage would produce
  a very high request/log rate against a recovering API. Worth adding a
  retry backoff on repeated Nacks if this is hardened for production — not
  implemented here since it's a new capability, not a fix to a failed
  check.
- **API restart loses in-memory state** (already documented in `README.md`
  under "Known limitations" / "Availability") — reconfirmed live: the
  handful of test entries POSTed just before the kill were gone after
  restart, and the GPU count only recovered because the streamer kept
  re-publishing. No change recommended; this is this project's accepted
  single-point-of-failure trade-off for an in-memory store.
- **Broker shutdown can take longer than the other three processes** under
  simultaneous `SIGTERM` (observed here: broker was still alive a few
  seconds after collector/streamer/api had already exited and logged their
  shutdown lines). This matches `Server.Close()`'s documented behavior
  (waits via `sync.WaitGroup` for the accept loop and every connection
  handler, including any in-flight long-poll fetch, to actually return) and
  `internal/mq/rpc_test.go`'s `TestServerCloseLeavesNoGoroutines` — not a
  bug, but worth factoring into a Kubernetes `terminationGracePeriodSeconds`
  choice for the broker Deployment specifically.
- **Docker image build and live-cluster deployment remain unverified** in
  this environment — no Docker daemon available, consistent with every
  prior `PROMPTS_LOG.md` entry. `helm lint --strict` and `helm template`
  (verified at `replicaCount=10`/`10`, rendering the expected 22
  Deployments) continue to stand in for it.
- **`cmd/api`/`cmd/streamer` coverage remain low** (15.8%/6.1%) by design —
  their `main()` binds real sockets and blocks on OS signals, and is
  exercised by this report's live smoke test rather than mocked; see
  `README.md`'s coverage table for the full per-package breakdown.
- No code changes were needed or made during this audit; sign-off is for
  the pipeline **as it currently stands**, uncommitted, on `main`.
