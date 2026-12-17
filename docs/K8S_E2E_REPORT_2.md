# Kubernetes End-to-End Report #2 — Cold-Start Fix, Regression Tests, Re-Verification

> **Point-in-time report.** This describes the repository at commit `ceea783` (2026-12-16),
> before the production pass (redelivery, consumer groups, HA, mTLS). Its
> numbers and "known limitations" are for that commit; README.md describes
> the current design.

> **Update (PROMPTS_LOG.md Entry 7):** §4's busy-loop finding below is
> now **fixed** (`mq.IsConnectionLost` + reconnect loops in
> `cmd/streamer`/`cmd/collector`), verified both via new regression tests
> and live by killing and replacing a broker mid-stream. The rest of this
> report is left as originally written, as the record of what this pass
> found at the time.

## 1. Executive Summary

**Status: PASS WITH ONE NEW FINDING** (the fix this round worked and is
verified; a different, more serious issue was found independently while
re-testing — see §4).

This report follows up on `docs/K8S_E2E_REPORT.md`, which found that a
fresh `helm install` crash-looped every streamer/collector pod twice
because they dialed the broker once with no retry. This round: (1) fixes
that race with a retry-with-backoff loop, (2) in writing the regression
test for it, **found and fixed a second, independent, more serious bug**
— a real deadlock in `internal/mq`'s `Server.Close()` — and (3)
re-deployed to a real Kubernetes cluster to confirm both fixes and
re-run the full scaling/self-healing/teardown matrix. Along the way, a
**new, more severe finding** turned up: a connection that drops *after*
the initial successful dial (e.g. the broker pod itself being replaced)
sends the collector into an uncapped busy-loop — ~283,000 log lines in 5
seconds, no backoff at all. That one is **not fixed** in this pass (out
of scope for "fix the cold-start race"); it's documented for your call.

| | |
|---|---|
| Date/time | 2026-12-16 |
| Cluster | the same `minikube` (v1.37.0, docker driver via Colima) from Report #1, torn down and rebuilt |
| `make test` | 158 tests (up from 109), `-race` clean, 75.9% total coverage (up from 75.4%) |
| New regression tests | 4: 2 for the cold-start retry (`cmd/streamer`, `cmd/collector`), 1 duplicated per package by the project's existing convention, 1 for the `Server.Close()` deadlock (`internal/mq`) |
| Fresh `helm install` | **0 restarts across all 8 pods** (was 6 pods crash-looping twice, ~50s) |
| Scale to 10/10 | 22 pods, 0 restarts (as in Report #1) |
| Scale to 2/2 | correctly pruned to 6 pods |
| Pod self-healing | collector ✓, API ✓ (as in Report #1); **broker pod deletion tested for the first time** — see §4 |

## 2. Fix #1: the cold-start race (as requested)

**What changed:** `cmd/streamer/main.go` and `cmd/collector/main.go` each
gained a `dialBrokerWithRetry(ctx, addr, label)` function: instead of
calling `mq.Dial` once and `log.Fatalf`-ing on failure, it retries with
capped exponential backoff (200ms → 400ms → … → 5s cap) until it
connects or `ctx` is cancelled (SIGINT/SIGTERM). The process now stays
alive and **not-ready** (the existing `/healthz` readiness probe already
reports `503` until `health.SetReady(true)` is called, which now happens
only after a successful connection) instead of exiting and relying on
Kubernetes' restart-backoff.

**Tests added** (`cmd/streamer/main_test.go`, `cmd/collector/main_test.go`,
identical bodies per this project's existing duplication convention — see
`validateShardCount`):
- `TestDialBrokerWithRetrySucceedsOnceBrokerComesUp` — broker starts
  listening 150ms late; dial must still succeed.
- `TestDialBrokerWithRetryStopsOnContextCancellation` — nothing ever
  listens; a cancelled `ctx` must abort the retry loop promptly (not
  hang), returning `ctx.Err()`.

**Live verification** (fresh `helm install`, same conditions that
originally crash-looped):

```text
$ kubectl get pods -n gpu-telemetry -o "custom-columns=NAME:...,RESTARTS:..."
# all 8 pods, RESTARTS = 0

$ kubectl logs deploy/gpu-telemetry-gpu-telemetry-streamer-0
streamer[...]: streaming 880/2470 rows (shard 0/3) ...
streamer: connect to broker ... (attempt 1): connection refused; retrying in 200ms
streamer: connect to broker ... (attempt 2): connection refused; retrying in 400ms
streamer: connect to broker ... (attempt 3): connection refused; retrying in 800ms
# (then connects - no further retry lines, pod stays Running throughout)
```

`kubectl get events` showed only ordinary transient `Unhealthy` (readiness
`503`) events during that ~1.4s window — no `BackOff`/`Started` restart
cycles, confirming the crash-loop from Report #1 is gone.

## 3. Fix #2: a real deadlock in `Server.Close()` (found while testing Fix #1, not asked for — fixed because it's a correctness bug in the core library)

While writing the regression test above, the **first version** of
`TestDialBrokerWithRetrySucceedsOnceBrokerComesUp` hung for the full Go
test timeout (reproduced twice, isolated with `-timeout 20s`). The
goroutine dump pinned it precisely:

```text
goroutine 5 [sync.WaitGroup.Wait]:
  gputelemetry/internal/mq.(*Server).Close(...)
    .../internal/mq/server.go:96
  gputelemetry/cmd/streamer.TestDialBrokerWithRetrySucceedsOnceBrokerComesUp(...)

goroutine 49 [IO wait]:
  net/rpc.(*Server).ServeConn(...)
    (blocked reading the next request header, forever)
```

**Root cause** (`internal/mq/server.go`, `acceptLoop`): a connection is
registered into `s.conns` *after* `Accept()` returns. `Close()` closes
every connection it finds in `s.conns` at the single moment it takes the
lock, then never looks again (`sync.Once`). If a connection's TCP
handshake completes (so the client's `Dial` already returns success) and
`Close()` runs its one-pass closing loop *before* that connection
finishes registering, `Close()` never closes it — its `ServeConn`
goroutine blocks reading forever, and `Close()`'s own `wg.Wait()` blocks
forever waiting for that goroutine. **This is a genuine deadlock
reachable in production**: anything that closes the broker (a pod
delete, a `helm uninstall`, a rolling update) at the same moment a new
client is mid-connect could hang the broker process on shutdown
indefinitely.

**Fix:** `acceptLoop` now re-checks `s.closed` immediately after
registering each connection, and self-closes it if `Close()` has already
run. A happens-before argument via the shared `connMu` mutex guarantees
this catches the race in both orderings (see the comment in
`server.go` for the full argument).

**Regression test** (`internal/mq/rpc_test.go`):
`TestCloseDoesNotDeadlockOnLateIncomingConnection` reproduces the exact
timing (a late-appearing listener + an immediate `Close()` right after
the client connects). **Verified both ways**: reverted the fix via
`git stash` and re-ran the test — it failed with `"Server.Close()
deadlocked..."` in exactly 3s (its own timeout guard, not a real hang);
restored the fix and re-ran — passes.

```text
# without the fix:
--- FAIL: TestCloseDoesNotDeadlockOnLateIncomingConnection
    rpc_test.go:253: Server.Close() deadlocked on a connection accepted
    concurrently with Close()

# with the fix:
Go test: 1 passed in 1 packages
```

## 4. New finding: an uncapped busy-loop when a *live* connection drops (not fixed at the time — flagging for your call) — ***now fixed, see PROMPTS_LOG.md Entry 7***

**Severity: higher than the cold-start race.** Not fixed in this pass —
it's outside "fix the cold-start race," discovered while re-testing, and
documented here per the same judgment as Report #1's findings.

While re-running the full scenario matrix, this pass added a check
Report #1 never tried: **deleting the broker pod itself** (not just
streamer/collector pods) after the pipeline was already running.
Kubernetes replaced it in ~8 seconds, cleanly (no deadlock, confirming
§3's fix holds under real pod replacement too). But the collectors that
had already connected to the *old* broker pod never recover:

```text
$ kubectl logs deploy/gpu-telemetry-gpu-telemetry-collector-0 --tail=5
collector[...]: fetch partition 0: connection is shut down
collector[...]: fetch partition 0: connection is shut down
collector[...]: fetch partition 0: connection is shut down
... (repeating with no delay)

$ kubectl logs deploy/gpu-telemetry-gpu-telemetry-collector-0 --since=5s | wc -l
283662
```

**283,662 log lines in 5 seconds** — roughly 56,000/second, with zero
backoff, on a 2-vCPU cluster. This is a genuinely different bug from the
cold-start race: `dialBrokerWithRetry` (§2) only runs once, at startup,
before the first successful connection. Once connected, `cmd/collector`'s
`consumePartition` loop (`cmd/collector/main.go`) has no equivalent
retry/backoff for a connection that *later* breaks — it just calls
`consumer.Next(ctx)` in a tight `for` loop, and a dead connection makes
every call fail instantly, so the loop spins as fast as the CPU allows.
The pod's readiness probe stayed `true` throughout (it only reflects
startup state, not ongoing connection health), so Kubernetes had no
signal that this pod was doing no useful work. I stopped the affected
pod manually (`kubectl delete pod`) to keep the rest of this verification
pass from being skewed by the CPU/log pressure it was creating; the
replacement pod reconnected cleanly via §2's fix and produced zero log
lines over the same 5-second window.

**Recommendation, if you'd like this fixed too:** the same
`dialBrokerWithRetry`-style backoff, applied inside `consumePartition`'s
loop when `consumer.Next` fails with a connection-level error (as
opposed to a per-message error), would cap this. This would need
`internal/mq.RemoteConsumer`/`Client` to expose a way to distinguish "the
underlying connection died" from an ordinary fetch timeout, or for
`cmd/collector` to re-dial and recreate its consumers on that error -
a larger change than §2's fix, which is why it wasn't done unprompted
here.

## 5. Full Re-Verification Results

| Scenario | Result |
|---|---|
| `make test` | 158 tests, `-race` clean, 75.9% total coverage |
| Fresh `helm install` | 8/8 pods Running, **0 restarts** (was crash-looping) |
| `GET /api/v1/gpus`, hostname/model_name filters | 200, correct data |
| `GET .../telemetry` (limit, metric_name) | 200, correct data |
| `GET .../summary`, `GET /api/v1/fleet/summary` | 200, correct totals/hotspots |
| `limit=0` → 400, ambiguous `gpu_id` → 409 | both correct |
| Scale to 10/10 | 22 pods, **0 restarts** |
| Scale to 2/2 | correctly pruned to 6 pods |
| Delete a collector pod | self-healed, resumed its exact partition set |
| Delete the API pod | self-healed in ~8s; store reset as documented |
| **Delete the broker pod** (new this round) | broker itself recovered cleanly (§3's fix holds); **existing collectors did not** (§4) |
| `helm uninstall` | clean, no leftover pods |

## 6. What's still open

- ~~§4's busy-loop (reconnect-on-live-connection-loss)~~ — **fixed**, see
  PROMPTS_LOG.md Entry 7.
- `docker build`/registry-push to a real remote registry is still
  untested (images were built directly into minikube's daemon, as in
  Report #1) — out of scope for either report so far.
- Multi-node cluster behavior remains untested (minikube here is
  single-node, as in Report #1).

## 7. Files changed this pass

- `cmd/streamer/main.go`, `cmd/streamer/main_test.go`
- `cmd/collector/main.go`, `cmd/collector/main_test.go`
- `internal/mq/server.go`, `internal/mq/rpc_test.go`
- This document and (superseding its §7) `docs/K8S_E2E_REPORT.md`'s
  recommendation is now resolved for the cold-start race specifically;
  §4 above is new and separate.
