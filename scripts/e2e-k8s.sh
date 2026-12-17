#!/usr/bin/env bash
# End-to-end tests against a real Kubernetes cluster (CI runs this on a
# multi-node kind cluster with Calico, so NetworkPolicy is enforced).
#
#   scripts/e2e-k8s.sh basic        # the README install, as documented
#   scripts/e2e-k8s.sh production   # values-production.yaml + chaos + checks
#   scripts/e2e-k8s.sh soak MINUTES # production install under load with
#                                   # repeated failovers, then the no-loss check
#
# Prerequisites: kubectl/helm pointed at the cluster, the three images
# loadable by the cluster (CI: kind load), and for production/soak
# cert-manager installed (CI installs it). Every scenario uses its own
# namespace and deletes it at the end.
set -euo pipefail

CHART="$(cd "$(dirname "$0")/.." && pwd)/deployments/helm/gpu-telemetry"
SCENARIO="${1:-basic}"
NS="gpu-e2e-${SCENARIO}"
REL=gpu-telemetry
FULL="${REL}-gpu-telemetry"

log() { printf '\n=== %s\n' "$*"; }
fail() {
  printf 'FAIL: %s\n' "$*" >&2
  # Dump state here: the EXIT trap deletes the namespace right after.
  {
    kubectl -n "$NS" get pods,svc,endpointslices,leases -o wide
    kubectl -n "$NS" get events --sort-by=.lastTimestamp | tail -30
    for p in $(kubectl -n "$NS" get pods -o name); do
      echo "--- logs $p"; kubectl -n "$NS" logs "$p" --all-containers --tail=25 2>&1 | grep -v '"msg":"request"' | cut -c1-400
    done
  } >&2 || true
  exit 1
}

cleanup() {
  helm -n "$NS" uninstall "$REL" >/dev/null 2>&1 || true
  kubectl delete namespace "$NS" --wait=false >/dev/null 2>&1 || true
}
trap cleanup EXIT

# probe runs a one-off pod in the namespace (outside the release, so
# NetworkPolicy treats it as a stranger) and prints its output.
probe() {
  local name="probe-$RANDOM"
  kubectl -n "$NS" run "$name" --restart=Never --image=curlimages/curl:8.11.1 --quiet -i --rm --command -- sh -c "$1" 2>/dev/null || true
}

# scrape fetches /metrics from every pod of a component through
# port-forward and sums the named series.
scrape_sum() { # component port metric [https]
  local comp=$1 port=$2 name=$3 scheme=${4:-http} sum=0 v
  for pod in $(kubectl -n "$NS" get pods -l "app.kubernetes.io/component=$comp" --field-selector=status.phase=Running -o name); do
    kubectl -n "$NS" port-forward "$pod" 19999:"$port" >/dev/null 2>&1 &
    local pf=$!
    sleep 1.5
    v=$(curl -sk "$scheme://127.0.0.1:19999/metrics" | awk -v m="$name" '$1==m || index($1, m"{")==1 {s+=$2} END {printf "%.0f", s}')
    kill "$pf" >/dev/null 2>&1 || true
    wait "$pf" 2>/dev/null || true
    sum=$((sum + ${v:-0}))
  done
  echo "$sum"
}

wait_ready() {
  # Wait on the workloads' rollouts, not on a pod list: after an upgrade
  # the old ReplicaSet's pods are still terminating, and `kubectl wait pods`
  # fails with NotFound when one of the pods it listed disappears.
  local w
  for w in $(kubectl -n "$NS" get deploy,statefulset,daemonset -l "app.kubernetes.io/instance=$REL" -o name); do
    kubectl -n "$NS" rollout status "$w" --timeout="${1:-300s}" >/dev/null || fail "$w not ready"
  done
}

api_get() { # path -> body, via a port-forward to the api Service
  local scheme=$1 path=$2
  kubectl -n "$NS" port-forward "svc/${FULL}-api" 18080:8080 >/dev/null 2>&1 &
  local pf=$!
  sleep 2
  curl -sk "${CURL_AUTH[@]}" "$scheme://127.0.0.1:18080$path" || true
  kill "$pf" >/dev/null 2>&1 || true
  wait "$pf" 2>/dev/null || true
}

CURL_AUTH=()

basic() {
  log "basic: README install (3 streamers, 3 collectors, persistence on)"
  kubectl create namespace "$NS" >/dev/null
  helm -n "$NS" install "$REL" "$CHART" --set streamer.replicaCount=3 --set collector.replicaCount=3 --wait --timeout 5m >/dev/null
  wait_ready
  sleep 30
  local gpus
  gpus=$(api_get http /api/v1/gpus | python3 -c 'import json,sys; print(len(json.load(sys.stdin)))')
  [ "${gpus:-0}" -gt 0 ] || fail "no GPUs served"
  echo "gpus served: $gpus"
  for p in /healthz /livez /api/v1/fleet/summary /metrics; do
    code=$(kubectl -n "$NS" port-forward "svc/${FULL}-api" 18080:8080 >/dev/null 2>&1 & pf=$!; sleep 2; curl -s -o /dev/null -w '%{http_code}' "http://127.0.0.1:18080$p"; kill $pf >/dev/null 2>&1)
    [ "$code" = 200 ] || fail "$p returned $code"
  done
  log "basic: scale to 10/10 with --reset-then-reuse-values"
  helm -n "$NS" upgrade "$REL" "$CHART" --reset-then-reuse-values --set streamer.replicaCount=10 --set collector.replicaCount=10 --wait --timeout 5m >/dev/null
  wait_ready
  echo "pods: $(kubectl -n "$NS" get pods --no-headers | grep -c Running) running"
  echo "PASS basic"
}

install_production() {
  kubectl create namespace "$NS" >/dev/null
  # A CA issuer for the internal certificate (cert-manager is installed by CI).
  kubectl -n "$NS" apply -f - >/dev/null <<EOF
apiVersion: cert-manager.io/v1
kind: Issuer
metadata: {name: selfsigned}
spec: {selfSigned: {}}
---
apiVersion: cert-manager.io/v1
kind: Certificate
metadata: {name: e2e-ca}
spec:
  isCA: true
  commonName: e2e-ca
  secretName: e2e-ca
  issuerRef: {name: selfsigned, kind: Issuer}
---
apiVersion: cert-manager.io/v1
kind: Issuer
metadata: {name: ca-issuer}
spec: {ca: {secretName: e2e-ca}}
EOF
  kubectl -n "$NS" wait --for=condition=Ready certificate/e2e-ca --timeout=120s >/dev/null
  # The production overlay, adapted to kind: CSV streamers instead of the
  # dcgm DaemonSet (no GPUs here), no PrometheusRule CRD consumer needed,
  # smaller resources, the standard storage class.
  helm -n "$NS" install "$REL" "$CHART" -f "$CHART/values-production.yaml" \
    --set tls.certManager.issuerRef.kind=Issuer --set tls.certManager.issuerRef.name=ca-issuer \
    --set streamer.source=csv --set streamer.replicaCount=3 --set pipeline.interval=20ms \
    --set metrics.prometheusRule.enabled=false \
    --set collector.autoscaling.enabled=false --set collector.replicaCount=3 \
    --set broker.resources.requests.cpu=100m --set broker.resources.requests.memory=128Mi \
    --set collector.resources.requests.cpu=50m --set api.resources.requests.cpu=100m --set api.resources.requests.memory=256Mi \
    --set api.persistence.size=1Gi --set api.drainDelaySeconds=2 \
    --wait --timeout 8m >/dev/null || fail "production install"
  wait_ready 480s
  KEY=$(kubectl -n "$NS" get secret "${FULL}-api-auth" -o jsonpath='{.data.api-key}' | base64 -d)
  CURL_AUTH=(-H "X-API-Key: $KEY")
}

leader_of() { # component -> pod name of the current leader
  # Holder identities are "<pod>_<process nonce>" (see ha.ProcessIdentity).
  local lease=${FULL}-$1 holder
  holder=$(kubectl -n "$NS" get lease "$lease" -o jsonpath='{.spec.holderIdentity}')
  echo "${holder%%_*}"
}

# no_loss scrapes how many rows the streamers report as published, stops
# them, lets the pipeline drain, and checks that every one of those rows is
# in the api's store: stored >= published. (Rows published after the scrape
# only add to stored; redeliveries and failover duplicates are deduplicated
# by the store, so they can't inflate it.)
no_loss() {
  log "no-loss check"
  local pub fail stored
  pub=$(scrape_sum streamer 8081 gpu_telemetry_streamer_published_total)
  fail=$(scrape_sum streamer 8081 gpu_telemetry_streamer_publish_failures_total)
  [ "${pub:-0}" -gt 0 ] || fail "streamers report nothing published"
  for d in $(kubectl -n "$NS" get deploy -l app.kubernetes.io/component=streamer -o name); do kubectl -n "$NS" scale "$d" --replicas=0 >/dev/null; done
  local i pending=unknown
  for i in $(seq 1 60); do
    pending=$(scrape_sum broker 8081 gpu_telemetry_broker_pending_messages)
    [ "$pending" = 0 ] && break
    sleep 5
  done
  [ "$pending" = 0 ] || fail "broker never drained (pending=$pending)"
  sleep 5
  stored=$(api_get https /metrics | awk '$1=="gpu_telemetry_api_retained_entries"{printf "%.0f", $2}')
  echo "published=$pub publish_failures=$fail stored=$stored"
  [ "${stored:-0}" -ge "$pub" ] || fail "LOST DATA: stored $stored < published $pub"
  for d in $(kubectl -n "$NS" get deploy -l app.kubernetes.io/component=streamer -o name); do kubectl -n "$NS" scale "$d" --replicas=1 >/dev/null; done
}

security_checks() {
  log "security: NetworkPolicy and mutual TLS"
  local out
  out=$(probe "nc -z -w 3 ${FULL}-broker 9090 && echo open || echo blocked")
  [[ "$out" == *blocked* ]] || fail "broker MQ port reachable from a non-release pod: $out"
  out=$(probe "nc -z -w 3 ${FULL}-api-0.${FULL}-api-headless 8090 && echo open || echo blocked")
  [[ "$out" == *blocked* ]] || fail "api replication port reachable from a non-release pod: $out"
  out=$(probe "curl -sk -o /dev/null -w '%{http_code}' -X POST -d '[]' https://${FULL}-api:8080/internal/v1/telemetry")
  [[ "$out" == *401* ]] || fail "ingest without a client certificate: $out"
  out=$(probe "curl -s -o /dev/null -w '%{http_code}' --max-time 5 http://${FULL}-api:8080/healthz || true")
  [[ "$out" != *200* ]] || fail "api served plaintext HTTP with TLS enabled"
  out=$(probe "curl -sk -o /dev/null -w '%{http_code}' https://${FULL}-api:8080/api/v1/gpus")
  [[ "$out" == *401* ]] || fail "public API without credentials: $out"
  echo "broker port blocked, replication port blocked, ingest 401 without client cert, plaintext refused, public API 401 without key"
}

# check_broker_endpoint: the selector-less broker Service must route to
# exactly the current leader's pod IP (the leader maintains the slice).
check_broker_endpoint() {
  local leader ip got
  leader=$(leader_of broker)
  ip=$(kubectl -n "$NS" get pod "$leader" -o jsonpath='{.status.podIP}')
  for _ in $(seq 1 15); do
    got=$(kubectl -n "$NS" get endpointslice "${FULL}-broker-leader" -o jsonpath='{.endpoints[*].addresses[*]}' 2>/dev/null || true)
    [ "$got" = "$ip" ] && { echo "broker Service -> leader $leader ($ip)"; return; }
    sleep 2
  done
  fail "broker EndpointSlice points at '$got', leader $leader is $ip"
}

chaos() {
  log "chaos: kill the broker leader"
  local old new
  old=$(leader_of broker)
  kubectl -n "$NS" delete pod "$old" --grace-period=0 --force >/dev/null 2>&1
  for _ in $(seq 1 30); do new=$(leader_of broker); [ -n "$new" ] && [ "$new" != "$old" ] && break; sleep 2; done
  [ "$new" != "$old" ] || fail "no broker failover"
  echo "broker leader $old -> $new"
  check_broker_endpoint
  sleep 20

  log "chaos: kill the api leader"
  old=$(leader_of api)
  kubectl -n "$NS" delete pod "$old" --grace-period=0 --force >/dev/null 2>&1
  for _ in $(seq 1 30); do new=$(leader_of api); [ -n "$new" ] && [ "$new" != "$old" ] && break; sleep 2; done
  [ "$new" != "$old" ] || fail "no api failover"
  echo "api leader $old -> $new"
  sleep 20

  log "chaos: crash a collector (no graceful shutdown)"
  local c
  c=$(kubectl -n "$NS" get pods -l app.kubernetes.io/component=collector -o name | head -1)
  kubectl -n "$NS" delete "$c" --grace-period=0 --force >/dev/null 2>&1
  echo "killed $c"
  sleep 30
  wait_ready 300s
}

production() {
  log "production: install values-production.yaml (mTLS via cert-manager, NetworkPolicy, broker HA, api HA x3, collector groups)"
  install_production
  kubectl -n "$NS" get pods -o wide
  sleep 30
  local gpus
  gpus=$(api_get https /api/v1/gpus | python3 -c 'import json,sys; print(len(json.load(sys.stdin)))')
  [ "${gpus:-0}" -gt 0 ] || fail "no GPUs served"
  echo "gpus served: $gpus; broker leader $(leader_of broker); api leader $(leader_of api)"
  check_broker_endpoint
  security_checks
  chaos
  no_loss
  echo "PASS production"
}

soak() {
  local minutes=${2:-10}
  log "soak: $minutes minutes under load with a failover every ~2 minutes"
  install_production
  local end=$(( $(date +%s) + minutes * 60 )) round=0
  while [ "$(date +%s)" -lt "$end" ]; do
    sleep 100
    round=$((round + 1))
    case $((round % 3)) in
      1) kubectl -n "$NS" delete pod "$(leader_of broker)" >/dev/null 2>&1; echo "round $round: graceful broker leader restart" ;;
      2) kubectl -n "$NS" delete pod "$(leader_of api)" --grace-period=0 --force >/dev/null 2>&1; echo "round $round: api leader crash" ;;
      0) kubectl -n "$NS" delete "$(kubectl -n "$NS" get pods -l app.kubernetes.io/component=collector -o name | head -1)" --grace-period=0 --force >/dev/null 2>&1; echo "round $round: collector crash" ;;
    esac
  done
  wait_ready 300s
  sleep 30
  no_loss
  local restarts
  restarts=$(kubectl -n "$NS" get pods -o jsonpath='{range .items[*]}{.status.containerStatuses[0].restartCount}{"\n"}{end}' | paste -sd+ - | bc)
  echo "container restarts during soak (excluding deliberately killed pods' replacements): $restarts"
  echo "PASS soak"
}

case "$SCENARIO" in
  basic) basic ;;
  production) production ;;
  soak) soak "$@" ;;
  *) echo "usage: $0 basic|production|soak [minutes]" >&2; exit 2 ;;
esac
