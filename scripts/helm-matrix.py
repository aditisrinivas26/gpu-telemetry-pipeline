#!/usr/bin/env python3
"""Render the Helm chart across every combination of its major options and
check each render for structural invariants, then (unless --no-server)
validate it against a live API server's schemas with
`kubectl apply --dry-run=server` (nothing is created).

Usage: scripts/helm-matrix.py [--no-server] [--crds]
  --crds  also server-validate CRD kinds (cert-manager Certificate,
          Prometheus Operator PrometheusRule, KEDA ScaledObject); requires
          those CRDs installed (CI installs them).
"""
import concurrent.futures as cf
import itertools
import os
import subprocess
import sys

import yaml

CHART = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "deployments", "helm", "gpu-telemetry")
CRD_KINDS = {"Certificate", "PrometheusRule", "ScaledObject"}
SERVER = "--no-server" not in sys.argv
CRDS = "--crds" in sys.argv


def combos():
    dims = itertools.product(
        [True, False],            # persistence
        [True, False],            # auth (+oidc)
        ["off", "mtls"],          # envoy
        [True, False],            # networkPolicy
        [True, False],            # internal tls
        [True, False],            # broker ha
        [True, False],            # api ha
        ["static", "group"],      # collector mode
        ["csv", "dcgm"],          # streamer source
    )
    for i, (persist, auth, envoy, np, tls, bha, aha, cmode, src) in enumerate(dims):
        reps = 10 if i % 3 == 0 else 1
        a = [f"api.persistence.enabled={str(persist).lower()}", f"networkPolicy.enabled={str(np).lower()}",
             f"streamer.replicaCount={reps}", f"collector.replicaCount={reps}",
             f"collector.mode={cmode}", f"streamer.source={src}"]
        if auth:
            a += ["api.auth.enabled=true", "api.oidc.enabled=true", "api.oidc.issuer=https://idp.example.com/r",
                  "api.oidc.audience=gpu-telemetry-api"]
        if envoy == "mtls":
            a += ["api.envoy.enabled=true", "api.envoy.tls.enabled=true", "api.envoy.tls.secretName=edge-tls",
                  "api.envoy.tls.requireClientCert=true"]
        if tls:
            a += ["tls.enabled=true"] + (["tls.certManager.enabled=true", "tls.certManager.issuerRef.name=ca"] if i % 2 else ["tls.secretName=internal-tls"])
        if bha:
            a += ["broker.ha.enabled=true"]
        if aha:
            a += ["api.ha.enabled=true", "api.replicaCount=3"]
        if cmode == "group" and i % 2:
            a += ["collector.autoscaling.enabled=true", "collector.autoscaling.maxReplicas=10"]
        if i % 5 == 0:
            a += ["metrics.prometheusRule.enabled=true", "blueGreen.slot=blue"]
        if cmode == "group" and i % 7 == 0:
            a += ["collector.autoscaling.keda.enabled=true"]
        yield dict(persist=persist, auth=auth, envoy=envoy, np=np, tls=tls, bha=bha, aha=aha, cmode=cmode, src=src,
                   reps=reps, router=False), a
    for envoy in (False, True):
        yield dict(router=True, envoy="mtls" if envoy else "off"), ["blueGreen.routerOnly=true"] + (["api.envoy.enabled=true"] if envoy else [])


def check(c, docs):
    errs = []
    if any(not isinstance(d, dict) or "apiVersion" not in d or "kind" not in d for d in docs):
        return ["document without apiVersion/kind"]
    kinds = lambda k: [d for d in docs if d["kind"] == k]
    if c["router"]:
        return [] if [d["kind"] for d in docs] == ["Service"] else [f"router rendered {[d['kind'] for d in docs]}"]
    workloads = kinds("Deployment") + kinds("StatefulSet") + kinds("DaemonSet")
    by = lambda comp: [w for w in workloads if w["spec"]["template"]["metadata"]["labels"].get("app.kubernetes.io/component") == comp]
    api, broker, coll, stream = by("api"), by("broker"), by("collector"), by("streamer")
    if len(api) != 1 or len(broker) != 1:
        return [f"api={len(api)} broker={len(broker)} workloads"]
    api, broker = api[0], broker[0]
    if c["aha"] != (api["kind"] == "StatefulSet"):
        errs.append("api workload kind")
    if c["aha"] and api["spec"]["replicas"] != 3:
        errs.append("api ha replicas")
    if broker["spec"]["replicas"] != (2 if c["bha"] else 1):
        errs.append("broker replicas")
    if c["cmode"] == "static" and len(coll) != c["reps"]:
        errs.append(f"static collectors {len(coll)}")
    if c["cmode"] == "group" and len(coll) != 1:
        errs.append("group collector deployments")
    if c["src"] == "dcgm" and (len(stream) != 1 or stream[0]["kind"] != "DaemonSet"):
        errs.append("dcgm streamer daemonset")
    if c["src"] == "csv" and len(stream) != c["reps"]:
        errs.append("csv streamers")
    if (c["bha"] or c["aha"]) != bool(kinds("Role")):
        errs.append("rbac presence")
    bsvc = [d for d in kinds("Service") if d["metadata"]["name"].endswith("-broker")][0]
    if c["bha"] == ("selector" in bsvc["spec"]):
        errs.append("broker Service selector (HA must be selector-less, leader-managed)")
    if c["bha"]:
        rules = kinds("Role")[0]["rules"]
        if not any("endpointslices" in r["resources"] for r in rules):
            errs.append("HA broker Role lacks endpointslices")
    if c["persist"] and not c["aha"] and len(kinds("PersistentVolumeClaim")) != 1:
        errs.append("pvc")
    if c["aha"] and kinds("PersistentVolumeClaim"):
        errs.append("standalone pvc rendered in ha mode")
    if c["aha"] and c["persist"] and not api["spec"].get("volumeClaimTemplates"):
        errs.append("ha api without volumeClaimTemplates")
    for w in workloads:
        ps = w["spec"]["template"]["spec"]
        name = w["metadata"]["name"]
        vols = {v["name"] for v in ps.get("volumes", [])}
        for x in ps["containers"]:
            sc = x.get("securityContext", {})
            if not sc.get("readOnlyRootFilesystem") or sc.get("allowPrivilegeEscalation") is not False:
                errs.append(f"{name}/{x['name']}: security context")
            if x["name"] == "envoy":
                continue
            args = " ".join(x.get("args", []))
            if c["tls"] != ("--tls-cert-file=" in args):
                errs.append(f"{name}: tls args")
            mounts = {m["name"] for m in x.get("volumeMounts", [])}
            if c["tls"] and ("internal-tls" not in mounts or "internal-tls" not in vols):
                errs.append(f"{name}: tls volume")
            if "--ha-lease=" in args and not ps.get("serviceAccountName"):
                errs.append(f"{name}: ha without service account")
        if "terminationGracePeriodSeconds" not in ps:
            errs.append(f"{name}: grace")
    if c["tls"]:
        for x in api["spec"]["template"]["spec"]["containers"]:
            if x["name"] == "api" and x["readinessProbe"]["httpGet"].get("scheme") != "HTTPS":
                errs.append("api probes not https with tls")
    if c["np"]:
        for p in kinds("NetworkPolicy"):
            for rule in p["spec"].get("ingress", []):
                if "from" not in rule and not all(pt["port"] == "health" for pt in rule["ports"]):
                    errs.append(f"{p['metadata']['name']}: allow-all rule")
    return errs


def run(item):
    c, a = item
    cmd = ["helm", "template", "t", CHART] + sum((["--set", x] for x in a), [])
    r = subprocess.run(cmd, capture_output=True, text=True)
    if r.returncode != 0:
        return c, a, ["render failed: " + r.stderr.strip()[:300]]
    docs = [d for d in yaml.safe_load_all(r.stdout) if d]
    errs = check(c, docs)
    if SERVER:
        keep = [d for d in docs if CRDS or d["kind"] not in CRD_KINDS]
        d = subprocess.run(["kubectl", "apply", "--dry-run=server", "-n", "default", "-f", "-"],
                           input=yaml.safe_dump_all(keep), capture_output=True, text=True)
        if d.returncode != 0:
            errs.append("server dry-run: " + d.stderr.strip()[:300])
    return c, a, errs


# Each invalid combination must fail the render with this message fragment.
MUST_FAIL = [
    (["broker.drainTimeoutSeconds=30"], "broker.drainTimeoutSeconds (30) must be less than"),
    (["api.drainDelaySeconds=20"], "must be less than api.terminationGracePeriodSeconds"),
    (["collector.batchSize=0"], "collector.batchSize must be between 1 and 1000"),
    (["blueGreen.slot=purple"], "blueGreen.slot must be"),
    (["api.oidc.enabled=true", "api.oidc.issuer=x"], "requires both api.oidc.issuer and api.oidc.audience"),
    (["api.envoy.enabled=true", "api.envoy.tls.enabled=true"], "requires api.envoy.tls.secretName"),
    (["api.replicaCount=2"], "unless api.ha.enabled"),
    (["api.ha.enabled=true"], "api.ha.enabled requires api.replicaCount >= 2"),
    (["streamer.replicaCount=11"], "streamer.replicaCount must be between 1 and 10"),
    (["collector.replicaCount=11"], "collector.replicaCount must be between 1 and 10"),
    (["collector.mode=group", "collector.replicaCount=11"], "exceeds pipeline.partitions"),
    (["collector.autoscaling.enabled=true"], "requires collector.mode=group"),
    (["collector.mode=group", "collector.autoscaling.enabled=true", "collector.autoscaling.maxReplicas=20"], "maxReplicas (20) exceeds"),
    (["collector.mode=fast"], "collector.mode must be static or group"),
    (["streamer.source=kafka"], "streamer.source must be csv or dcgm"),
    (["broker.ha.enabled=true", "broker.ha.replicas=1"], "broker.ha.replicas must be at least 2"),
    (["tls.enabled=true"], "tls.enabled requires tls.secretName or tls.certManager.enabled"),
    (["tls.enabled=true", "tls.certManager.enabled=true"], "requires tls.certManager.issuerRef.name"),
    (["pipeline.logLevel=verbose"], "pipeline.logLevel must be"),
]


def must_fail():
    bad = []
    for args, want in MUST_FAIL:
        r = subprocess.run(["helm", "template", "t", CHART] + sum((["--set", x] for x in args), []), capture_output=True, text=True)
        if r.returncode == 0 or want not in r.stderr:
            bad.append((args, want, r.stderr.strip()[:200]))
    print(f"{len(MUST_FAIL)} invalid combinations checked, {len(bad)} not rejected as intended")
    for b in bad:
        print(" ", b)
    return bad


def main():
    if must_fail():
        sys.exit(1)
    items = list(combos())
    with cf.ThreadPoolExecutor(8) as ex:
        results = list(ex.map(run, items))
    bad = [(c, a, e) for c, a, e in results if e]
    print(f"{len(items)} combinations rendered{' and server-validated' if SERVER else ''}, {len(bad)} with problems")
    for c, a, e in bad[:10]:
        print(" ", a, "\n   ->", e)
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
