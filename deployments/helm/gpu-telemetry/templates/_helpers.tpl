{{- define "gpu-telemetry.name" -}}
{{- .Chart.Name -}}
{{- end -}}

{{- define "gpu-telemetry.fullname" -}}
{{- .Release.Name }}-{{ .Chart.Name }}
{{- end -}}

{{- define "gpu-telemetry.labels" -}}
app.kubernetes.io/name: {{ include "gpu-telemetry.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ .Chart.Name }}-{{ .Chart.Version }}
{{- end -}}

{{- define "gpu-telemetry.selectorLabels" -}}
app.kubernetes.io/name: {{ include "gpu-telemetry.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{/*
gpu-telemetry.image renders one component's full image reference. Pass a
dict with "image" (a values.yaml image block: repository/tag) and "global"
(top-level .Values.global). Locally (minikube/kind), images are built
directly into the cluster's own Docker daemon and image.registry is left
empty, so this renders exactly the bare "repository:tag" it always has.
For a real remote cluster, set global.imageRegistry (e.g. via --set
global.imageRegistry=ghcr.io/you or your Artifactory host/path) once,
instead of overriding all three components' repository values - see
README.md's "Pushing images to a registry" section.
*/}}
{{- define "gpu-telemetry.image" -}}
{{- if .global.imageRegistry -}}
{{ .global.imageRegistry }}/{{ .image.repository }}:{{ .image.tag }}
{{- else -}}
{{ .image.repository }}:{{ .image.tag }}
{{- end -}}
{{- end -}}

{{/*
gpu-telemetry.validate fails the render with a clear, actionable message
for the one values combination this chart cannot safely run regardless
of how it's otherwise configured: more than one api replica. Unlike
streamer/collector (1-10, enforced by cmd/streamer's/cmd/collector's own
--shard-count validation too - this is belt-and-suspenders, catching a
misconfiguration before any pod is even created rather than after it
crash-loops), api.replicaCount has no such code-level guard, and the
failure mode without this check is silent, not loud: with
api.persistence.enabled, a second replica can't schedule at all (two
pods can't both mount the same ReadWriteOnce PVC); without it, two
replicas would each hold an independent, unsynchronized in-memory store
behind one Service, so query results would silently depend on which
replica happened to answer - see README.md's "Known limitations".
Called from configmap.yaml (present in every render: `helm lint`, `helm
install`, and plain `helm template`, including with --show-only naming a
different file - Helm evaluates the whole chart before filtering output)
so this can't be skipped by rendering a subset of templates.
*/}}
{{- define "gpu-telemetry.validate" -}}
{{- if ne (int .Values.api.replicaCount) 1 -}}
{{- fail (printf "api.replicaCount must be exactly 1 (got %d): the API gateway's store (and its WAL, if api.persistence.enabled) has no multi-writer/multi-replica path - see README.md's Known limitations." (int .Values.api.replicaCount)) -}}
{{- end -}}
{{- if or (lt (int .Values.streamer.replicaCount) 1) (gt (int .Values.streamer.replicaCount) 10) -}}
{{- fail (printf "streamer.replicaCount must be between 1 and 10 (got %d) - matches cmd/streamer's own --shard-count validation; see README.md's scale trade-offs." (int .Values.streamer.replicaCount)) -}}
{{- end -}}
{{- if or (lt (int .Values.collector.replicaCount) 1) (gt (int .Values.collector.replicaCount) 10) -}}
{{- fail (printf "collector.replicaCount must be between 1 and 10 (got %d) - matches cmd/collector's own --shard-count validation; see README.md's scale trade-offs." (int .Values.collector.replicaCount)) -}}
{{- end -}}
{{- if or (lt (int .Values.collector.batchSize) 1) (gt (int .Values.collector.batchSize) 1000) -}}
{{- fail (printf "collector.batchSize must be between 1 and 1000 (got %d) - the api rejects larger ingest batches." (int .Values.collector.batchSize)) -}}
{{- end -}}
{{- if ge (int .Values.broker.drainTimeoutSeconds) (int .Values.broker.terminationGracePeriodSeconds) -}}
{{- fail (printf "broker.drainTimeoutSeconds (%d) must be less than broker.terminationGracePeriodSeconds (%d), or Kubernetes SIGKILLs the broker mid-drain." (int .Values.broker.drainTimeoutSeconds) (int .Values.broker.terminationGracePeriodSeconds)) -}}
{{- end -}}
{{- if ge (add (int .Values.api.drainDelaySeconds) (int .Values.api.shutdownTimeoutSeconds)) (int .Values.api.terminationGracePeriodSeconds) -}}
{{- fail (printf "api.drainDelaySeconds + api.shutdownTimeoutSeconds (%d) must be less than api.terminationGracePeriodSeconds (%d), or Kubernetes SIGKILLs the api before it closes its WAL." (add (int .Values.api.drainDelaySeconds) (int .Values.api.shutdownTimeoutSeconds)) (int .Values.api.terminationGracePeriodSeconds)) -}}
{{- end -}}
{{- if and .Values.api.envoy.enabled (ge (int .Values.api.envoy.preStopSleepSeconds) (int .Values.api.terminationGracePeriodSeconds)) -}}
{{- fail "api.envoy.preStopSleepSeconds must be less than api.terminationGracePeriodSeconds." -}}
{{- end -}}
{{- if not (has .Values.pipeline.logLevel (list "debug" "info" "warn" "error")) -}}
{{- fail (printf "pipeline.logLevel must be debug, info, warn or error (got %q) - every binary rejects anything else at startup." .Values.pipeline.logLevel) -}}
{{- end -}}
{{- if not (has .Values.blueGreen.slot (list "" "blue" "green")) -}}
{{- fail (printf "blueGreen.slot must be \"\", \"blue\" or \"green\" (got %q)." .Values.blueGreen.slot) -}}
{{- end -}}
{{- if and .Values.blueGreen.routerOnly (not (has .Values.blueGreen.router.activeSlot (list "blue" "green"))) -}}
{{- fail (printf "blueGreen.router.activeSlot must be \"blue\" or \"green\" (got %q)." .Values.blueGreen.router.activeSlot) -}}
{{- end -}}
{{- if and .Values.api.oidc.enabled (or (not .Values.api.oidc.issuer) (not .Values.api.oidc.audience)) -}}
{{- fail "api.oidc.enabled requires both api.oidc.issuer and api.oidc.audience." -}}
{{- end -}}
{{- if and .Values.api.envoy.enabled .Values.api.envoy.tls.enabled (not .Values.api.envoy.tls.secretName) -}}
{{- fail "api.envoy.tls.enabled requires api.envoy.tls.secretName (a kubernetes.io/tls Secret)." -}}
{{- end -}}
{{- end -}}

{{/*
gpu-telemetry.slotLabel renders the blue/green slot pod label (with a
leading newline, for use right after other labels), or nothing when
blueGreen.slot is empty. Deliberately a pod-template label only, never part
of a Deployment's selector: selectors are immutable, and the per-release
Services already select by release (app.kubernetes.io/instance); only the
router release's Service selects by slot.
*/}}
{{- define "gpu-telemetry.slotLabel" -}}
{{- if .Values.blueGreen.slot }}
app.kubernetes.io/slot: {{ .Values.blueGreen.slot }}
{{- end }}
{{- end -}}

{{/*
gpu-telemetry.podSecurityContext renders podSecurityContext, adding
fsGroup 65532 when the pod mounts the api's PVC (a freshly provisioned
volume is otherwise root-owned and the nonroot binary couldn't write its
WAL). Pass a dict with "root" (the top-level context) and "fsGroup" (bool).
*/}}
{{- define "gpu-telemetry.podSecurityContext" -}}
{{- $ctx := deepCopy (default dict .root.Values.podSecurityContext) -}}
{{- if .fsGroup -}}
{{- $_ := set $ctx "fsGroup" 65532 -}}
{{- end -}}
{{- toYaml $ctx -}}
{{- end -}}
