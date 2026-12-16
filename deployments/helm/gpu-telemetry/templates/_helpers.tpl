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
