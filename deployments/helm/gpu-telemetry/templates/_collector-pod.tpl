{{/*
gpu-telemetry.collectorPod renders a collector pod template. Pass a dict:
root ($), name (collector id expression), shard ("" in group mode), args
(extra mode-specific args, a list).
*/}}
{{- define "gpu-telemetry.collectorPod" -}}
{{- $ := .root -}}
{{- $fullname := include "gpu-telemetry.fullname" $ -}}
metadata:
  annotations:
    checksum/config: {{ include (print $.Template.BasePath "/configmap.yaml") $ | sha256sum }}
    {{- include "gpu-telemetry.scrapeAnnotations" (list $ $.Values.collector.healthPort "/metrics") | nindent 4 }}
  labels:
    {{- include "gpu-telemetry.selectorLabels" $ | nindent 4 }}
    app.kubernetes.io/component: collector
    {{- if .shard }}
    app.kubernetes.io/shard: {{ .shard | quote }}
    {{- end }}
    {{- include "gpu-telemetry.slotLabel" $ | nindent 4 }}
spec:
  {{- include "gpu-telemetry.imagePullSecrets" $ | nindent 2 }}
  automountServiceAccountToken: false
  terminationGracePeriodSeconds: {{ $.Values.collector.terminationGracePeriodSeconds }}
  securityContext:
    {{- include "gpu-telemetry.podSecurityContext" (dict "root" $ "fsGroup" false) | nindent 4 }}
  containers:
    - name: collector
      image: "{{ include "gpu-telemetry.imageFor" (list $ $.Values.collector.image) }}"
      imagePullPolicy: {{ $.Values.collector.image.pullPolicy }}
      envFrom:
        - configMapRef:
            name: {{ $fullname }}-config
      env:
        - name: POD_NAME
          valueFrom:
            fieldRef:
              fieldPath: metadata.name
      args:
        - --role=collector
        - --broker-addr={{ $fullname }}-broker:$(BROKER_LISTEN_PORT)
        - --api-addr={{ if $.Values.tls.enabled }}https{{ else }}http{{ end }}://{{ $fullname }}-api:$(API_PORT)
        - --topic=$(TOPIC)
        - --partitions=$(PARTITIONS)
        - --buffer-size=$(BUFFER_SIZE)
        - --collector-id={{ .name }}
        - --health-addr=:{{ $.Values.collector.healthPort }}
        - --log-level=$(LOG_LEVEL)
        - --progress-interval=$(PROGRESS_INTERVAL)
        - --batch-size={{ $.Values.collector.batchSize }}
        {{- range .args }}
        - {{ . }}
        {{- end }}
        {{- include "gpu-telemetry.tlsArgs" $ | nindent 8 }}
      securityContext:
        {{- toYaml $.Values.containerSecurityContext | nindent 8 }}
      ports:
        - name: health
          containerPort: {{ $.Values.collector.healthPort }}
      {{- if $.Values.tls.enabled }}
      volumeMounts:
        {{- include "gpu-telemetry.tlsVolumeMount" $ | nindent 8 }}
      {{- end }}
      # Readiness flips false while reconnecting to the broker; liveness
      # tracks forward progress, so a correctly-retrying pod isn't killed.
      readinessProbe:
        httpGet:
          path: /healthz
          port: health
      livenessProbe:
        httpGet:
          path: /livez
          port: health
        initialDelaySeconds: 5
      resources:
        {{- toYaml $.Values.collector.resources | nindent 8 }}
  {{- if $.Values.tls.enabled }}
  volumes:
    {{- include "gpu-telemetry.tlsVolume" $ | nindent 4 }}
  {{- end }}
{{- end -}}
