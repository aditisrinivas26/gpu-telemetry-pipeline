{{/*
gpu-telemetry.apiPod renders the api pod template, shared by the
single-replica Deployment and the HA StatefulSet so they can't drift.
*/}}
{{- define "gpu-telemetry.apiPod" -}}
{{- $ha := .Values.api.ha.enabled -}}
{{- $scheme := ternary "HTTPS" "HTTP" .Values.tls.enabled -}}
metadata:
  annotations:
    {{- if .Values.api.envoy.enabled }}
    # Roll the pod when the Envoy config changes (it's read at start).
    checksum/envoy: {{ include (print .Template.BasePath "/envoy-configmap.yaml") . | sha256sum }}
    {{- end }}
    {{- include "gpu-telemetry.scrapeAnnotations" (list . .Values.api.port "/metrics") | nindent 4 }}
  labels:
    {{- include "gpu-telemetry.selectorLabels" . | nindent 4 }}
    app.kubernetes.io/component: api
    {{- include "gpu-telemetry.slotLabel" . | nindent 4 }}
spec:
  {{- include "gpu-telemetry.imagePullSecrets" . | nindent 2 }}
  {{- if $ha }}
  serviceAccountName: {{ include "gpu-telemetry.serviceAccountName" . }}
  # Replicas on different nodes, or one node failure takes them all.
  affinity:
    podAntiAffinity:
      preferredDuringSchedulingIgnoredDuringExecution:
        - weight: 100
          podAffinityTerm:
            topologyKey: kubernetes.io/hostname
            labelSelector:
              matchLabels:
                {{- include "gpu-telemetry.selectorLabels" . | nindent 16 }}
                app.kubernetes.io/component: api
  {{- else }}
  automountServiceAccountToken: false
  {{- end }}
  # Graceful shutdown (cmd/api serve): fail readiness, keep serving for
  # drainDelaySeconds, drain in-flight requests for up to
  # shutdownTimeoutSeconds, then fsync+close the WAL (and, in HA mode,
  # release the leader lease so a standby takes over at once).
  terminationGracePeriodSeconds: {{ .Values.api.terminationGracePeriodSeconds }}
  # The distroless nonroot image runs as 65532; fsGroup makes a freshly
  # provisioned (root-owned) volume writable for the WAL.
  securityContext:
    {{- include "gpu-telemetry.podSecurityContext" (dict "root" . "fsGroup" .Values.api.persistence.enabled) | nindent 4 }}
  containers:
    - name: api
      image: "{{ include "gpu-telemetry.imageFor" (list . .Values.api.image) }}"
      imagePullPolicy: {{ .Values.api.image.pullPolicy }}
      env:
        # Soft memory limit for Go's GC = the container's hard limit (bytes),
        # so the GC collects before the kernel OOM-kills.
        - name: GOMEMLIMIT
          valueFrom:
            resourceFieldRef:
              resource: limits.memory
        {{- if $ha }}
        {{- include "gpu-telemetry.podIdentityEnv" . | nindent 8 }}
        {{- end }}
        {{- if .Values.api.auth.enabled }}
        - name: API_KEY
          valueFrom:
            secretKeyRef:
              name: {{ include "gpu-telemetry.fullname" . }}-api-auth
              key: api-key
        {{- end }}
      args:
        - --addr=:{{ .Values.api.port }}
        - --max-samples-per-gpu={{ .Values.api.maxSamplesPerGPU }}
        - --log-level={{ .Values.pipeline.logLevel }}
        - --drain-delay={{ .Values.api.drainDelaySeconds }}s
        - --shutdown-timeout={{ .Values.api.shutdownTimeoutSeconds }}s
        {{- if .Values.api.persistence.enabled }}
        - --wal-path=/data/telemetry.wal
        {{- if .Values.api.persistence.compactInterval }}
        - --wal-compact-interval={{ .Values.api.persistence.compactInterval }}
        {{- end }}
        {{- end }}
        {{- if .Values.api.auth.enabled }}
        - --api-key=$(API_KEY)
        {{- end }}
        {{- if .Values.api.oidc.enabled }}
        - --oidc-issuer={{ .Values.api.oidc.issuer }}
        - --oidc-audience={{ .Values.api.oidc.audience }}
        {{- if .Values.api.oidc.jwksURL }}
        - --oidc-jwks-url={{ .Values.api.oidc.jwksURL }}
        {{- end }}
        {{- if .Values.api.oidc.requiredScopes }}
        - --oidc-required-scopes={{ .Values.api.oidc.requiredScopes }}
        {{- end }}
        {{- end }}
        {{- if $ha }}
        - --ha-lease={{ include "gpu-telemetry.fullname" . }}-api
        - --replication-addr=:{{ .Values.api.ha.replicationPort }}
        {{- end }}
        {{- include "gpu-telemetry.tlsArgs" . | nindent 8 }}
      securityContext:
        {{- toYaml .Values.containerSecurityContext | nindent 8 }}
      ports:
        - name: http
          containerPort: {{ .Values.api.port }}
        {{- if $ha }}
        - name: replication
          containerPort: {{ .Values.api.ha.replicationPort }}
        {{- end }}
      {{- if or .Values.api.persistence.enabled .Values.tls.enabled }}
      volumeMounts:
        {{- if .Values.api.persistence.enabled }}
        - name: data
          mountPath: /data
        {{- end }}
        {{- include "gpu-telemetry.tlsVolumeMount" . | nindent 8 }}
      {{- end }}
      # startupProbe holds off liveness until the WAL replay finishes (the
      # listener only opens afterwards). readiness (/healthz) means "serving
      # reads": false while draining, and on an HA standby until it holds a
      # full copy. liveness (/livez) takes the store's read lock, so it gets
      # a 5s timeout (the 1s default killed a healthy, busy pod on minikube).
      startupProbe:
        httpGet:
          path: /healthz
          port: http
          scheme: {{ $scheme }}
        periodSeconds: {{ .Values.api.startupProbe.periodSeconds }}
        failureThreshold: {{ .Values.api.startupProbe.failureThreshold }}
      readinessProbe:
        httpGet:
          path: /healthz
          port: http
          scheme: {{ $scheme }}
        periodSeconds: 2
      livenessProbe:
        httpGet:
          path: /livez
          port: http
          scheme: {{ $scheme }}
        timeoutSeconds: 5
        periodSeconds: 15
        failureThreshold: 3
      resources:
        {{- toYaml .Values.api.resources | nindent 8 }}
    {{- if .Values.api.envoy.enabled }}
    - name: envoy
      image: "{{ .Values.api.envoy.image.repository }}:{{ .Values.api.envoy.image.tag }}"
      imagePullPolicy: {{ .Values.api.envoy.image.pullPolicy }}
      args:
        - --config-path
        - /etc/envoy/envoy.yaml
        - --log-level
        - {{ if eq .Values.pipeline.logLevel "debug" }}debug{{ else }}warn{{ end }}
      securityContext:
        {{- toYaml .Values.containerSecurityContext | nindent 8 }}
      ports:
        - name: edge
          containerPort: {{ .Values.api.envoy.port }}
      {{- if gt (int .Values.api.envoy.preStopSleepSeconds) 0 }}
      lifecycle:
        # Keep the proxy up through the api's own drain window (both
        # containers would otherwise get SIGTERM at once).
        preStop:
          sleep:
            seconds: {{ .Values.api.envoy.preStopSleepSeconds }}
      {{- end }}
      # TCP rather than HTTP: with mTLS the kubelet has no client cert.
      readinessProbe:
        tcpSocket:
          port: edge
      volumeMounts:
        - name: envoy-config
          mountPath: /etc/envoy
          readOnly: true
        {{- if .Values.api.envoy.tls.enabled }}
        - name: envoy-tls
          mountPath: /etc/envoy-tls
          readOnly: true
        {{- end }}
        {{- include "gpu-telemetry.tlsVolumeMount" . | nindent 8 }}
      resources:
        {{- toYaml .Values.api.envoy.resources | nindent 8 }}
    {{- end }}
  {{- if or (and .Values.api.persistence.enabled (not $ha)) .Values.api.envoy.enabled .Values.tls.enabled }}
  volumes:
    {{- if and .Values.api.persistence.enabled (not $ha) }}
    - name: data
      persistentVolumeClaim:
        claimName: {{ include "gpu-telemetry.fullname" . }}-api-data
    {{- end }}
    {{- if .Values.api.envoy.enabled }}
    - name: envoy-config
      configMap:
        name: {{ include "gpu-telemetry.fullname" . }}-envoy
    {{- if .Values.api.envoy.tls.enabled }}
    - name: envoy-tls
      secret:
        secretName: {{ .Values.api.envoy.tls.secretName }}
    {{- end }}
    {{- end }}
    {{- include "gpu-telemetry.tlsVolume" . | nindent 4 }}
  {{- end }}
{{- end -}}
