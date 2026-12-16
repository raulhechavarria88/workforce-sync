{{- define "workforce-sync.fullname" -}}
{{- if contains .Chart.Name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name .Chart.Name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{- define "workforce-sync.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version }}
app.kubernetes.io/part-of: workforce-sync
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end -}}

{{- define "workforce-sync.selector" -}}
app.kubernetes.io/name: {{ .component }}
app.kubernetes.io/instance: {{ .root.Release.Name }}
{{- end -}}

{{- define "workforce-sync.image" -}}
{{- printf "%s/%s:%s" .root.Values.image.registry .image (default .root.Chart.AppVersion .root.Values.image.tag) -}}
{{- end -}}

{{/* Name of the Secret that holds a component's database password. */}}
{{- define "workforce-sync.dbSecret" -}}
{{- if .db.existingSecret -}}
{{- .db.existingSecret -}}
{{- else -}}
{{- printf "%s-%s-db" (include "workforce-sync.fullname" .root) .component -}}
{{- end -}}
{{- end -}}

{{/*
Deployment shared by both services. Context: dict root, component, values (source or consumer), env (extra env list).
*/}}
{{- define "workforce-sync.deployment" -}}
{{- $v := .values -}}
apiVersion: apps/v1
kind: Deployment
metadata:
  name: {{ include "workforce-sync.fullname" .root }}-{{ .component }}
  labels:
    {{- include "workforce-sync.labels" .root | nindent 4 }}
    {{- include "workforce-sync.selector" . | nindent 4 }}
spec:
  {{- if not (and $v.autoscaling $v.autoscaling.enabled) }}
  replicas: {{ $v.replicaCount }}
  {{- end }}
  selector:
    matchLabels:
      {{- include "workforce-sync.selector" . | nindent 6 }}
  strategy:
    type: RollingUpdate
    rollingUpdate: { maxUnavailable: 0, maxSurge: 1 }
  template:
    metadata:
      labels:
        {{- include "workforce-sync.labels" .root | nindent 8 }}
        {{- include "workforce-sync.selector" . | nindent 8 }}
      annotations:
        prometheus.io/scrape: "true"
        prometheus.io/path: /actuator/prometheus
        prometheus.io/port: {{ $v.port | quote }}
    spec:
      {{- with .root.Values.imagePullSecrets }}
      imagePullSecrets:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      terminationGracePeriodSeconds: 45
      securityContext:
        runAsNonRoot: true
        seccompProfile: { type: RuntimeDefault }
      containers:
        - name: {{ .component }}
          image: {{ include "workforce-sync.image" (dict "root" .root "image" $v.image) }}
          imagePullPolicy: {{ .root.Values.image.pullPolicy }}
          ports:
            - name: http
              containerPort: {{ $v.port }}
          env:
            - name: SERVER_PORT
              value: {{ $v.port | quote }}
            - name: SPRING_DATASOURCE_URL
              value: {{ $v.database.url | quote }}
            - name: SPRING_DATASOURCE_USERNAME
              value: {{ $v.database.username | quote }}
            - name: SPRING_DATASOURCE_PASSWORD
              valueFrom:
                secretKeyRef:
                  name: {{ include "workforce-sync.dbSecret" (dict "root" .root "component" .component "db" $v.database) }}
                  key: {{ $v.database.passwordKey }}
            - name: SPRING_KAFKA_BOOTSTRAP_SERVERS
              value: {{ .root.Values.kafka.bootstrapServers | quote }}
            - name: WORKFORCESYNC_TOPICS_PARTITIONS
              value: {{ .root.Values.topics.partitions | quote }}
            - name: WORKFORCESYNC_TOPICS_REPLICATIONFACTOR
              value: {{ .root.Values.topics.replicationFactor | quote }}
            - name: SERVER_SHUTDOWN
              value: graceful
            {{- with $v.javaOpts }}
            - name: JDK_JAVA_OPTIONS
              value: {{ . | quote }}
            {{- end }}
            {{- with .env }}
            {{- toYaml . | nindent 12 }}
            {{- end }}
          startupProbe:
            httpGet: { path: /actuator/health/liveness, port: http }
            periodSeconds: 5
            failureThreshold: 36
          livenessProbe:
            httpGet: { path: /actuator/health/liveness, port: http }
            periodSeconds: 10
          readinessProbe:
            httpGet: { path: /actuator/health/readiness, port: http }
            periodSeconds: 5
          lifecycle:
            # Give the Service time to stop routing here before shutdown starts.
            preStop:
              exec: { command: ["sleep", "5"] }
          resources:
            {{- toYaml $v.resources | nindent 12 }}
          securityContext:
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities: { drop: [ALL] }
          volumeMounts:
            - name: tmp
              mountPath: /tmp
      volumes:
        - name: tmp
          emptyDir: {}
{{- end -}}
