{{/*
Expand the name of the chart.
*/}}
{{- define "objelith.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
Truncated to 50 chars so suffixes like "-headless" (+9) and "-console" (+8)
never collide or exceed Kubernetes' 63-char DNS label limit.
*/}}
{{- define "objelith.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 50 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 50 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 50 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{/*
Create chart name and version as used by the chart label.
*/}}
{{- define "objelith.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels.
*/}}
{{- define "objelith.labels" -}}
helm.sh/chart: {{ include "objelith.chart" . }}
{{ include "objelith.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Selector labels.
*/}}
{{- define "objelith.selectorLabels" -}}
app.kubernetes.io/name: {{ include "objelith.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
Service account name.
*/}}
{{- define "objelith.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "objelith.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/*
Headless service name for StatefulSet pod DNS.
*/}}
{{- define "objelith.headlessServiceName" -}}
{{- printf "%s-headless" (include "objelith.fullname" .) | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Credentials Secret name.
*/}}
{{- define "objelith.secretName" -}}
{{- if .Values.auth.existingSecret }}
{{- .Values.auth.existingSecret }}
{{- else }}
{{- printf "%s-auth" (include "objelith.fullname" .) | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}

{{/*
Validate core configuration invariants.
*/}}
{{- define "objelith.validate" -}}
{{- if and (ne .Values.mode "standalone") (ne .Values.mode "cluster") }}
{{- fail (printf "mode must be 'standalone' or 'cluster' (got %q)" .Values.mode) }}
{{- end }}
{{- $replicas := int .Values.replicas }}
{{- $disks := int .Values.disksPerNode }}
{{- if lt $disks 1 }}
{{- fail "disksPerNode must be at least 1" }}
{{- end }}
{{- if and (eq .Values.mode "standalone") (ne $replicas 1) }}
{{- fail "standalone mode requires replicas=1; set mode=cluster for multiple nodes" }}
{{- end }}
{{- if and (eq .Values.mode "cluster") (lt $replicas 2) }}
{{- fail "cluster mode requires replicas >= 2 (typically 3 or more)" }}
{{- end }}
{{- if and .Values.tls.enabled (not .Values.tls.existingSecret) }}
{{- fail "tls.enabled=true requires tls.existingSecret to be set" }}
{{- end }}
{{- if and .Values.tls.caCertKey .Values.tls.caExistingSecret }}
{{- fail "set either tls.caCertKey or tls.caExistingSecret, not both" }}
{{- end }}
{{- if and .Values.tls.caCertKey (not .Values.tls.enabled) }}
{{- fail "tls.caCertKey requires tls.enabled=true (use tls.caExistingSecret for outbound CA trust without server TLS)" }}
{{- end }}
{{- end }}

{{/*
Path to custom CA certificate inside the container, if configured.
*/}}
{{- define "objelith.tlsCaPath" -}}
{{- if .Values.tls.caCertKey -}}
/etc/objelith/tls/{{ .Values.tls.caCertKey }}
{{- else if .Values.tls.caExistingSecret -}}
/etc/objelith/ca/{{ .Values.tls.caSecretKey }}
{{- end -}}
{{- end }}

{{/*
Primary disk or cluster pool endpoint argument passed to objelith.
*/}}
{{- define "objelith.primaryPoolArg" -}}
{{- $replicas := int .Values.replicas -}}
{{- $disks := int .Values.disksPerNode -}}
{{- $diskPath := "/data1" -}}
{{- if gt $disks 1 -}}
{{- $diskPath = printf "/data{1...%d}" $disks -}}
{{- end -}}
{{- if eq .Values.mode "cluster" -}}
{{- $scheme := ternary "https" "http" .Values.tls.enabled -}}
{{- $last := sub $replicas 1 -}}
{{- printf "%s://%s-{0...%d}.%s.%s.svc.%s:%d%s" $scheme (include "objelith.fullname" .) $last (include "objelith.headlessServiceName" .) .Release.Namespace .Values.clusterDomain (int .Values.s3.port) $diskPath -}}
{{- else -}}
{{- $diskPath -}}
{{- end -}}
{{- end }}

{{/*
Probe HTTP scheme.
*/}}
{{- define "objelith.probeScheme" -}}
{{- ternary "HTTPS" "HTTP" .Values.tls.enabled -}}
{{- end }}
