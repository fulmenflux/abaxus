{{/*
Expand the name of the chart.
*/}}
{{- define "abaxus-api.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
*/}}
{{- define "abaxus-api.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{/*
Chart name and version, for the chart label.
*/}}
{{- define "abaxus-api.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels.
*/}}
{{- define "abaxus-api.labels" -}}
helm.sh/chart: {{ include "abaxus-api.chart" . }}
{{ include "abaxus-api.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Selector labels.
*/}}
{{- define "abaxus-api.selectorLabels" -}}
app.kubernetes.io/name: {{ include "abaxus-api.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
Service account name to use.
*/}}
{{- define "abaxus-api.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "abaxus-api.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/*
Name of the Secret holding DATABASE_URL / API_MASTER_KEY / ENCRYPTION_KEY.
*/}}
{{- define "abaxus-api.secretName" -}}
{{- if .Values.secret.existingSecret }}
{{- .Values.secret.existingSecret }}
{{- else }}
{{- include "abaxus-api.fullname" . }}
{{- end }}
{{- end }}

{{/*
Name of the ConfigMap holding the non-secret abaxus.yaml.
*/}}
{{- define "abaxus-api.configMapName" -}}
{{- include "abaxus-api.fullname" . }}-config
{{- end }}
