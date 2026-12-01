{{/* Chart name, overridable via nameOverride. */}}
{{- define "datadock.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/* Release-scoped name. */}}
{{- define "datadock.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 40 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 40 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 40 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{- define "datadock.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "datadock.labels" -}}
helm.sh/chart: {{ include "datadock.chart" . }}
{{ include "datadock.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/part-of: datadock
{{- end }}

{{- define "datadock.selectorLabels" -}}
app.kubernetes.io/name: {{ include "datadock.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{- define "datadock.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "datadock.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{- define "datadock.image" -}}
{{- printf "%s:%s" .Values.image.repository (default .Chart.AppVersion .Values.image.tag) }}
{{- end }}

{{/* Object names shared by the deployment flags and the manifests. */}}
{{- define "datadock.webhookService" -}}{{ include "datadock.fullname" . }}-webhook{{- end }}
{{- define "datadock.certSecret" -}}{{ include "datadock.fullname" . }}-webhook-cert{{- end }}
{{- define "datadock.mutatingName" -}}{{ include "datadock.fullname" . }}-mutating{{- end }}
{{- define "datadock.validatingName" -}}{{ include "datadock.fullname" . }}-validating{{- end }}

{{/* Excluded namespaces: the configured list plus the release namespace. */}}
{{- define "datadock.excludedNamespaces" -}}
{{- $list := .Values.systemExcludedNamespaces | default list -}}
{{- if not (has .Release.Namespace $list) -}}
{{- $list = append $list .Release.Namespace -}}
{{- end -}}
{{- toJson $list -}}
{{- end }}

{{- define "datadock.serviceAccountUser" -}}
system:serviceaccount:{{ .Release.Namespace }}:{{ include "datadock.serviceAccountName" . }}
{{- end }}

{{/* cert-manager CA injection annotation. */}}
{{- define "datadock.caInjection" -}}
{{- if .Values.webhook.certManager.enabled }}
annotations:
  cert-manager.io/inject-ca-from: {{ .Release.Namespace }}/{{ include "datadock.fullname" . }}-webhook
{{- end }}
{{- end }}
