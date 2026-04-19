{{/*
Common labels applied to every resource.
*/}}
{{- define "log-anomaly.labels" -}}
app.kubernetes.io/name: {{ .Chart.Name }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{/*
Build a full image reference, honoring optional registry prefix.
*/}}
{{- define "log-anomaly.image" -}}
{{- $registry := .Values.image.registry -}}
{{- $tag := .Values.image.tag -}}
{{- $name := .name -}}
{{- if $registry -}}
{{ $registry }}/log-anomaly-{{ $name }}:{{ $tag }}
{{- else -}}
log-anomaly-{{ $name }}:{{ $tag }}
{{- end -}}
{{- end -}}
