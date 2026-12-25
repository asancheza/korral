{{- define "korral.name" -}}
{{- if contains .Chart.Name .Release.Name }}{{ .Release.Name | trunc 50 | trimSuffix "-" }}{{ else }}{{ printf "%s-korral" .Release.Name | trunc 50 | trimSuffix "-" }}{{ end }}
{{- end }}

{{- /* Cluster-scoped names include the namespace so two releases do not collide. */ -}}
{{- define "korral.clusterName" -}}
{{ printf "%s-%s" .Release.Namespace (include "korral.name" .) }}
{{- end }}

{{- define "korral.selector" -}}
app.kubernetes.io/name: korral
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{- define "korral.labels" -}}
{{ include "korral.selector" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" }}
{{- end }}
