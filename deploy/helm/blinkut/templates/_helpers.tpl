{{- define "blinkut.name" -}}blinkut{{- end -}}

{{- define "blinkut.labels" -}}
app: blinkut
app.kubernetes.io/name: blinkut
app.kubernetes.io/instance: {{ .Release.Name }}
helm.sh/chart: {{ .Chart.Name }}-{{ .Chart.Version }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- define "blinkut.secretName" -}}
{{- if .Values.existingSecret }}{{ .Values.existingSecret }}{{- else }}blinkut-secrets{{- end -}}
{{- end -}}
