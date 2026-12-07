{{/*
Common labels.
*/}}
{{- define "ecoscape-infra.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
app.kubernetes.io/name: {{ .Chart.Name }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
The cloud zone namespace: the consumer side (the FlinkDeployments, their job
ServiceAccount and the cloud copy of the kafka-config ConfigMap). Created by the
ecoscape-operator from the Topology zone "<topology>-cloud".
*/}}
{{- define "ecoscape-infra.cloudNamespace" -}}
{{- .Values.namespaces.cloud.name | default "matrix-cell-count-two-zone-cloud" -}}
{{- end }}

{{/*
The edge zone namespace: the producer side (the k6 TestRun runner/starter and the
edge copy of the kafka-config ConfigMap). Created by the ecoscape-operator from
the Topology zone "<topology>-edge".
*/}}
{{- define "ecoscape-infra.edgeNamespace" -}}
{{- .Values.namespaces.edge.name | default "matrix-cell-count-two-zone-edge" -}}
{{- end }}

{{/*
The namespace of the Kafka cluster and the recording rules. Created and owned by
the ecoscape-operator (infraKafka).
*/}}
{{- define "ecoscape-infra.kafkaNamespace" -}}
{{- .Values.namespaces.kafka.name | default "kafka" -}}
{{- end }}
