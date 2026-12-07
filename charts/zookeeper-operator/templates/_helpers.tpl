{{- define "zk.name" -}}
{{- printf "zk-%s-%s" (.Release.Name | trunc 28 | trimSuffix "-") (printf "%s/%s" .Release.Namespace .Release.Name | sha256sum | trunc 8) -}}
{{- end -}}

{{- define "zk.config" -}}zookeeper-operator-validating-webhook-configuration{{- end -}}
{{- define "zk.service" -}}{{ include "zk.name" . }}-webhook{{- end -}}
{{- define "zk.serving" -}}{{ include "zk.name" . }}-webhook-cert{{- end -}}
{{- define "zk.signing" -}}{{ include "zk.serving" . }}-ca{{- end -}}

{{- define "zk.image" -}}
{{- printf "%s:%s" .Values.image.repository (default .Chart.AppVersion .Values.image.tag) -}}
{{- end -}}

{{- define "zk.labels" -}}
app.kubernetes.io/name: zookeeper-operator
app.kubernetes.io/instance: {{ .Release.Name | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service | quote }}
{{- end -}}

{{- define "zk.podSecurity" -}}
runAsNonRoot: true
runAsUser: 65532
runAsGroup: 65532
seccompProfile:
  type: RuntimeDefault
{{- end -}}

{{- define "zk.containerSecurity" -}}
allowPrivilegeEscalation: false
readOnlyRootFilesystem: true
capabilities:
  drop: [ALL]
{{- end -}}

{{- define "zk.validateCertificatePolicy" -}}
{{- $ca := int64 .Values.webhook.certificates.caValidityDays -}}
{{- $serving := int64 .Values.webhook.certificates.servingValidityDays -}}
{{- $before := int64 .Values.webhook.renewal.renewBeforeDays -}}
{{- if or (le $before 0) (ge $before $serving) (ge $serving $ca) (gt $ca 100000) -}}
{{- fail "webhook certificate policy requires 0 < renewal.renewBeforeDays < certificates.servingValidityDays < certificates.caValidityDays <= 100000" -}}
{{- end -}}
{{- end -}}

{{- define "zk.certPod" -}}
{{- $root := .root -}}
metadata:
  labels:
    {{- include "zk.labels" $root | nindent 4 }}
    app.kubernetes.io/component: {{ .component }}
spec:
  serviceAccountName: {{ include "zk.name" $root }}-{{ .component }}
  automountServiceAccountToken: true
  restartPolicy: Never
  securityContext:
    {{- include "zk.podSecurity" $root | nindent 4 }}
  {{- with $root.Values.imagePullSecrets }}
  imagePullSecrets:
    {{- toYaml . | nindent 4 }}
  {{- end }}
  containers:
    - name: certtool
      image: {{ include "zk.image" $root | quote }}
      imagePullPolicy: {{ $root.Values.image.pullPolicy }}
      command: [/certtool]
      args:
        - {{ .mode }}
        - --namespace=$(POD_NAMESPACE)
        - --release={{ $root.Release.Name }}
        - --service={{ include "zk.service" $root }}
        - --serving-secret={{ include "zk.serving" $root }}
        - --signing-secret={{ include "zk.signing" $root }}
        - --configuration={{ include "zk.config" $root }}
        {{- if ne .mode "inject-ca" }}
        - --ca-validity-days={{ int64 $root.Values.webhook.certificates.caValidityDays }}
        - --serving-validity-days={{ int64 $root.Values.webhook.certificates.servingValidityDays }}
        - --renew-before-days={{ int64 $root.Values.webhook.renewal.renewBeforeDays }}
        {{- end }}
        {{- if eq .mode "inject-ca" }}
        - --ca-file=/var/run/webhook-ca/ca.crt
      volumeMounts:
        - name: webhook-ca
          mountPath: /var/run/webhook-ca
          readOnly: true
        {{- end }}
      env:
        - name: POD_NAMESPACE
          valueFrom:
            fieldRef:
              fieldPath: metadata.namespace
      securityContext:
        {{- include "zk.containerSecurity" $root | nindent 8 }}
      resources:
        {{- toYaml $root.Values.webhook.jobResources | nindent 8 }}
  {{- if eq .mode "inject-ca" }}
  volumes:
    - name: webhook-ca
      secret:
        secretName: {{ include "zk.serving" $root }}
        items:
          - key: ca.crt
            path: ca.crt
  {{- end }}
{{- end -}}

{{- define "zk.bootstrapRBAC" -}}
helm.sh/hook: pre-install,pre-upgrade
helm.sh/hook-weight: "-10"
helm.sh/hook-delete-policy: before-hook-creation,hook-succeeded
{{- end -}}
