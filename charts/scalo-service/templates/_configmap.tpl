{{/*
scalo-service.configMapName -- <fullname>-config-<hash of the file's name and its keys
outside hot_paths>. A change that rolls the pods makes a second ConfigMap. Argo CD keeps the old
one until the new pods are healthy (PruneLast), so an old pod that restarts mid-rollout mounts
its own config. Plain Helm deletes it in the upgrade. A hot edit keeps the name and is reloaded.
*/}}
{{- define "scalo-service.configMapName" -}}
{{- $contract := include "scalo-service.contract" . | fromJson -}}
{{- $hash := printf "%s\n%s" (base $contract.config_mount_path) (include "scalo-service.configChecksumInput" .) | sha256sum | trunc 10 -}}
{{- printf "%s-config-%s" (include "scalo-service.fullname" .) $hash -}}
{{- end -}}

{{/*
scalo-service.fileSetName -- <fullname>-<set>-<hash of its files>, for the same reason.
Takes (dict "ctx" . "set" NAME).
*/}}
{{- define "scalo-service.fileSetName" -}}
{{- $files := (get .ctx.Values.fileSets .set).files | default list -}}
{{- printf "%s-%s-%s" (include "scalo-service.fullname" .ctx) .set (toJson $files | sha256sum | trunc 10) -}}
{{- end -}}

{{/*
scalo-service.pruneLast -- the Argo CD annotation that deletes a replaced ConfigMap only once
the new pods are healthy, beside any sync-options commonAnnotations sets. As JSON.
*/}}
{{- define "scalo-service.pruneLast" -}}
{{- $key := "argocd.argoproj.io/sync-options" -}}
{{- $options := splitList "," (get (.Values.commonAnnotations | default dict) $key) | compact -}}
{{- dict $key (append $options "PruneLast=true" | uniq | join ",") | toJson -}}
{{- end -}}

{{/*
scalo-service.configmap -- the app's config file under
binaryData, named after the contract's config_mount_path, or nothing when the contract
names no config file. Helm deletes the text `<no value>` from everything it renders, so
the file is base64-encoded to reach the pod unchanged.
*/}}
{{- define "scalo-service.configmap" -}}
{{- $contract := include "scalo-service.contract" . | fromJson -}}
{{- with $contract.config_mount_path -}}
apiVersion: v1
kind: ConfigMap
metadata:
  {{- include "scalo-service.metadata" (dict "ctx" $ "name" (include "scalo-service.configMapName" $) "annotations" (include "scalo-service.pruneLast" $ | fromJson)) | nindent 2 }}
binaryData:
  {{- dict (base .) (include "scalo-service.configFile" $ | b64enc) | toYaml | nindent 2 }}
{{- end -}}
{{- end -}}

{{/*
scalo-service.fileSets -- one ConfigMap per fileSets entry, each file
keyed by name under binaryData, base64-encoded for the same reason as the config file.
*/}}
{{- define "scalo-service.fileSets" -}}
{{- range $name, $set := .Values.fileSets | default dict }}
{{- $data := dict -}}
{{- range $file := $set.files | default list -}}
{{- $_ := set $data $file.name (toString $file.content | b64enc) -}}
{{- end }}
---
apiVersion: v1
kind: ConfigMap
metadata:
  {{- include "scalo-service.metadata" (dict "ctx" $ "name" (include "scalo-service.fileSetName" (dict "ctx" $ "set" $name)) "annotations" (include "scalo-service.pruneLast" $ | fromJson)) | nindent 2 }}
{{- with $data }}
binaryData:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- end -}}
{{- end -}}
