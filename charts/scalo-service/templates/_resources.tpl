{{/*
scalo-service.resources -- requests and limits as JSON: the library default, then the
contract's memory profile, then the contract's resources, then `resources` in values. An
empty string in values drops that entry, for a deployment that runs without, say, a CPU
limit.

The memory profile requests its average and limits its highest sample plus 25 percent,
because a bench window samples the peak, it never bounds it. Helm reads the figures as
floats, so they go through int64 before toString, or 104857600 renders as 1.048576e+08.
*/}}
{{- define "scalo-service.resources" -}}
{{- $contract := include "scalo-service.contract" . | fromJson -}}
{{- $resources := dict "requests" (dict "cpu" "100m" "memory" "128Mi") "limits" (dict "cpu" "500m" "memory" "512Mi") -}}
{{- $memoryHeadroom := 1.25 -}}
{{- with $contract.memory -}}
{{- $_ := set $resources.requests "memory" (.avg_bytes | int64 | toString) -}}
{{- $_ := set $resources.limits "memory" (mulf .max_bytes $memoryHeadroom | ceil | int64 | toString) -}}
{{- end -}}
{{- $fromContract := $contract.resources | default dict -}}
{{- $fromValues := .Values.resources | default dict -}}
{{- range $kind := list "requests" "limits" -}}
{{- $target := get $resources $kind -}}
{{- range $name, $quantity := get $fromContract $kind | default dict -}}
{{- if $quantity }}{{ $_ := set $target $name (toString $quantity) }}{{ end -}}
{{- end -}}
{{- range $name, $quantity := get $fromValues $kind | default dict -}}
{{- if eq (toString $quantity) "" }}{{ $_ := unset $target $name }}{{ else }}{{ $_ := set $target $name (toString $quantity) }}{{ end -}}
{{- end -}}
{{- if not $target }}{{ $_ := unset $resources $kind }}{{ end -}}
{{- end -}}
{{- toJson $resources -}}
{{- end -}}
