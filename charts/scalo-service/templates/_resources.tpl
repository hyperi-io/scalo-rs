{{/*
scalo-service.resources -- requests and limits as JSON: the library default, then the
contract's memory profile, then the contract's resources, then `resources` in values. An
empty string in values drops that entry, for a deployment that runs without, say, a CPU
limit.

The memory profile requests its average and limits its highest sample plus 25 percent,
because a bench window samples the peak, it never bounds it. The figure matches
MEMORY_LIMIT_HEADROOM_PERCENT in crates/scalo/src/sub/deployment/memory_profile.rs. Helm reads the figures as
floats, so they go through int64 before toString, or 104857600 renders as 1.048576e+08.

A request above the limit is refused by Kubernetes, so the limit rises to the request.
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
{{- $requested := get (get $resources "requests" | default dict) "memory" | default "" -}}
{{- $limited := get (get $resources "limits" | default dict) "memory" | default "" -}}
{{- if and $requested $limited -}}
{{- $request := include "scalo-service.quantityBytes" $requested | float64 -}}
{{- $limit := include "scalo-service.quantityBytes" $limited | float64 -}}
{{- if and (ge $request 0.0) (ge $limit 0.0) (gt $request $limit) -}}
{{- $_ := set (get $resources "limits") "memory" $requested -}}
{{- end -}}
{{- end -}}
{{- toJson $resources -}}
{{- end -}}

{{/*
scalo-service.quantityBytes -- a Kubernetes memory quantity in bytes, or -1 for one this
cannot read (an exponent, or a milli suffix), so the caller leaves it alone.
*/}}
{{- define "scalo-service.quantityBytes" -}}
{{- $text := toString . -}}
{{- $number := regexFind "^[0-9]+(\\.[0-9]+)?" $text -}}
{{- $units := dict "" 1 "k" 1000 "M" 1000000 "G" 1000000000 "T" 1000000000000 "P" 1000000000000000 "Ki" 1024 "Mi" 1048576 "Gi" 1073741824 "Ti" 1099511627776 "Pi" 1125899906842624 -}}
{{- $unit := trimPrefix $number $text -}}
{{- if and $number (hasKey $units $unit) -}}
{{- mulf $number (get $units $unit) -}}
{{- else -}}
-1
{{- end -}}
{{- end -}}
