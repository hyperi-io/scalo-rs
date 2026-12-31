#!/usr/bin/env bash
# Project:   scalo
# File:      scripts/bench-gate.sh
# Purpose:   Fail when a criterion benchmark's median regresses past a bound
#
# License:   Apache-2.0
# Copyright: (c) 2026 HYPERI PTY LIMITED
#
# Usage: scripts/bench-gate.sh [CRITERION_DIR] [MAX_REGRESSION]
#
# Reads every <bench>/change/estimates.json criterion wrote when a run compared
# itself with a saved baseline, and fails when any median is more than
# MAX_REGRESSION slower (default 0.05, five percent). CRITERION_DIR defaults to
# $CARGO_TARGET_DIR/criterion, else target/criterion.
#
#   git switch <base>   && cargo bench -p scalo-bench --features rules --bench rules_benchmark -- --save-baseline base
#   git switch <change> && cargo bench -p scalo-bench --features rules --bench rules_benchmark -- --baseline base
#   scripts/bench-gate.sh
#
# A <base> older than crates/ has no scalo-bench: leave `-p scalo-bench` out there.
#
# Needs jq.

set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
dir="${1:-${CARGO_TARGET_DIR:-$root/target}/criterion}"
max="${2:-0.05}"

if ! command -v jq >/dev/null; then
  echo "bench-gate: jq is not on PATH" >&2
  exit 2
fi

if ! jq -en --argjson max "$max" '$max | numbers | . >= 0 and . < infinite' >/dev/null 2>&1; then
  echo "bench-gate: MAX_REGRESSION is a number like 0.05, not '$max'" >&2
  exit 2
fi

if ! found="$(find "$dir" -path '*/change/estimates.json' -print | sort)"; then
  echo "bench-gate: $dir can't be searched" >&2
  exit 2
fi
changes=()
while IFS= read -r file; do
  [[ -z "$file" ]] || changes+=("$file")
done <<< "$found"
if (( ${#changes[@]} == 0 )); then
  echo "bench-gate: no change/estimates.json under $dir; run the bench with --baseline first" >&2
  exit 2
fi

failures=0
for file in "${changes[@]}"; do
  bench="${file#"$dir"/}"
  bench="${bench%/change/estimates.json}"
  if ! median="$(jq -er '.median.point_estimate | numbers' "$file")"; then
    echo "bench-gate: $file has no median" >&2
    exit 2
  fi
  if jq -en --argjson median "$median" --argjson max "$max" '$median <= $max' >/dev/null; then
    echo "ok: $bench median changed by $median"
  else
    echo "FAIL: $bench median changed by $median, over the bound of $max" >&2
    failures=$((failures + 1))
  fi
done

if (( failures > 0 )); then
  echo "bench-gate: $failures benchmark(s) regressed past $max" >&2
  exit 1
fi
echo "bench-gate: ${#changes[@]} benchmark(s) within $max of the baseline"
