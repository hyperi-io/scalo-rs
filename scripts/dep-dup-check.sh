#!/usr/bin/env bash
# Project:   scalo
# File:      scripts/dep-dup-check.sh
# Purpose:   Warning-only dependency-duplication report
# Language:  Bash
#
# License:   Apache-2.0
# Copyright: (c) 2026 HYPERI PTY LIMITED
#
# Prints duplicated crate versions (`cargo tree -d`). WARNING-ONLY: it never
# exits non-zero, because most duplicates are ecosystem-transitional and
# outside our control (see docs/dependency-duplication.md). CI can run it to
# surface drift without gating the build.

set -uo pipefail

FEATURES="${1:-full}"

echo "== dependency duplication (cargo tree -p scalo -d --features ${FEATURES}) =="
if ! tree="$(cargo tree -p scalo -d --features "${FEATURES}" -e normal)"; then
  echo "cargo tree failed, so nothing was counted"
  exit 0
fi
dupes="$(grep -E '^[a-z]' <<<"${tree}" || true)"
count="$(printf '%s\n' "${dupes}" | grep -cE '^[a-z]' || true)"

printf '%s\n' "${dupes}"
echo "----"
echo "duplicate crate versions: ${count}"
echo "(warning-only; tracked in docs/dependency-duplication.md -- not a build gate)"

exit 0
