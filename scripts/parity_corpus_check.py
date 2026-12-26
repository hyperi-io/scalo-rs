#!/usr/bin/env python3
# Project:   scalo
# File:      scripts/parity_corpus_check.py
# Purpose:   Fail a change to shared behaviour that leaves its shared corpus alone
#
# License:   Apache-2.0
# Copyright: (c) 2026 HYPERI PTY LIMITED
"""Fail a branch that changes behaviour scalo-py mirrors without its corpus.

scalo-py vendors these corpora and runs them, so a rules, CEL, contract or
masking change that leaves its corpus untouched reaches scalo-py untested. A
commit carrying a `Parity: none` trailer, with the reason after it, passes.

Usage: scripts/parity_corpus_check.py [BASE]

BASE defaults to origin/$GITHUB_BASE_REF, else origin/main.
"""

import os
import re
import subprocess
import sys

# Source paths and the corpus paths that mirror them, both matched by prefix.
SHARED: tuple[tuple[tuple[str, ...], tuple[str, ...]], ...] = (
    (("src/rules/",), ("tests/fixtures/rules_corpus.json",)),
    (
        ("src/expression/profile.rs", "src/transport/filter/classify.rs"),
        ("tests/fixtures/cel_classifier_parity.json",),
    ),
    (
        (
            "src/deployment/contract.rs",
            "src/deployment/contract_identity.rs",
            "src/deployment/contract_schema.rs",
            "src/deployment/capability.rs",
            "src/deployment/native_deps.rs",
            "src/deployment/keda.rs",
        ),
        ("tests/fixtures/contract-parity/", "charts/scalo-service/schema/"),
    ),
    (
        ("src/logger/masking.rs",),
        (
            "tests/fixtures/credential_masking_parity.json",
            "tests/fixtures/json_log_fields_parity.json",
            "tests/fixtures/json_log_line_cap.json",
        ),
    ),
    (("src/secrets/mod.rs",), ("tests/fixtures/secrets_cache_identity_parity.json",)),
    (("src/secrets/crypto.rs",), ("tests/fixtures/secrets_cache_envelope.json",)),
    (
        ("src/config/mod.rs",),
        (
            "tests/fixtures/env_typing_parity.json",
            "tests/fixtures/env_layer_parity.json",
        ),
    ),
    (
        ("src/logger/mod.rs",),
        (
            "tests/fixtures/json_log_line_parity.json",
            "tests/fixtures/json_log_fields_parity.json",
        ),
    ),
    (
        ("src/secrets/vault.rs", "src/secrets/aws.rs", "src/secrets/error.rs"),
        ("tests/fixtures/secrets_stale_parity.json",),
    ),
)

TRAILER = re.compile(r"^Parity:\s*none\b", re.IGNORECASE | re.MULTILINE)


def git(*args: str) -> str:
    """Return the stdout of one git command, raising when it fails."""
    result = subprocess.run(
        ["git", *args],
        check=True,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    return result.stdout


def unmatched(changed: list[str]) -> list[tuple[list[str], tuple[str, ...]]]:
    """Return each changed source group whose corpus did not change, with its files."""
    missing = []
    for sources, corpora in SHARED:
        touched = sorted(path for path in changed if path.startswith(sources))
        corpus_moved = any(path.startswith(corpora) for path in changed)
        if touched and not corpus_moved:
            missing.append((touched, corpora))
    return missing


def main() -> int:
    """Check the branch against BASE and return the exit code."""
    base_ref = os.environ.get("GITHUB_BASE_REF")
    default_base = f"origin/{base_ref}" if base_ref else "origin/main"
    base = sys.argv[1] if len(sys.argv) > 1 else default_base
    missing = unmatched(git("diff", "--name-only", f"{base}...HEAD").split())
    if not missing:
        return 0
    if TRAILER.search(git("log", "--format=%B", f"{base}..HEAD")):
        print(
            "parity-corpus-check: a commit says `Parity: none`, so no corpus change is needed"
        )
        return 0
    for touched, corpora in missing:
        print(
            f"parity-corpus-check: {', '.join(touched)} changed, but {', '.join(corpora)} did not",
            file=sys.stderr,
        )
    print(
        "parity-corpus-check: add the cases scalo-py should run, or a `Parity: none` trailer saying why none",
        file=sys.stderr,
    )
    return 1


if __name__ == "__main__":
    sys.exit(main())
