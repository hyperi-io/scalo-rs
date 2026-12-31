#!/usr/bin/env python3
# Project:   scalo
# File:      scripts/gen_instr_fixture.py
# Purpose:   Write or check the instr bench's fixed-seed record fixture and its committed digests
#
# License:   Apache-2.0
# Copyright: (c) 2026 HYPERI PTY LIMITED
"""Write crates/scalo-bench/benches/instr/fixtures/records.ndjson and crates/scalo-bench/benches/instr/digests.rs.

The fixture is 64 JSON log lines, 136 B to 2.6 KiB. The seed is fixed, so every run
writes the same bytes. Changing the output changes every arm's input fingerprint,
which restarts every W row's baseline.

digests.rs holds each arm's one-batch digest, worked out here rather than by the
bench, so a bench that gets its answer wrong can't agree with itself.

    scripts/gen_instr_fixture.py            # rewrite both files
    scripts/gen_instr_fixture.py --check    # fail when either committed file differs
"""

import json
import random
import sys
from collections.abc import Callable, Sequence
from pathlib import Path

INSTR = Path(__file__).resolve().parent.parent / "crates/scalo-bench/benches/instr"
FIXTURE = INSTR / "fixtures/records.ndjson"
DIGESTS = INSTR / "digests.rs"
MASK = (1 << 64) - 1
WORDS = [
    *("request", "completed", "upstream", "timeout", "retry", "backoff", "session"),
    *("login", "failure", "accepted", "rejected", "cache", "miss", "hit", "write"),
    *("flush", "segment", "partition", "offset", "consumer", "producer", "handshake"),
    *("certificate", "expired", "renewed", "queue", "depth", "drained", "throttled"),
]


def records() -> str:
    """Return the fixture's text, one JSON record a line."""
    rng = random.Random(20261211)
    hosts = [f"web-{i:02d}" for i in range(12)]
    levels = ["debug", "info", "info", "info", "warn", "error"]

    lines = []
    for i in range(64):
        size = rng.choice([0, 0, 1, 1, 1, 2, 3, 6, 12, 40])
        message = " ".join(rng.choice(WORDS) for _ in range(4 + size * 8))
        millis = rng.randrange(1000)
        record = {
            "_table": "events" if i % 3 else "audit",
            "ts": f"2026-12-11T10:{i // 60:02d}:{i % 60:02d}.{millis:03d}Z",
            "host": rng.choice(hosts),
            "level": rng.choice(levels),
            "id": rng.randrange(10**9),
            "message": message,
        }
        if i % 4 == 0:
            record["attrs"] = {
                "region": "ap-southeast-2",
                "pod": f"ingest-{rng.randrange(99):02d}",
                "status": rng.choice([200, 404, 500]),
            }
        lines.append(json.dumps(record, separators=(",", ":")))
    return "\n".join(lines) + "\n"


def weigh(place: int, payload: bytes, key: str) -> int:
    """Return one record's share of a digest, as records.rs `weigh` computes it."""
    first = payload[0] if payload else 0
    last = payload[-1] if payload else 0
    folded = 0
    for byte in key.encode():
        folded = ((folded * 31) & MASK) ^ byte
    mixed = len(payload) ^ first << 16 ^ last << 24 ^ (folded << 32) & MASK
    return (place + 1) * mixed & MASK


def keyed(lines: Sequence[bytes], key: Callable[[int], str]) -> int:
    """Return the digest of `lines` in order, each keyed by `key(place)`."""
    total = 0
    for place, line in enumerate(lines):
        total = (total + weigh(place, line, key(place))) & MASK
    return total


def dlq_share(lines: Sequence[bytes]) -> int:
    """Return W4's digest: each record's first byte and original length."""
    total = 0
    for place, line in enumerate(lines):
        length = ((place + 1) * len(line) & MASK) << 8 & MASK
        total = (total + weigh(place, line[:1], "") + length) & MASK
    return total


def kept_without(lines: Sequence[bytes], holds: bytes) -> int:
    """Return W6's digest of the lines a filter keeps, at their fixture places."""
    total = 0
    for place, line in enumerate(lines):
        if holds not in line:
            total = (total + weigh(place, line, "")) & MASK
    return total


def digests(text: str) -> str:
    """Return digests.rs for the fixture `text`."""
    lines = [line.encode() for line in text.splitlines() if line]
    half = len(lines) // 2
    routed = lines[0::2] + lines[1::2]
    values = [
        ("EVENTS", "Every record keyed `events`.", keyed(lines, lambda _: "events")),
        ("ROUTE_A", "Every record keyed `a`.", keyed(lines, lambda _: "a")),
        (
            "ROUTES_AB",
            "Route `a`'s records (the even places), then route `b`'s.",
            keyed(routed, lambda place: "a" if place < half else "b"),
        ),
        ("UNKEYED", "Every record with no key.", keyed(lines, lambda _: "")),
        ("FIRST", "The first record, with no key.", keyed(lines[:1], lambda _: "")),
        (
            "FIRST_LINE",
            "The first record with its line end, with no key.",
            keyed([lines[0] + b"\n"], lambda _: ""),
        ),
        ("DLQ_SHARE", "Each record's first byte and length.", dlq_share(lines)),
        (
            "WITHOUT_DEBUG",
            "The records a debug-level drop keeps.",
            kept_without(lines, b'"level":"debug"'),
        ),
        (
            "WITHOUT_ERROR",
            "The records an error-level dead-letter keeps.",
            kept_without(lines, b'"level":"error"'),
        ),
    ]
    out = [
        "// Project:   scalo",
        "// File:      crates/scalo-bench/benches/instr/digests.rs",
        "// Purpose:   Each arm's committed one-batch digest, from the fixture alone",
        "// Language:  Rust",
        "//",
        "// License:   Apache-2.0",
        "// Copyright: (c) 2026 HYPERI PTY LIMITED",
        "",
        "//! Written by `scripts/gen_instr_fixture.py`, never by hand.",
    ]
    for name, doc, value in values:
        digits = f"{value:016x}"
        grouped = "_".join(digits[at : at + 4] for at in range(0, 16, 4))
        out += ["", f"/// {doc}", f"pub const {name}: u64 = 0x{grouped};"]
    return "\n".join(out) + "\n"


def main(argv: list[str]) -> int:
    """Rewrite the fixture and digests, or with --check compare them with the output.

    Args:
        argv: The arguments after the program name.

    Returns:
        0 on success, 1 when --check finds a difference, 2 on a usage error.
    """
    text = records()
    files = {FIXTURE: text, DIGESTS: digests(text)}
    if argv == ["--check"]:
        stale = [
            path
            for path, want in files.items()
            if not path.is_file() or path.read_bytes() != want.encode()
        ]
        for path in stale:
            sys.stderr.write(f"{path} differs from the generator's output\n")
        return 1 if stale else 0
    if argv:
        sys.stderr.write("usage: gen_instr_fixture.py [--check]\n")
        return 2
    for path, want in files.items():
        path.write_text(want, encoding="utf-8", newline="\n")
    sizes = sorted(len(line) for line in text.splitlines())
    median = sizes[len(sizes) // 2]
    sys.stdout.write(
        f"{len(sizes)} records, {sizes[0]}..{sizes[-1]} B, median {median} B\n"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
