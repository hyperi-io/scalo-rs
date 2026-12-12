#!/usr/bin/env python3
# Project:   scalo
# File:      scripts/gen_instr_fixture.py
# Purpose:   Write or check the instr bench's fixed-seed record fixture
#
# License:   Apache-2.0
# Copyright: (c) 2026 HYPERI PTY LIMITED
"""Write benches/instr/fixtures/records.ndjson: 64 JSON log lines, 136 B to 2.6 KiB.

The seed is fixed, so every run writes the same bytes. Changing the output changes
every arm's input fingerprint, which restarts every W row's baseline.

    scripts/gen_instr_fixture.py            # rewrite the fixture
    scripts/gen_instr_fixture.py --check    # fail when the committed fixture differs
"""

import json
import random
import sys
from pathlib import Path

FIXTURE = (
    Path(__file__).resolve().parent.parent / "benches/instr/fixtures/records.ndjson"
)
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


def main(argv: list[str]) -> int:
    """Rewrite the fixture, or with --check compare it with the generator's output.

    Args:
        argv: The arguments after the program name.

    Returns:
        0 on success, 1 when --check finds a difference, 2 on a usage error.
    """
    text = records()
    if argv == ["--check"]:
        if FIXTURE.read_text(encoding="utf-8") != text:
            sys.stderr.write(f"{FIXTURE} differs from the generator's output\n")
            return 1
        return 0
    if argv:
        sys.stderr.write("usage: gen_instr_fixture.py [--check]\n")
        return 2
    FIXTURE.write_text(text, encoding="utf-8", newline="\n")
    sizes = sorted(len(line) for line in text.splitlines())
    median = sizes[len(sizes) // 2]
    sys.stdout.write(
        f"{len(sizes)} records, {sizes[0]}..{sizes[-1]} B, median {median} B\n"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
