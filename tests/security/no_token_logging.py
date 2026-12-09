#!/usr/bin/env python3
"""CI security gate (Stage 1 plan §8 / goal #2252).

Proves two properties over EVERY scanned source root — `apps/edge/src` (plan
§3) and `services/billing/src` (plan §5), see SCAN_ROOTS:

  G0. Every scanned root exists and holds at least one .ts file. A root with
      nothing to scan must NOT report PASS (fail closed, as in
      assert_header_allowlist.sh Gate 0).
  G1. The request path is NEVER logged: `console.*` is only permitted in the
      Worker's health module (`do/HealthProber.ts`, `do/health/engine.ts`)
      where the message is an aggregate reorg notice. Every other module is a
      request-path module and must stay silent (the URL/path contains the
      tenant token). Billing has no console.* exemption at all.
  G2. No log sink — `console.*`, Analytics Engine `writeDataPoint`, its
      `blobs:`/`indexes:` fields, or `navigator.sendBeacon` — ever carries a
      token / Authorization / password / secret / client-IP value. The only
      permitted tenant identifier is the 8-char `tokenHash(...).slice(0, 8)`
      handle (plan §3.6).

Exit 0 = both properties hold across every root; 1 = at least one violation
(printed with root/file:line), or a root that cannot be scanned. Dependency-free
on purpose: CI runs it before `npm ci`.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
# The wording this gate enforces is "the token never reaches ANY log sink", so
# every source root that can see a tenant token is scanned: the Worker
# (plan §3) AND the billing service (plan §5). Adding a root here widens the
# guarantee; removing one silently narrows it.
SRC = ROOT / "apps" / "edge" / "src"
BILLING_SRC = ROOT / "services" / "billing" / "src"
SCAN_ROOTS = (SRC, BILLING_SRC)

CONSOLE = re.compile(r"console\.(log|info|warn|error|debug|trace)\b")
SINK = re.compile(
    r"(console\.(?:log|info|warn|error|debug|trace)\b"
    r"|writeDataPoint\b"
    r"|sendBeacon\b"
    r"|\bblobs\s*:"
    r"|\bindexes\s*:)"
)
SENSITIVE = re.compile(
    r"(?P<term>\btoken\b|\btokens\b|authorization|password|passwd|secret|bearer"
    r"|x-forwarded-for|cf-connecting-ip|x-real-ip|true-client-ip)",
    re.IGNORECASE,
)

# The only files allowed to call console.*: the health module's aggregate
# error paths (snapshot sink / reorg), which carry no request data. Paths are
# relative to apps/edge/src only — billing/src has no console.* exemption.
CONSOLE_ALLOWED = {Path("do/HealthProber.ts"), Path("do/health/engine.ts")}

# Analytics Engine: only the 8-char hash prefix is allowed. A whole
# `tokenHash(x)` (no slice) or a raw `token` reference is a violation.
SLICE_RE = re.compile(r"slice\(\s*0\s*,\s*8\s*\)")


def strip_comments(text: str) -> str:
    """Remove // and /* */ comments while keeping line numbering stable."""
    out: list[str] = []
    in_block = False
    for line in text.splitlines():
        buf = []
        i = 0
        while i < len(line):
            if in_block:
                end = line.find("*/", i)
                if end == -1:
                    i = len(line)
                else:
                    in_block = False
                    i = end + 2
                continue
            if line.startswith("/*", i):
                in_block = True
                i += 2
                continue
            if line.startswith("//", i):
                break
            buf.append(line[i])
            i += 1
        out.append("".join(buf))
    return "\n".join(out)


def main() -> int:
    # Fail closed, mirroring assert_header_allowlist.sh Gate 0: a root that is
    # missing, or that holds zero .ts files, must NOT produce PASS-across-0-files.
    scanned: list[tuple[Path, Path]] = []  # (absolute path, owning root)
    for root in SCAN_ROOTS:
        label = root.relative_to(ROOT).as_posix()
        if not root.is_dir():
            print(f"FAIL no-token-logging: source tree {label} not found (fail closed)")
            return 1
        found = sorted(p for p in root.rglob("*.ts") if p.is_file())
        if not found:
            print(
                f"FAIL no-token-logging: {label} contains zero .ts files — "
                f"nothing to scan, scans would pass vacuously (fail closed)"
            )
            return 1
        scanned.extend((p, root) for p in found)

    files = [p for p, _ in scanned]
    violations: list[str] = []
    console_allowed_hits = 0

    for path, root in scanned:
        rel = path.relative_to(root)
        lines = strip_comments(path.read_text(encoding="utf-8")).splitlines()
        for idx, line in enumerate(lines, start=1):
            console_match = CONSOLE.search(line)
            if console_match:
                if root == SRC and rel in CONSOLE_ALLOWED:
                    console_allowed_hits += 1
                else:
                    violations.append(
                        f"{root.relative_to(ROOT).as_posix()}/{rel}:{idx}: "
                        f"request-path module logs via console.*: {line.strip()}"
                    )

            if not SINK.search(line):
                continue
            window = "\n".join(lines[idx - 1 : idx + 4])
            for m in SENSITIVE.finditer(window):
                # The sole permitted identifier is the 8-char hash prefix.
                if "token" in m.group("term").lower() and SLICE_RE.search(window):
                    continue
                violations.append(
                    f"{root.relative_to(ROOT).as_posix()}/{rel}:{idx}: "
                    f"log sink references '{m.group('term')}': {line.strip()}"
                )
                break

    if violations:
        for v in violations:
            print(f"FAIL no-token-logging: {v}")
        return 1

    per_root = ", ".join(
        f"{root.relative_to(ROOT).as_posix()}={sum(1 for p, r in scanned if r == root)}"
        for root in SCAN_ROOTS
    )
    print(
        "PASS no-token-logging: 0 log sinks reference a token/authorization/secret "
        f"across {len(files)} .ts files ({per_root}) "
        f"({console_allowed_hits} aggregate console.* call(s), health module only)"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
