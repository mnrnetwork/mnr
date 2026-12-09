#!/usr/bin/env python3
"""CI security gate (Stage 1 plan §4/§8): every monerod unit runs restricted.

Asserts, from the committed infra text (no YAML library needed):

  G1. `infra/ansible/group_vars/all.yml` pins monerod by version + sha256 and
      its flag line carries `--restricted-rpc`, `--rpc-bind-ip 127.0.0.1`,
      `--rpc-bind-port {{ monero_rpc_port }}`, `--confirm-external-bind=0`
      and `--log-level 0`, and never binds RPC on 0.0.0.0.
  G2. Every monerod ExecStart template expands `{{ monero_flags_extra }}`
      (so the restricted flags above are always present), and adds
      `--prune-blockchain` only under `{% if monero_prune %}`.
  G3. The inventory has exactly 3 nodes: 2 full (node-a, node-b) + 1 pruned
      (node-c), and `monero_prune: true` appears exactly once.
  G4. The node-agent binds loopback only (127.0.0.1).
  G5. The stagenet integration compose file also passes `--restricted-rpc`
      and `--stagenet` on every monerod service.

Exit 0 = all hold; 1 = violation (printed with file).
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
INFRA = ROOT / "infra" / "ansible"
GROUP_VARS = INFRA / "group_vars" / "all.yml"
INVENTORY = INFRA / "inventory.example.yml"
COMPOSE = ROOT / "tests" / "docker" / "docker-compose.stagenet.yml"

failures: list[str] = []


def check(ok: bool, ok_msg: str, bad_msg: str) -> None:
    if ok:
        print(f"PASS restricted-rpc: {ok_msg}")
    else:
        failures.append(bad_msg)
        print(f"FAIL restricted-rpc: {bad_msg}")


def read(path: Path) -> str:
    return path.read_text(encoding="utf-8") if path.is_file() else ""


def flags_block(text: str) -> str:
    """Collect the folded scalar that follows `monero_flags_extra:` in all.yml."""
    out: list[str] = []
    capture = False
    for line in text.splitlines():
        if re.match(r"^monero_flags_extra\s*:", line):
            capture = True
            out.append(line.split(":", 1)[1])
            continue
        if capture:
            if line.strip() == "" or line.startswith((" ", "\t")):
                out.append(line)
            else:
                break
    return "\n".join(out)


def main() -> int:
    gv = read(GROUP_VARS)
    if not gv:
        print(f"FAIL restricted-rpc: {GROUP_VARS} not found")
        return 1

    version = re.search(r"^monero_version:\s*(\S+)", gv, re.MULTILINE)
    sha = re.search(r"^monero_sha256:\s*\"?([0-9a-fA-F]{64})\"?", gv, re.MULTILINE)
    check(
        bool(version) and re.fullmatch(r"v\d+\.\d+\.\d+\.\d+", version.group(1)) is not None,
        f"monerod pinned by version ({version.group(1) if version else '?'})",
        "monero_version is missing or not an exact vX.Y.Z.W pin",
    )
    check(bool(sha), "monerod archive pinned by sha256", "monero_sha256 missing/not 64 hex")

    flags = flags_block(gv)
    required = [
        "--restricted-rpc",
        "--rpc-bind-ip 127.0.0.1",
        "--rpc-bind-port {{ monero_rpc_port }}",
        "--confirm-external-bind=0",
        "--log-level 0",
    ]
    missing = [t for t in required if t not in flags]
    check(
        not missing,
        "flag line carries --restricted-rpc + loopback RPC bind + log-level 0",
        f"flag line missing: {missing}",
    )
    check(
        "--rpc-bind-ip 0.0.0.0" not in flags and "--disable-rpc-ban" not in flags,
        "no public RPC bind / rpc-ban bypass in the node flag line",
        "flag line contains a public RPC bind or rpc-ban bypass",
    )

    # Every monerod unit template must expand the shared flag line.
    units = sorted(INFRA.glob("roles/*/templates/*.service.j2"))
    monerod_units = [u for u in units if "monerod" in u.name.lower()]
    check(bool(monerod_units), f"monerod unit template present ({len(monerod_units)})", "no monerod .service.j2 template found")
    for unit in monerod_units:
        body = read(unit)
        exec_lines = [ln for ln in body.splitlines() if ln.strip().startswith("ExecStart=")]
        ok_exec = bool(exec_lines) and all(
            "monero_flags_extra" in ln for ln in exec_lines if "monerod" in ln
        )
        check(
            ok_exec,
            f"{unit.relative_to(ROOT)} ExecStart expands {{{{ monero_flags_extra }}}} (restricted)",
            f"{unit.relative_to(ROOT)} ExecStart does not expand monero_flags_extra",
        )
        prune_ok = "--prune-blockchain" not in body or bool(
            re.search(r"\{%-?\s*if\s+monero_prune\s*-?%\}.*--prune-blockchain", body, re.DOTALL)
        )
        check(prune_ok, f"{unit.relative_to(ROOT)} gates --prune-blockchain behind monero_prune", f"{unit.relative_to(ROOT)} adds --prune-blockchain unconditionally")

    # Inventory: 3 nodes, 2 full + 1 pruned.
    inv = read(INVENTORY)
    hosts = re.findall(r"^\s{12}([a-z0-9-]+):\s*$", inv, re.MULTILINE)
    check(
        hosts == ["node-a", "node-b", "node-c"],
        f"inventory declares the 3-node mesh {hosts}",
        f"inventory hosts unexpected: {hosts}",
    )
    check(
        inv.count("monero_prune: true") == 1,
        "exactly one node (node-c) sets monero_prune: true",
        f"monero_prune: true count = {inv.count('monero_prune: true')} (expected 1)",
    )

    # node-agent loopback-only.
    bind = re.search(r"^node_agent_bind:\s*(\S+)", gv, re.MULTILINE)
    check(
        bool(bind) and bind.group(1) == "127.0.0.1",
        "node-agent binds 127.0.0.1 only",
        f"node_agent_bind is not 127.0.0.1 ({bind.group(1) if bind else 'missing'})",
    )
    healthz = read(INFRA / "roles" / "node_agent" / "files" / "healthz.py")
    check(
        bool(healthz) and "0.0.0.0" not in healthz,
        "node-agent healthz.py never binds a public interface",
        "node-agent healthz.py binds 0.0.0.0 or is missing",
    )

    # Stagenet compose: restricted + stagenet on every monerod service.
    compose = read(COMPOSE)
    if compose:
        services = re.findall(
            r"\n  (monerod-[a-z]+):\n(?P<body>.*?)(?=\n  [a-z][a-z0-9-]*:\n|\nvolumes:|\Z)",
            compose,
            re.DOTALL,
        )
        bad = [
            name
            for name, block in services
            if "--restricted-rpc" not in block or "--stagenet" not in block
        ]
        check(
            bool(services) and not bad,
            f"all {len(services)} stagenet compose monerod services pass --stagenet --restricted-rpc",
            f"compose monerod services without --stagenet/--restricted-rpc: {bad or 'none found'}",
        )
        image = re.search(r"^\s*image:\s*monero/monero:(\S+)", compose, re.MULTILINE)
        check(
            bool(image)
            and bool(version)
            and image.group(1) == version.group(1).lstrip("v"),
            f"test image tag matches the infra monerod pin ({image.group(1) if image else '?'})",
            f"compose image tag {image.group(1) if image else '<missing>'} != infra pin {version.group(1) if version else '?'}",
        )
    else:
        check(False, "", f"{COMPOSE.relative_to(ROOT)} not found")

    if failures:
        print(f"FAIL restricted-rpc: {len(failures)} assertion(s) failed")
        return 1
    print("PASS restricted-rpc: monerod restricted on every unit, inventory and test stack")
    return 0


if __name__ == "__main__":
    sys.exit(main())
