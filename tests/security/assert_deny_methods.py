#!/usr/bin/env python3
"""CI security gate (Stage 1 plan §3.3/§8): admin/denied methods resolve to DENY.

Parses the Worker's method policy table (`apps/edge/src/methods.ts`) and
asserts, without a TypeScript toolchain:

  G1. Every admin / mining / logging / peer / template method in the plan's
      deny set is declared with `deny(...)` and nothing else.
  G2. Wallet-RPC methods are NOT-DAEMON (`notDaemon(...)`) → -32601 + hint.
  G3. `DENY_FALLBACK` is `Class.Deny` with `timeout_ms: 0` and `lookupOrDeny`
      falls back to it, so anything unknown is denied (deny-by-default).
  G4. No method entry is duplicated under two classes and there is no
      wildcard entry (the table is an explicit allow-list).

The behavioural counterpart runs in CI:
  cd apps/edge && npx vitest run test/gateway.test.ts -t "method policy surface"
"""

from __future__ import annotations

import re
import sys
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
METHODS = ROOT / "apps" / "edge" / "src" / "methods.ts"

HELPERS = {
    "immutable",
    "swr",
    "txConditional",
    "outputsConditional",
    "stream",
    "passthrough",
    "broadcast",
    "notDaemon",
    "deny",
}

# Plan §3.3 "DENY": admin, mining, logging, peer manipulation, template/pow,
# restricted-gated calls that must never be proxied.
REQUIRED_DENY = [
    "get_alt_blocks_hashes",
    "start_mining",
    "stop_mining",
    "mining_status",
    "save_bc",
    "get_peer_list",
    "set_log_hash_rate",
    "set_log_level",
    "set_log_categories",
    "stop_daemon",
    "get_net_stats",
    "set_limit",
    "out_peers",
    "in_peers",
    "update",
    "pop_blocks",
    "get_connections",
    "get_bans",
    "set_bans",
    "banned",
    "flush_txpool",
    "relay_tx",
    "sync_info",
    "prune_blockchain",
    "get_coinbase_tx_sum",
    "get_alternate_chains",
    "flush_cache",
    "get_block_template",
    "getblocktemplate",
    "get_miner_data",
    "calc_pow",
    "add_aux_pow",
    "submit_block",
    "submitblock",
    "generateblocks",
]

# Wallet-RPC surface is permanently out of scope (plan §1): -32601 + hint.
REQUIRED_NOT_DAEMON = [
    "check_tx_key",
    "check_tx_proof",
    "check_spend_proof",
    "check_reserve_proof",
]

ENTRY = re.compile(r"\b([A-Za-z][A-Za-z0-9]*)\(\s*'([^']+)'")
METHOD_SHAPE = re.compile(r"^/?[a-z0-9_./]+$")

failures: list[str] = []


def check(ok: bool, ok_msg: str, bad_msg: str) -> None:
    if ok:
        print(f"PASS deny-methods: {ok_msg}")
    else:
        failures.append(bad_msg)
        print(f"FAIL deny-methods: {bad_msg}")


def main() -> int:
    if not METHODS.is_file():
        print(f"FAIL deny-methods: {METHODS} not found")
        return 1

    text = METHODS.read_text(encoding="utf-8")
    table_body = text[text.index("export const TABLE"):] if "export const TABLE" in text else text

    by_class: dict[str, set[str]] = defaultdict(set)
    seen: dict[str, set[str]] = defaultdict(set)
    unknown_helpers: list[str] = []
    bad_shapes: list[str] = []

    for helper, method in ENTRY.findall(table_body):
        if helper not in HELPERS:
            # e.g. `new Map(...)`, `const p = (` style misses — only flag
            # identifiers that look like class helpers but are not known.
            if helper in {"deny", "swr", "passthrough", "broadcast"} or helper.endswith("Conditional") or helper == "stream":
                unknown_helpers.append(f"{helper}('{method}')")
            continue
        by_class[helper].add(method)
        seen[method].add(helper)
        if not METHOD_SHAPE.match(method):
            bad_shapes.append(method)

    deny = {m.lstrip("/") for m in by_class["deny"]}
    not_daemon = {m.lstrip("/") for m in by_class["notDaemon"]}
    # Classify under the normalised name so a legacy alias `deny('/start_mining')`
    # and a JSON-RPC alias `deny('start_mining')` are one method.
    normalised: dict[str, set[str]] = defaultdict(set)
    for helper, methods in by_class.items():
        for m in methods:
            normalised[m.lstrip("/")].add(helper)

    missing_deny = [m for m in REQUIRED_DENY if m not in deny]
    check(
        not missing_deny,
        f"all {len(REQUIRED_DENY)} admin/denied methods resolve to DENY",
        f"methods missing from DENY: {missing_deny}",
    )

    missing_wallet = [m for m in REQUIRED_NOT_DAEMON if m not in not_daemon]
    check(
        not missing_wallet,
        f"all {len(REQUIRED_NOT_DAEMON)} wallet-rpc methods are NOT-DAEMON (-32601 + hint)",
        f"wallet-rpc methods not NOT-DAEMON: {missing_wallet}",
    )

    # A required-deny method must not be routed by any other class.
    conflicts = sorted(
        f"{m} -> {sorted(normalised[m])}"
        for m in REQUIRED_DENY
        if m in normalised and normalised[m] != {"deny"}
    )
    check(
        not conflicts,
        "no admin method is also routed under a non-deny class",
        f"conflicting classifications: {conflicts}",
    )

    dupes = sorted(m for m, classes in seen.items() if len(classes) > 1)
    check(
        not dupes,
        f"no method is classified under two classes ({len(seen)} unique methods)",
        f"methods classified twice: {dupes}",
    )

    check(
        not bad_shapes,
        f"every method matches the explicit allow-list shape ({len(seen)} entries)",
        f"unexpected method tokens (wildcard/injection risk): {bad_shapes}",
    )

    check(
        not unknown_helpers,
        "no unknown class helper is used in TABLE",
        f"unknown class helpers: {unknown_helpers}",
    )

    # DENY_FALLBACK must be Class.Deny / timeout 0 and used by lookupOrDeny.
    fallback = re.search(
        r"export const DENY_FALLBACK[^{]*\{(?P<body>.*?)\};", text, re.DOTALL
    )
    check(
        bool(fallback)
        and "Class.Deny" in fallback.group("body")
        and re.search(r"timeout_ms:\s*0\b", fallback.group("body")) is not None,
        "DENY_FALLBACK is Class.Deny with timeout_ms 0",
        "DENY_FALLBACK is not Class.Deny/timeout 0",
    )
    check(
        re.search(r"lookupOrDeny[\s\S]{0,300}\?\?\s*DENY_FALLBACK", text) is not None,
        "lookupOrDeny() falls back to DENY_FALLBACK (deny-by-default)",
        "lookupOrDeny() does not fall back to DENY_FALLBACK",
    )

    if failures:
        print(f"FAIL deny-methods: {len(failures)} assertion(s) failed")
        return 1
    print(f"PASS deny-methods: table verified ({len(seen)} methods, deny={len(deny)}, wallet-rpc={len(not_daemon)})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
