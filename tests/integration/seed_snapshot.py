#!/usr/bin/env python3
"""Compute and publish a HealthSnapshot for the local harness.

Queries each node's `get_info` (legacy GET) and `get_last_block_header`
(JSON-RPC POST), then applies the plan §3.5 quorum rule: the quorum tip is the
highest height on which >= 2/3 of the nodes agree on the top-block hash;
`degraded` when no such majority exists. Writes the versioned snapshot to
KV `health:snapshot` exactly as the HealthProber would, so the Worker's SWR /
IMMUTABLE caching and stale-snapshot rules can be exercised in the nightly.

Epoch: bumped on every seed (default) so a re-seed invalidates IMMUTABLE
entries; pass --keep-epoch to keep the previous epoch (cache survives).
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def snapshot_schema_version() -> int:
    """Read SNAPSHOT_VERSION from the Worker's health types (single source)."""
    text = (ROOT / "apps" / "edge" / "src" / "do" / "health" / "types.ts").read_text()
    match = re.search(r"SNAPSHOT_VERSION\s*=\s*(\d+)", text)
    return int(match.group(1)) if match else 1


def http_json(url: str, payload: dict | None = None, timeout: float = 5.0) -> tuple[dict, float]:
    started = time.monotonic()
    if payload is None:
        req = urllib.request.Request(url, method="GET")
    else:
        req = urllib.request.Request(
            url,
            data=json.dumps(payload).encode(),
            method="POST",
            headers={"Content-Type": "application/json"},
        )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        body = json.loads(resp.read().decode())
    return body, (time.monotonic() - started) * 1000.0


def probe(node_id: str, url: str, pruned: bool) -> dict:
    try:
        info, latency = http_json(f"{url}/get_info")
        info = info.get("result", info)
        header, _ = http_json(
            f"{url}/json_rpc",
            {"jsonrpc": "2.0", "id": "0", "method": "get_last_block_header"},
        )
        bh = header.get("result", {}).get("block_header", {})
        height = int(info.get("height", bh.get("height", 0)))
        top_hash = str(bh.get("hash") or info.get("top_block_hash") or "")
        return {
            "id": node_id,
            "url": url,
            "healthy": True,
            "pruned": pruned,
            "height": height,
            "top_block_hash": top_hash,
            "on_quorum_tip": False,
            "ema_latency_ms": round(latency, 1),
        }
    except Exception as exc:  # noqa: BLE001 - any failure = unhealthy node
        print(f"warn: node {node_id} ({url}) unreachable: {exc}", file=sys.stderr)
        return {
            "id": node_id,
            "url": url,
            "healthy": False,
            "pruned": pruned,
            "height": 0,
            "top_block_hash": "",
            "on_quorum_tip": False,
            "ema_latency_ms": 0.0,
        }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--node-a", default=os.environ.get("MNR_NODE_A_URL", "http://127.0.0.1:18091"))
    ap.add_argument("--node-b", default=os.environ.get("MNR_NODE_B_URL", "http://127.0.0.1:18092"))
    ap.add_argument("--node-c", default=os.environ.get("MNR_NODE_C_URL", "http://127.0.0.1:18093"))
    ap.add_argument("--run-dir", default=os.environ.get("MNR_RUN_DIR", str(ROOT / "tests" / ".run")))
    ap.add_argument("--epoch-file", default=os.environ.get("MNR_EPOCH_FILE"))
    ap.add_argument("--keep-epoch", action="store_true")
    ap.add_argument("--no-publish", action="store_true", help="write the snapshot file only (harness self-test)")
    args = ap.parse_args()

    run_dir = Path(args.run_dir)
    run_dir.mkdir(parents=True, exist_ok=True)
    epoch_file = Path(args.epoch_file) if args.epoch_file else run_dir / "seed-epoch"

    nodes = [
        probe("a", args.node_a, False),
        probe("b", args.node_b, False),
        probe("c", args.node_c, True),
    ]
    healthy = [n for n in nodes if n["healthy"]]
    total = len(nodes)
    required = (2 * total + 2) // 3  # ceil(2/3 · total) == 2 for 3 nodes

    quorum_tip = None
    quorum_hash = ""
    if len(healthy) >= required:
        groups: dict[tuple[int, str], list[dict]] = {}
        for n in healthy:
            groups.setdefault((n["height"], n["top_block_hash"]), []).append(n)
        candidates = sorted(
            ((h, d) for (h, d), members in groups.items() if len(members) >= required),
            reverse=True,
        )
        if candidates:
            quorum_tip, quorum_hash = candidates[0]
            for n in healthy:
                n["on_quorum_tip"] = n["height"] >= quorum_tip - 1 and n["top_block_hash"] == quorum_hash

    degraded = quorum_tip is None

    previous_epoch = 0
    if epoch_file.is_file():
        try:
            previous_epoch = int(epoch_file.read_text().strip() or "0")
        except ValueError:
            previous_epoch = 0
    epoch = previous_epoch if args.keep_epoch else previous_epoch + 1
    epoch_file.write_text(f"{epoch}\n")

    snapshot = {
        "version": snapshot_schema_version(),
        "epoch": epoch,
        "generated_at": int(time.time() * 1000),
        "quorum_tip": quorum_tip,
        "degraded": degraded,
        "nodes": nodes,
    }
    out = run_dir / "snapshot.json"
    out.write_text(json.dumps(snapshot, indent=2) + "\n")

    if not args.no_publish:
        subprocess.run(
            [str(ROOT / "tests" / "integration" / "kv-put.sh"), "health:snapshot", str(out)],
            check=True,
        )
    print(
        f"seeded health:snapshot epoch={epoch} quorum_tip={quorum_tip} "
        f"degraded={degraded} healthy={len(healthy)}/{total} "
        f"(heights {[n['height'] for n in nodes]})"
    )
    return 0 if healthy else 1


if __name__ == "__main__":
    sys.exit(main())
