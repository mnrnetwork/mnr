#!/usr/bin/env python3
"""Mint a Stage-1 shaped tenant token and its KV tenant record.

Token: `sub_` + base58(32 random bytes) — same shape as apps/edge/src/auth.ts
(`/^sub_[1-9A-HJ-NP-Za-km-z]{40,60}$/`). The record is a TenantRecord.

Prints the token on stdout ONLY when `--print-token` is given; otherwise prints
just the hash prefix so CI logs never contain a usable credential.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import secrets
import time

ALPHABET = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"


def base58(data: bytes) -> str:
    n = int.from_bytes(data, "big")
    out = ""
    while n:
        n, r = divmod(n, 58)
        out = ALPHABET[r] + out
    # leading zero bytes → '1's
    for b in data:
        if b == 0:
            out = "1" + out
        else:
            break
    return out or "1"


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--record", required=True, help="where to write the tenant record JSON")
    ap.add_argument("--tenant-id", default="ci-integration")
    ap.add_argument("--tier", default="free", choices=["free", "pro", "business", "sovereign"])
    ap.add_argument("--valid-seconds", type=int, default=3600)
    ap.add_argument("--print-token", action="store_true")
    args = ap.parse_args()

    token = "sub_" + base58(secrets.token_bytes(32))
    token_hash = hashlib.sha256(token.encode()).hexdigest()
    now_ms = int(time.time() * 1000)
    record = {
        "tenant_id": args.tenant_id,
        "tier": args.tier,
        "valid_until": now_ms + args.valid_seconds * 1000,
        "status": "active",
    }
    with open(args.record, "w", encoding="utf-8") as fh:
        json.dump(record, fh)
        fh.write("\n")

    if args.print_token:
        print(token)
    else:
        print(f"minted tenant token; hash prefix {token_hash[:8]} (tenant {args.tenant_id}, tier {args.tier})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
