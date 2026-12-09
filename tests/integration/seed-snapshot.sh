#!/usr/bin/env bash
# Publish a HealthSnapshot computed from the running nodes into local KV.
#   seed-snapshot.sh [--keep-epoch]
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/_common.sh"
exec python3 "$MNR_ROOT/tests/integration/seed_snapshot.py" "$@"
