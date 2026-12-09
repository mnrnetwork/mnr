#!/usr/bin/env bash
# Restart the Worker process = the local stand-in for a Durable Object
# eviction (isolate memory, in-memory auth cache and DO instances are lost;
# the KV snapshot survives). Used by tests/chaos/do-eviction.sh.
set -euo pipefail
here="$(dirname "${BASH_SOURCE[0]}")"
"$here/stop-worker.sh"
"$here/start-worker.sh"
