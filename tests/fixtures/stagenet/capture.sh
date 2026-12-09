#!/usr/bin/env bash
# capture.sh — record raw stagenet monerod RPC request/response pairs.
#
# Reproducible capture used for the fixtures in this directory. It talks only
# to a task-local monerod on the loopback interface; it never contacts an
# external node. Run it from any directory:
#
#   BASE=http://127.0.0.1:18091 bash tests/fixtures/stagenet/capture.sh
#
# The daemon used for the committed fixtures was the SHA-256-verified official
# mac/arm64 v0.18.5.5 binary launched as:
#
#   monerod --stagenet --offline --restricted-rpc \
#           --rpc-bind-ip 127.0.0.1 --rpc-bind-port 18091
#
# The chain is genesis-only (offline, no peers): height 0 / block count 1.
# The point of these fixtures is the wire shape of real responses, not deep
# chain data; mainnet structure comes from crates/core/fixtures/mainnet.

set -u
BASE=${BASE:-http://127.0.0.1:18091}
DIR=$(cd "$(dirname "$0")" && pwd)
JR="$DIR/json_rpc"
LG="$DIR/legacy"
mkdir -p "$JR" "$LG"

# --noproxy: the host sets http_proxy; loopback must not be proxied.
CURL=(curl -sS --noproxy '*' -m 10)

jsonrpc() { # key method params-json
  local key=$1 method=$2 params=$3
  printf '{"jsonrpc":"2.0","id":"0","method":"%s","params":%s}' "$method" "$params" \
    > "$JR/$key.request.json"
  "${CURL[@]}" -X POST "$BASE/json_rpc" \
    -H 'Content-Type: application/json' \
    --data-binary "@$JR/$key.request.json" \
    -D "$JR/$key.http.headers" -o "$JR/$key.response.json" -w '%{http_code}' \
    > "$JR/$key.http.status"
  echo "json_rpc $method -> $(cat "$JR/$key.http.status")"
}

legacy() { # key path body-json
  local key=$1 path=$2 body=$3 ext=json
  case "$path" in *.bin) ext=bin ;; esac
  printf '%s' "$body" > "$LG/$key.request.json"
  "${CURL[@]}" -X POST "$BASE$path" \
    -H 'Content-Type: application/json' \
    --data-binary "@$LG/$key.request.json" \
    -D "$LG/$key.http.headers" -o "$LG/$key.response.$ext" -w '%{http_code}' \
    > "$LG/$key.http.status"
  echo "legacy $path -> $(cat "$LG/$key.http.status") ($(wc -c < "$LG/$key.response.$ext" | tr -d ' ') body bytes)"
}

GENESIS=76ee3cc98646292206cd3e86f74d88b4dcc1d937088645e9b0cbca84b7ce74eb

jsonrpc get_info          get_info                 '{}'
jsonrpc get_last_block_header get_last_block_header '{}'
jsonrpc get_block_0       get_block                '{"height":0}'
jsonrpc get_block_1_error get_block                '{"height":1}'
jsonrpc get_block_header_by_height_0 get_block_header_by_height '{"height":0}'
jsonrpc get_block_header_by_hash_genesis get_block_header_by_hash "{\"hash\":\"$GENESIS\"}"
jsonrpc get_block_headers_range_0_0 get_block_headers_range '{"start_height":0,"end_height":0}'
jsonrpc get_block_count   get_block_count          '{}'
jsonrpc get_fee_estimate  get_fee_estimate         '{}'
jsonrpc hard_fork_info    hard_fork_info           '{}'
jsonrpc get_version       get_version              '{}'
jsonrpc get_output_histogram_0 get_output_histogram '{"amounts":[0],"min_count":0,"max_count":1000,"unlocked":true}'
jsonrpc get_output_distribution_0_0 get_output_distribution '{"amounts":[0],"from_height":0,"to_height":0,"cumulative":true,"binary":false}'

legacy get_info                 /get_info                    '{}'
legacy get_transaction_pool_hashes /get_transaction_pool_hashes.bin '{}'
legacy get_blocks_bin           /get_blocks.bin              '{"block_ids":[],"start_height":0,"prune":false}'
legacy get_hashes_bin           /get_hashes.bin              '{"block_ids":[],"start_height":0}'
legacy get_outs_bin             /get_outs.bin                '{"outputs":[{"amount":0,"index":0}]}'
legacy get_o_indexes_bin        /get_o_indexes.bin           '{"txid":"c099809301da6ad2fde11969b0e9cb291fc698f8dc678cef00506e7baf561de4"}'
