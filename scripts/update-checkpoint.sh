#!/usr/bin/env bash
#
# Refresh the built-in checkpoint of a network and its ladder: a recent block (number, hash) that
# every Retc binary of the release holds the chain to, as a required block, and one ancestor of it
# every LADDER_STEP blocks down to the highest pin of the chain spec, each held the same way
# (docs/architecture/cheap-chain.md, "The per-release checkpoint").
#
# Usage: scripts/update-checkpoint.sh <classic|mordor>
#
# It edits crates/etc-chainspec/res/checkpoint/<network>.json and nothing else. This is the first
# step of preparing a release: run it (the `update-checkpoint` workflow does), review and merge the
# change, then tag.
#
# How the blocks are chosen:
#
#   1. Every endpoint of the network is asked for its chain id (61 Classic, 63 Mordor; any other
#      answer is a fatal error, the endpoint serves another network) and its head.
#   2. The checkpoint number is the LOWEST head, minus SAFETY_DISTANCE, rounded down to a multiple
#      of ROUND. When that is not higher than the number in the file, the checkpoint stays where
#      it is (a release never moves it down) and only its ladder is completed or refreshed.
#   3. The rungs are the checkpoint number minus k * LADDER_STEP for k = 1, 2, ... while the
#      number is above the highest pin of the chain spec (HIGHEST_PIN below), so every window of
#      LADDER_STEP blocks between that pin and the checkpoint ends in a required block.
#   4. Every endpoint is asked for the block at the checkpoint number and at each rung. For EACH
#      of these numbers at least MIN_ENDPOINTS must answer and ALL answers must carry the same
#      hash; any disagreement, or a number too few endpoints know, exits non-zero and changes
#      nothing. The hash written is one that all of them gave. When the checkpoint stays, the
#      agreed hash must also be the one the file has.
#   5. The file is written (atomically, all of it) only when its content changes.
#
# The endpoints are independent public JSON-RPC services run by different parties. They are a
# list below, overridable by the environment (space separated URLs):
#   RETC_CHECKPOINT_RPC_CLASSIC, RETC_CHECKPOINT_RPC_MORDOR
# RETC_CHECKPOINT_FILE overrides the file to edit (for tests). RETC_CHECKPOINT_LADDER_ONLY=1 keeps
# the checkpoint of the file where it is and only completes or refreshes its ladder (what to run
# when the ladder is added to a checkpoint that already exists).
#
# Requires bash, curl and jq. Nothing private is sent: only eth_chainId, eth_blockNumber and
# eth_getBlockByNumber with a block number (the blocks are asked for in batches of BATCH; an
# endpoint that does not take batches is asked one block at a time).

set -euo pipefail

# Distance behind the lowest head, in blocks (about a week at 13 s per block). ETC has seen
# reorganisations of several thousand blocks; a checkpoint must never sit on a block that can still
# be reorganised, so this is deliberately far more than any reorganisation seen so far. Raising it
# only makes a release protect a little less; lowering it risks a node refusing the honest chain.
SAFETY_DISTANCE=50000

# The number is rounded down to a multiple of this, so the value reads as a deliberate checkpoint.
ROUND=1000

# Distance between two rungs of the ladder, in blocks. A full backfill chunk is longer than this,
# so every chunk below the checkpoint holds a rung. The unit tests of crates/etc-chainspec read
# this value and check the embedded ladders against it.
LADDER_STEP=50000

# The highest block the chain spec pins (crates/etc-chainspec/src/classic.rs and mordor.rs): the
# ladder reaches down to it, not below. The unit tests of crates/etc-chainspec check these against
# the pins.
CLASSIC_HIGHEST_PIN=2500000
MORDOR_HIGHEST_PIN=840014

# Fewest endpoints that must answer, both for the head and for each block.
MIN_ENDPOINTS=2

# Blocks asked for in one batch request.
BATCH=50

# Public endpoints, run by different parties.
CLASSIC_ENDPOINTS="https://geth-at.etc-network.info https://etc.etcdesktop.com https://etc.drpc.org https://etc.blockscout.com/api/eth-rpc"
MORDOR_ENDPOINTS="https://geth-mordor.etc-network.info https://rpc.mordor.etccooperative.org https://etc-mordor.blockscout.com/api/eth-rpc"

die() {
  echo "ERROR: $*" >&2
  exit 1
}

NETWORK="${1:-}"
case "$NETWORK" in
  classic)
    CHAIN_ID=61
    HIGHEST_PIN=$CLASSIC_HIGHEST_PIN
    ENDPOINTS="${RETC_CHECKPOINT_RPC_CLASSIC:-$CLASSIC_ENDPOINTS}"
    ;;
  mordor)
    CHAIN_ID=63
    HIGHEST_PIN=$MORDOR_HIGHEST_PIN
    ENDPOINTS="${RETC_CHECKPOINT_RPC_MORDOR:-$MORDOR_ENDPOINTS}"
    ;;
  *) die "usage: $0 <classic|mordor>" ;;
esac

FILE="${RETC_CHECKPOINT_FILE:-$(cd "$(dirname "$0")/.." && pwd)/crates/etc-chainspec/res/checkpoint/$NETWORK.json}"
[ -f "$FILE" ] || die "$FILE does not exist"
command -v curl >/dev/null || die "curl is required"
command -v jq >/dev/null || die "jq is required"

WORK=$(mktemp -d)
tmp=""
trap 'rm -rf "$WORK"; [ -z "$tmp" ] || rm -f "$tmp"' EXIT

# rpc <url> <method> <params-json>: the `result` of the call, "null" included. Fails when the
# request fails or carries an error.
rpc() {
  local response
  response=$(curl -fsS -m 30 --retry 2 -X POST "$1" -H 'Content-Type: application/json' \
    -d "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"$2\",\"params\":$3}") || return 1
  jq -c 'if .error then error("rpc error") else .result end' <<<"$response"
}

# hex_to_dec <0x...>: the number, or fails when it is not a hex quantity.
hex_to_dec() {
  [[ "$1" =~ ^0x[0-9a-fA-F]{1,16}$ ]] || return 1
  echo $((16#${1#0x}))
}

# The responses of eth_getBlockByNumber calls whose id is the block number asked for (an array,
# from a batch or from one call): one line "<number> <hash>" for each block that came back, with
# the hash in lower case, and "BAD <id>" for a block whose number is not its id or whose hash is
# malformed. Calls that failed or found no block print nothing.
BLOCK_LINES='
  def hex: ltrimstr("0x") | explode
    | reduce .[] as $c (0; . * 16 + (if $c >= 97 then $c - 87 elif $c >= 65 then $c - 55 else $c - 48 end));
  if type == "array" then
    .[] | select(type == "object" and .error == null and (.result | type) == "object")
    | if (.id | type) == "number"
         and (.result.number | type) == "string"
         and (.result.number | test("^0x[0-9a-fA-F]{1,16}$"))
         and (.result.number | hex) == .id
         and (.result.hash | type) == "string"
         and (.result.hash | ascii_downcase | test("^0x[0-9a-f]{64}$"))
      then "\(.id) \(.result.hash | ascii_downcase)"
      else "BAD \(.id)"
      end
  else empty end'

# request_blocks <url> <numbers...>: the lines of BLOCK_LINES for these blocks, asked for in one
# batch request; fails when the request fails or the answer is not a batch.
request_blocks() {
  local url=$1 body="" sep="" number response
  shift
  for number in "$@"; do
    body+="$sep{\"jsonrpc\":\"2.0\",\"id\":$number,\"method\":\"eth_getBlockByNumber\",\"params\":[\"$(printf '0x%x' "$number")\",false]}"
    sep=","
  done
  response=$(curl -fsS -m 60 --retry 2 -X POST "$url" -H 'Content-Type: application/json' \
    -d "[$body]" 2>/dev/null) || return 1
  jq -e 'type == "array"' >/dev/null <<<"$response" || return 1
  jq -r "$BLOCK_LINES" <<<"$response"
}

# request_blocks_singly <url> <numbers...>: the same lines, one request for each block (what an
# endpoint that does not take batches is asked).
request_blocks_singly() {
  local url=$1 number response
  shift
  for number in "$@"; do
    response=$(curl -fsS -m 30 --retry 2 -X POST "$url" -H 'Content-Type: application/json' \
      -d "{\"jsonrpc\":\"2.0\",\"id\":$number,\"method\":\"eth_getBlockByNumber\",\"params\":[\"$(printf '0x%x' "$number")\",false]}" 2>/dev/null) || continue
    jq -r "[.] | ($BLOCK_LINES)" <<<"$response" 2>/dev/null || true
  done
}

# fetch_blocks <url> <out-file> <numbers...>: writes "<number> <hash>" for every block the
# endpoint answered. Exits non-zero (with a message) when it answered a block that is not the one
# asked for or has a malformed hash: the endpoint is faulty, not merely missing a block.
fetch_blocks() {
  local url=$1 out=$2 lines chunk
  shift 2
  : >"$out"
  while [ "$#" -gt 0 ]; do
    chunk=("${@:1:$BATCH}")
    shift "${#chunk[@]}"
    lines=$(request_blocks "$url" "${chunk[@]}") || lines=""
    [ -n "$lines" ] || lines=$(request_blocks_singly "$url" "${chunk[@]}")
    if grep -q '^BAD ' <<<"$lines"; then
      echo "ERROR: $url returned a block that is not the one asked for or has a malformed hash: $(grep -m1 '^BAD ' <<<"$lines")" >&2
      return 1
    fi
    [ -z "$lines" ] || echo "$lines" >>"$out"
  done
  sort -u -o "$out" "$out"
}

# 1. Chain id and head of every endpoint.
live=()
heads=()
for url in $ENDPOINTS; do
  if ! id_hex=$(rpc "$url" eth_chainId '[]' | jq -er .) || ! id=$(hex_to_dec "$id_hex"); then
    echo "warning: $url did not answer eth_chainId; skipped" >&2
    continue
  fi
  [ "$id" = "$CHAIN_ID" ] || die "$url serves chain id $id, not $CHAIN_ID ($NETWORK)"
  if ! head_hex=$(rpc "$url" eth_blockNumber '[]' | jq -er .) || ! head=$(hex_to_dec "$head_hex"); then
    echo "warning: $url did not answer eth_blockNumber; skipped" >&2
    continue
  fi
  echo "$NETWORK: $url head $head"
  live+=("$url")
  heads+=("$head")
done
[ "${#live[@]}" -ge "$MIN_ENDPOINTS" ] ||
  die "only ${#live[@]} endpoint(s) answered for $NETWORK, $MIN_ENDPOINTS are required"

# 2. The checkpoint number: the lowest head, a safety distance behind, rounded down; the number
# in the file when that is not higher (the file may be `null`: no checkpoint yet).
lowest=$(printf '%s\n' "${heads[@]}" | sort -n | head -n1)
[ "$lowest" -gt "$SAFETY_DISTANCE" ] || die "lowest head $lowest is not past the safety distance"
candidate=$(((lowest - SAFETY_DISTANCE) / ROUND * ROUND))
[ "$candidate" -gt 0 ] || die "computed checkpoint number is 0"
current=$(jq -er '(.number // 0)' "$FILE") || die "$FILE is not a checkpoint file"
current_hash=$(jq -er '(.hash // "")' "$FILE") || die "$FILE is not a checkpoint file"
if [ "${RETC_CHECKPOINT_LADDER_ONLY:-}" = 1 ] && [ "$current" -gt 0 ]; then
  number=$current
  expected_hash=$current_hash
  echo "$NETWORK: RETC_CHECKPOINT_LADDER_ONLY is set, checkpoint stays at $current"
elif [ "$candidate" -gt "$current" ]; then
  number=$candidate
  expected_hash=""
else
  number=$current
  expected_hash=$current_hash
  echo "$NETWORK: checkpoint stays at $current, $candidate is not higher"
fi

# 3. The rungs, ascending.
[ "$HIGHEST_PIN" -lt "$number" ] || die "the highest pin $HIGHEST_PIN is not below checkpoint $number"
rungs=()
for ((rung = number - LADDER_STEP; rung > HIGHEST_PIN; rung -= LADDER_STEP)); do
  rungs=("$rung" "${rungs[@]+"${rungs[@]}"}")
done
numbers=("${rungs[@]+"${rungs[@]}"}" "$number")
echo "$NETWORK: asking ${#live[@]} endpoints for checkpoint $number and ${#rungs[@]} rungs (every $LADDER_STEP blocks down to $HIGHEST_PIN)"

# 4. The blocks, from every endpoint at once; for each number all answers must agree.
pids=()
for i in "${!live[@]}"; do
  fetch_blocks "${live[$i]}" "$WORK/ep.$i" "${numbers[@]}" &
  pids+=($!)
done
failed=0
for pid in "${pids[@]}"; do
  wait "$pid" || failed=1
done
[ "$failed" = 0 ] || die "an endpoint answered wrongly; nothing changed"
for i in "${!live[@]}"; do
  answered=$(wc -l <"$WORK/ep.$i" | tr -d ' ')
  echo "$NETWORK: ${live[$i]} answered $answered of ${#numbers[@]} blocks"
done

# agree <number>: sets AGREED_HASH to the hash every endpoint that has the block gave and
# AGREED_COUNT to how many did; dies on a disagreement or when fewer than MIN_ENDPOINTS did.
agree() {
  local n=$1 hashes i
  hashes=$(awk -v n="$n" '$1 == n { print $2 }' "$WORK"/ep.* | sort | uniq -c)
  [ -n "$hashes" ] || die "no endpoint has block $n; nothing changed"
  if [ "$(wc -l <<<"$hashes" | tr -d ' ')" -gt 1 ]; then
    for i in "${!live[@]}"; do
      awk -v n="$n" -v url="${live[$i]}" '$1 == n { print "  " url " block " n " " $2 }' "$WORK/ep.$i" >&2
    done
    die "endpoints disagree on block $n; nothing changed"
  fi
  AGREED_COUNT=$(awk '{ print $1 }' <<<"$hashes")
  AGREED_HASH=$(awk '{ print $2 }' <<<"$hashes")
  [ "$AGREED_COUNT" -ge "$MIN_ENDPOINTS" ] ||
    die "only $AGREED_COUNT endpoint(s) returned block $n, $MIN_ENDPOINTS are required; nothing changed"
}

body=""
fewest=""
for n in "${numbers[@]}"; do
  agree "$n"
  if [ -z "$fewest" ] || [ "$AGREED_COUNT" -lt "$fewest" ]; then fewest=$AGREED_COUNT; fi
  if [ "$n" = "$number" ]; then
    hash=$AGREED_HASH
    echo "$NETWORK: block $n $hash ($AGREED_COUNT endpoints agree)"
  else
    body+="    { \"number\": $n, \"hash\": \"$AGREED_HASH\" },"$'\n'
  fi
done
if [ -n "$expected_hash" ] && [ "$hash" != "$expected_hash" ]; then
  die "the endpoints give $hash for checkpoint $number, the file has $expected_hash; nothing changed"
fi

# 5. Write the file when its content changes.
tmp=$(mktemp "$FILE.XXXXXX")
{
  printf '{\n  "number": %s,\n  "hash": "%s",\n  "ladder": [\n' "$number" "$hash"
  # No comma after the last rung.
  printf '%s' "$body" | sed '$ s/,$//'
  printf '  ]\n}\n'
} >"$tmp"
chmod 644 "$tmp"
jq -e . "$tmp" >/dev/null || die "the file this would write is not valid JSON"
if cmp -s "$tmp" "$FILE"; then
  echo "$NETWORK: nothing changes (checkpoint $number, ${#rungs[@]} rungs)"
  exit 0
fi
mv "$tmp" "$FILE"
tmp=""
echo "$NETWORK: checkpoint is $number $hash with ${#rungs[@]} rungs (at least $fewest endpoints agree on each block, checkpoint was $current)"
