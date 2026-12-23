#!/bin/sh
# End-to-end check of one node with the real binary: init, run, publish and
# read, a graceful restart that loses nothing, and an unclean restart that
# ends in an explicit loss gap.
#
# The data directory must be on a filesystem the store accepts, so it is
# created under target/ and not under /tmp.
set -eu

cd "$(dirname "$0")/.."
cargo build --locked -p autobus
BIN=$PWD/target/debug/autobus
DIR=$(mktemp -d "$PWD/target/e2e.XXXXXX")
PORT=${AUTOBUS_E2E_PORT:-17431}
NODE=""

cleanup() {
    if [ -n "$NODE" ]; then
        kill -TERM "$NODE" 2>/dev/null || true
    fi
    rm -rf "$DIR"
}
trap cleanup EXIT

fail() {
    echo "e2e: FAILED: $1" >&2
    exit 1
}

start() {
    "$BIN" run --data "$DIR/data" > "$DIR/run.log" 2>&1 &
    NODE=$!
    for _ in $(seq 1 100); do
        grep -q "listening on" "$DIR/run.log" && return 0
        kill -0 "$NODE" 2>/dev/null || fail "the node exited: $(cat "$DIR/run.log")"
        sleep 0.1
    done
    fail "the node did not start listening"
}

# Waits for the node to exit after a signal.
gone() {
    for _ in $(seq 1 100); do
        kill -0 "$NODE" 2>/dev/null || { NODE=""; return 0; }
        sleep 0.1
    done
    fail "the node did not exit"
}

expect() {
    [ "$1" = "$2" ] || fail "$3: expected '$2', got '$1'"
}

echo "== init"
"$BIN" init --data "$DIR/data" --advertise "ws://127.0.0.1:$PORT" \
    --admin-key-out "$DIR/admin.nk" --listen "127.0.0.1:$PORT" \
    --shards 4 --replication 1 2> "$DIR/init.log" || fail "init: $(cat "$DIR/init.log")"
expect "$(stat -c %a "$DIR/admin.nk")" 600 "admin key mode"
"$BIN" init --data "$DIR/data" --advertise "ws://127.0.0.1:$PORT" \
    --admin-key-out "$DIR/admin2.nk" 2> /dev/null && fail "init accepted a used data directory"

export AUTOBUS_SERVER="ws://127.0.0.1:$PORT"
export AUTOBUS_KEY="$DIR/admin.nk"

echo "== publish and read"
start
"$BIN" pub orders one > /dev/null
"$BIN" pub orders two > /dev/null
expect "$("$BIN" read orders | tr '\n' ' ')" "one two " "first read"
expect "$("$BIN" read invoices | wc -l)" 0 "another queue"

echo "== graceful restart"
kill -TERM "$NODE"
gone
start
expect "$("$BIN" read orders | tr '\n' ' ')" "one two " "read after a graceful restart"
"$BIN" pub orders three > /dev/null
expect "$("$BIN" read orders --fail-on-gap | tr '\n' ' ')" "one two three " "read across epochs"

echo "== unclean restart"
# Let the first three reach the disk, then lose one acknowledged from
# memory.
sleep 2
"$BIN" pub orders four > /dev/null
kill -KILL "$NODE"
gone
start
OUT=$("$BIN" read orders --format jsonl)
expect "$(echo "$OUT" | grep -c '"type":"record"')" 3 "records after an unclean restart"
expect "$(echo "$OUT" | grep -c '"gap":"loss"')" 1 "loss gaps after an unclean restart"
echo "$OUT" | tail -1 | grep -q '"gap":"loss"' || fail "the gap is not last: $OUT"
set +e
"$BIN" read orders --fail-on-gap > /dev/null 2>&1
CODE=$?
set -e
expect "$CODE" 6 "exit code of read --fail-on-gap"
"$BIN" pub orders five > /dev/null
expect "$("$BIN" read orders 2> /dev/null | tr '\n' ' ')" "one two three five " "read past the gap"

echo "== stop"
kill -TERM "$NODE"
gone
echo "e2e: ok"
