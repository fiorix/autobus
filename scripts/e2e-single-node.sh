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
        kill -KILL "$NODE" 2>/dev/null || true
    fi
    rm -rf "$DIR"
}
trap cleanup EXIT

fail() {
    echo "e2e: FAILED: $1" >&2
    exit 1
}

# Starts the node and waits until it serves: the listening notice only
# says the port is bound, so a read is tried until one is answered.
start() {
    "$BIN" run --data "$DIR/data" > "$DIR/run.log" 2>&1 &
    NODE=$!
    for _ in $(seq 1 100); do
        if grep -q "listening on" "$DIR/run.log" \
            && "$BIN" read e2e-probe > /dev/null 2>&1; then
            return 0
        fi
        kill -0 "$NODE" 2>/dev/null || fail "the node exited: $(cat "$DIR/run.log")"
        sleep 0.1
    done
    fail "the node did not start serving: $(cat "$DIR/run.log")"
}

# Sends the node a signal, waits for it and checks how it ended.
stop() {
    kill "-$1" "$NODE"
    code=0
    # The shell reports a killed child on its own; that is expected here.
    { wait "$NODE" || code=$?; } 2> /dev/null
    NODE=""
    [ "$code" = "$2" ] || fail "the node ended with $code after SIG$1, expected $2: $(cat "$DIR/run.log")"
}

expect() {
    [ "$1" = "$2" ] || fail "$3: expected '$2', got '$1'"
}

# Runs a client command and returns its output only if it succeeded: a
# pipeline would hide its exit status behind the last command's.
client() {
    "$BIN" "$@" 2> "$DIR/client.err" || fail "autobus $*: exit $?: $(cat "$DIR/client.err")"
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
client pub orders one > /dev/null
client pub orders two > /dev/null
expect "$(client read orders | tr '\n' ' ')" "one two " "first read"
expect "$(client read invoices | wc -l)" 0 "another queue"

echo "== graceful restart"
stop TERM 0
start
expect "$(client read orders | tr '\n' ' ')" "one two " "read after a graceful restart"
client pub orders three > /dev/null
expect "$(client read orders --fail-on-gap | tr '\n' ' ')" "one two three " "read across epochs"

echo "== unclean restart"
client pub orders four > /dev/null
stop KILL 137
start
# What survives a kill depends on what the store had flushed, so only
# what must hold is checked: the two records that went through a graceful
# stop are there, what is read is a prefix of what was acknowledged, and
# the loss is reported once, last.
OUT=$(client read orders --format jsonl)
RECORDS=$(echo "$OUT" | grep '"type":"record"' | sed 's/.*"data":"\([^"]*\)".*/\1/' | tr '\n' ' ')
case "$RECORDS" in
    "one two " | "one two three " | "one two three four ") ;;
    *) fail "records after an unclean restart: '$RECORDS'" ;;
esac
expect "$(echo "$OUT" | grep -c '"gap":"loss"')" 1 "loss gaps after an unclean restart"
echo "$OUT" | tail -1 | grep -q '"gap":"loss"' || fail "the gap is not last: $OUT"
code=0
"$BIN" read orders --fail-on-gap > /dev/null 2>&1 || code=$?
expect "$code" 6 "exit code of read --fail-on-gap"
client pub orders five > /dev/null
expect "$(client read orders | tr '\n' ' ')" "${RECORDS}five " "read past the gap"

echo "== stop"
stop TERM 0
echo "e2e: ok"
