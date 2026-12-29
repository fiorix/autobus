#!/bin/sh
# End-to-end check of one node with the real binary: init, run, publish and
# read, the page with its metrics, a graceful restart that loses nothing, an
# unclean restart that ends in an explicit loss gap, a cluster created and run
# in one step, and one whose first node has a single role.
#
# The data directory must be on a filesystem the store accepts, so it is
# created under target/ and not under /tmp.
set -eu

cd "$(dirname "$0")/.."
BIN=${AUTOBUS_BIN:-}
if [ -z "$BIN" ]; then
    cargo build --locked -p autobus
    BIN=$PWD/target/debug/autobus
fi
DIR=$(mktemp -d "$PWD/target/e2e.XXXXXX")
PORT=${AUTOBUS_E2E_PORT:-17431}
METRICS=127.0.0.1:$((PORT + 1))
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
    serving
}

# Waits until the node that was just started serves.
serving() {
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

# Runs a client command and prints its output only if it succeeded. Call it
# in an assignment of its own, never in a pipeline or inside another
# command's arguments: there its failure ends a subshell, and the script
# would go on with whatever the rest of the line makes of no output.
client() {
    "$BIN" "$@" 2> "$DIR/client.err" || fail "autobus $*: exit $?: $(cat "$DIR/client.err")"
}

# The lines of its argument on one line, each followed by a space.
joined() {
    printf '%s\n' "$1" | tr '\n' ' '
}

echo "== init"
"$BIN" init --data "$DIR/data" --advertise "ws://127.0.0.1:$PORT" \
    --admin-key-out "$DIR/admin.nk" --listen "127.0.0.1:$PORT" --metrics-listen "$METRICS" \
    --shards 4 --replication 1 2> "$DIR/init.log" || fail "init: $(cat "$DIR/init.log")"
expect "$(stat -c %a "$DIR/admin.nk")" 600 "admin key mode"
"$BIN" init --data "$DIR/data" --advertise "ws://127.0.0.1:$PORT" \
    --admin-key-out "$DIR/admin2.nk" 2> "$DIR/init.log" && fail "init accepted a used data directory"
grep -q "cannot provision over" "$DIR/init.log" \
    || fail "the second init was refused for another reason: $(cat "$DIR/init.log")"
[ ! -e "$DIR/admin2.nk" ] || fail "the refused init wrote an admin key"

export AUTOBUS_SERVER="ws://127.0.0.1:$PORT"
export AUTOBUS_KEY="$DIR/admin.nk"

echo "== publish and read"
start
OUT=$(client pub orders one)
OUT=$(client pub orders two)
OUT=$(client read orders)
expect "$(joined "$OUT")" "one two " "first read"
OUT=$(client read invoices)
expect "$OUT" "" "another queue"

echo "== metrics"
# The address is the one that init was given, and only that one shows them.
PAGE=$(curl -sf --max-time 5 "http://$METRICS/metrics") || fail "no metrics: $(cat "$DIR/run.log")"
for line in \
    'autobus_node_answers 1' \
    'autobus_node_ready 1' \
    'autobus_shard_publishes_total{result="stored"} 2' \
    'autobus_shard_commit_seconds_count 2'; do
    echo "$PAGE" | grep -qxF "$line" || fail "not on the page: $line
$PAGE"
done
for part in store registry edge; do
    echo "$PAGE" | grep -q "^autobus_${part}_" || fail "nothing of the $part on the page"
done
echo "$PAGE" | grep -q orders && fail "the name of a queue is on the page"
curl -sf --max-time 5 "http://127.0.0.1:$PORT/metrics" > /dev/null \
    && fail "the address for clients shows the metrics"
code=0
"$BIN" run --data "$DIR/data" --metrics-listen 0.0.0.0:9100 2> "$DIR/public.log" || code=$?
expect "$code" 2 "exit code of a run that shows its metrics to everybody"

echo "== graceful restart"
stop TERM 0
# The address is the one for clients, so it is taken.
code=0
"$BIN" run --data "$DIR/data" --metrics-listen "127.0.0.1:$PORT" 2> "$DIR/taken.log" || code=$?
expect "$code" 1 "exit code of a run whose address for metrics is taken"
grep -q "show the metrics on 127.0.0.1:$PORT: " "$DIR/taken.log" \
    || fail "not said which address is taken: $(cat "$DIR/taken.log")"
start
OUT=$(client read orders)
expect "$(joined "$OUT")" "one two " "read after a graceful restart"
OUT=$(client pub orders three)
OUT=$(client read orders --fail-on-gap)
expect "$(joined "$OUT")" "one two three " "read across epochs"

echo "== unclean restart"
OUT=$(client pub orders four)
stop KILL 137
start
# What survives a kill depends on what the store had flushed, so only
# what must hold is checked: the two records that went through a graceful
# stop are there, what is read is a prefix of what was acknowledged, and
# the loss is reported once, last. Until it is known what was lost, a read
# says that there can be more, and one that does not has all of it.
for _ in $(seq 1 100); do
    code=0
    OUT=$("$BIN" read orders --format jsonl 2> "$DIR/client.err") || code=$?
    [ "$code" = 3 ] || break
    sleep 0.1
done
expect "$code" 0 "exit code of a read after an unclean restart ($(cat "$DIR/client.err"))"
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
OUT=$(client pub orders five)
OUT=$(client read orders)
expect "$(joined "$OUT")" "${RECORDS}five " "read past the gap"

echo "== stop"
stop TERM 0

echo "== a cluster created and run in one step"
# For a container or a first try: the same as init followed by run. What
# init was told is what the cluster then says of itself.
export AUTOBUS_KEY="$DIR/one.nk"
"$BIN" init --data "$DIR/one" --advertise "ws://127.0.0.1:$PORT" \
    --admin-key-out "$DIR/one.nk" --listen "127.0.0.1:$PORT" --shards 2 --replication 1 \
    --roles storage,sequencer --max-dedup-window 10m --run > "$DIR/run.log" 2>&1 &
NODE=$!
serving
OUT=$(client info)
echo "$OUT" | grep -qx "max_dedup_window_ms: 600000" || fail "the largest window: $OUT"
OUT=$(client pub orders once)
OUT=$(client read orders)
expect "$(joined "$OUT")" "once " "read from the node that init ran"
stop TERM 0

echo "== a node with one role"
# The roles a cluster is created with are the first node's, not the
# default: one that only stores is listed so, and still answers.
export AUTOBUS_KEY="$DIR/two.nk"
"$BIN" init --data "$DIR/two" --advertise "ws://127.0.0.1:$PORT" \
    --admin-key-out "$DIR/two.nk" --listen "127.0.0.1:$PORT" --shards 2 --replication 1 \
    --roles storage --run > "$DIR/run.log" 2>&1 &
NODE=$!
ROLES=""
for _ in $(seq 1 100); do
    ROLES=$("$BIN" node list 2> /dev/null | awk -F '\t' 'NR > 1 && $1 == 1 { print $6 }')
    [ -n "$ROLES" ] && break
    kill -0 "$NODE" 2>/dev/null || fail "the node exited: $(cat "$DIR/run.log")"
    sleep 0.1
done
expect "$ROLES" storage "the roles of a node created with one"
stop TERM 0
echo "e2e: ok"
