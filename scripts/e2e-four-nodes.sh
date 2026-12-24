#!/bin/sh
# End-to-end check of four real nodes at three replicas per epoch: nodes 1
# to 3 create the cluster, become voters, and open all four shards before
# node 4 joins with storage and sequencer roles, so node 4 starts with no
# copy of any shard. Then:
#   1. Records published through all four nodes are read through node 4,
#      proving node 4 itself answered for a shard it holds no copy of.
#   2. The sequencer of that shard is killed with SIGKILL and left down;
#      within the node timeout and a little more, a new epoch opens,
#      publishes through every remaining node are acknowledged, the old
#      epoch becomes recovered with node 4 among its holders in shard
#      info, and every remaining node serves all acknowledged records.
#   3. The killed node comes back at the end and serves the same records.
#
# The data directories must be on a filesystem the store accepts, so they
# are created under target/ and not under /tmp.
set -eu

cd "$(dirname "$0")/.."
cargo build --locked -p autobus
BIN=$PWD/target/debug/autobus
DIR=$(mktemp -d "$PWD/target/e2e4.XXXXXX")
BASE=${AUTOBUS_E2E_PORT:-17490}
PIDS=""
SHARD=""
LIVE=1

cleanup() {
    for pid in $PIDS; do
        kill -KILL "$pid" 2>/dev/null || true
    done
    for n in 1 2 3 4; do
        if [ -f "$DIR/pid$n" ]; then
            pid=$(cat "$DIR/pid$n" 2>/dev/null || true)
            [ -n "$pid" ] && kill -KILL "$pid" 2>/dev/null || true
        fi
    done
    wait 2>/dev/null || true
    rm -rf "$DIR"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

shard_dump() {
    if [ -n "$SHARD" ]; then
        echo "--- shard $SHARD info from node $1 ---" >&2
        "$BIN" --server "$(url "$1")" shard info "$SHARD" >&2 || true
        echo "--- shard $SHARD json from node $1 ---" >&2
        "$BIN" --server "$(url "$1")" --json shard info "$SHARD" >&2 || true
    fi
}

fail() {
    echo "e2e: FAILED: $1" >&2
    shard_dump "$LIVE"
    for n in 1 2 3 4; do
        [ -f "$DIR/run$n.old" ] && sed "s/^/node $n (old): /" "$DIR/run$n.old" >&2
        [ -f "$DIR/run$n.log" ] && sed "s/^/node $n: /" "$DIR/run$n.log" >&2
    done
    exit 1
}

url() {
    echo "ws://127.0.0.1:$((BASE + $1))"
}

expect() {
    [ "$1" = "$2" ] || fail "$3: expected '$2', got '$1'"
}

# Runs a client command against node $1 and prints its output only if it
# succeeded. Call it in an assignment of its own, never in a pipeline or
# inside another command's arguments.
client() {
    node=$1
    shift
    "$BIN" --server "$(url "$node")" "$@" 2> "$DIR/client.err" \
        || fail "autobus $* at node $node: exit $?: $(cat "$DIR/client.err")"
}

# The lines of its argument on one line, each followed by a space.
joined() {
    printf '%s\n' "$1" | tr '\n' ' '
}

# Starts node $1 and waits until it admits clients.
start() {
    "$BIN" run --data "$DIR/n$1" >> "$DIR/run$1.log" 2>&1 &
    pid=$!
    PIDS="$PIDS $pid"
    echo "$pid" > "$DIR/pid$1"
    for _ in $(seq 1 300); do
        if grep -q "listening on" "$DIR/run$1.log" \
            && "$BIN" --server "$(url "$1")" info > /dev/null 2>&1; then
            return 0
        fi
        kill -0 "$pid" 2>/dev/null || fail "node $1 exited"
        sleep 0.1
    done
    fail "node $1 did not start serving"
}

# Sends node $1 the signal $2, waits for it, and checks that it ended with $3.
stop() {
    pid=$(cat "$DIR/pid$1")
    kill "-$2" "$pid"
    code=0
    { wait "$pid" || code=$?; } 2> /dev/null
    rm -f "$DIR/pid$1"
    : > "$DIR/run$1.log.new"
    cat "$DIR/run$1.log" >> "$DIR/run$1.old"
    mv "$DIR/run$1.log.new" "$DIR/run$1.log"
    [ "$code" = "$3" ] || fail "node $1 ended with $code after SIG$2, expected $3"
}

join() {
    node=$1
    seed=$2
    shift 2
    "$BIN" join --data "$DIR/n$node" --seed "$(url "$seed")" --advertise "$(url "$node")" \
        --listen "127.0.0.1:$((BASE + node))" --token-file "$DIR/token" "$@" \
        2> "$DIR/join$node.log"
}

# Waits until the registry, as node $1 shows it, lists $2 nodes up.
nodes_up() {
    for _ in $(seq 1 300); do
        up=$("$BIN" --server "$(url "$1")" node list 2> /dev/null \
            | awk 'NR > 1 && $4 == "yes"' | wc -l)
        [ "$up" = "$2" ] && return 0
        sleep 0.1
    done
    fail "node $1 does not see $2 nodes up: $("$BIN" --server "$(url "$1")" node list 2>&1)"
}

# Waits until all 4 shards are open with nothing left to recover.
shards_open() {
    for _ in $(seq 1 600); do
        open=$("$BIN" --server "$(url "$1")" shard list 2> /dev/null \
            | awk 'NR > 1 && $3 == "open" && $4 == "0"' | wc -l)
        [ "$open" = 4 ] && return 0
        sleep 0.1
    done
    fail "the shards did not open: $("$BIN" --server "$(url "$1")" shard list 2>&1)"
}

# Extracts the single JSON object for epoch $2 from a shard info JSON line $1.
extract_epoch() {
    printf '%s\n' "$1" \
        | awk '{ gsub(/\{"generation":"/, "\n{\"generation\":\""); print }' \
        | grep "\"epoch\":$2," || true
}

# Fetches shard $2 JSON from node $1 and extracts epoch $3.
epoch_json() {
    raw=$("$BIN" --server "$(url "$1")" --json shard info "$2" 2> /dev/null || true)
    extract_epoch "$raw" "$3"
}

# Reads queue $2 from node $1 with --fail-on-gap and proves node $1 itself
# answered without failing over via INFO.connect_urls to another node.
read_direct() {
    node=$1
    queue=$2
    want=$3
    label=$4
    OUT=$("$BIN" -v --server "$(url "$node")" read "$queue" --fail-on-gap 2> "$DIR/read.err") \
        || fail "read $queue at node $node: exit $?: $(cat "$DIR/read.err")"
    expect "$(joined "$OUT")" "$want" "$label"
    CONNECTS=$(grep -c '^autobus: connecting to ' "$DIR/read.err" || true)
    expect "$CONNECTS" 1 "connection count for $label (stderr: $(cat "$DIR/read.err"))"
    grep -qx "autobus: connecting to $(url "$node")" "$DIR/read.err" \
        || fail "$label did not connect to node $node: $(cat "$DIR/read.err")"
    if grep -q 'reconnect=true' "$DIR/read.err"; then
        fail "$label reconnected to another node: $(cat "$DIR/read.err")"
    fi
}

echo "== three voters open all shards at replication 3"
"$BIN" init --data "$DIR/n1" --advertise "$(url 1)" --admin-key-out "$DIR/admin.nk" \
    --listen "127.0.0.1:$((BASE + 1))" --shards 4 --replication 3 2> "$DIR/init.log" \
    || fail "init: $(cat "$DIR/init.log")"
export AUTOBUS_KEY="$DIR/admin.nk"
start 1
nodes_up 1 1

(umask 077 && : > "$DIR/token")
"$BIN" --server "$(url 1)" token create --ttl 10m --uses 3 > "$DIR/token" 2> "$DIR/token.err" \
    || fail "token create: $(cat "$DIR/token.err")"
join 2 1 || fail "join of node 2: $(cat "$DIR/join2.log")"
start 2
join 3 1 || fail "join of node 3: $(cat "$DIR/join3.log")"
start 3
nodes_up 1 3

OUT=$(client 1 node promote 2 3)
VOTERS=""
for _ in $(seq 1 300); do
    VOTERS=$("$BIN" --server "$(url 3)" info 2> /dev/null | awk '$1 == "voters:" { print $2 }')
    [ "$VOTERS" = "1,2,3" ] && break
    sleep 0.1
done
expect "$VOTERS" "1,2,3" "voters before node 4 joins"
shards_open 1

echo "== node 4 joins with storage,sequencer after shards open"
join 4 1 --roles storage,sequencer || fail "join of node 4: $(cat "$DIR/join4.log")"
start 4
nodes_up 1 4
nodes_up 4 4

# Voters stay 1,2,3.
VOTERS=$("$BIN" --server "$(url 4)" info 2> /dev/null | awk '$1 == "voters:" { print $2 }')
expect "$VOTERS" "1,2,3" "voters after node 4 joins"

echo "== 1. publish through every node, read through node 4 with no local copy"
PUB1=$(client 1 --json pub orders "one-1")
SHARD=$(printf '%s\n' "$PUB1" | sed -n 's/.*"stream":"shard-\([0-9][0-9]*\)-[^"]*".*/\1/p')
case "$SHARD" in
    '' | *[!0-9]*) fail "could not determine shard from publish reply: $PUB1" ;;
esac
for n in 2 3 4; do
    OUT=$(client "$n" pub orders "one-$n")
done

EP1=$(epoch_json 1 "$SHARD" 1)
[ -n "$EP1" ] || fail "shard $SHARD has no epoch 1"
printf '%s\n' "$EP1" | grep -q '"phase":"open"' || fail "shard $SHARD epoch 1 is not open: $EP1"
REPLICAS1=$(printf '%s\n' "$EP1" | sed -n 's/.*"replicas":\[\([^]]*\)\].*/\1/p')
LOCS1=$(printf '%s\n' "$EP1" | sed -n 's/.*"locations":\[\([^]]*\)\].*/\1/p')
SEQ_INC=$(printf '%s\n' "$EP1" | sed -n 's/.*"sequencer":"\([^"]*\)".*/\1/p')
SEQ=$(printf '%s\n' "$SEQ_INC" | cut -d: -f2)
case "$SEQ" in
    1 | 2 | 3) ;;
    *) fail "unexpected sequencer '$SEQ' (from '$SEQ_INC') for shard $SHARD epoch 1" ;;
esac
if printf '%s\n' "$REPLICAS1" | grep -q ':4:'; then
    fail "node 4 is already a replica of shard $SHARD epoch 1: $REPLICAS1"
fi
if printf '%s\n' "$LOCS1" | grep -q '"node_id":4'; then
    fail "node 4 already holds a location for shard $SHARD epoch 1: $LOCS1"
fi

read_direct 4 orders "one-1 one-2 one-3 one-4 " "step 1 read through node 4"

echo "== 2. kill sequencer (node $SEQ) for good and verify replacement by node 4"
if [ "$SEQ" = 1 ]; then
    LIVE=2
else
    LIVE=1
fi
ALIVE=""
for n in 1 2 3 4; do
    [ "$n" = "$SEQ" ] || ALIVE="$ALIVE $n"
done

since=$(date +%s%N)
stop "$SEQ" KILL 137

# Wait within the node timeout (5s) and a little more (bounded at 150 polls)
# for epoch 2 to open and epoch 1 to recover with node 4 holding a copy.
recovered=""
for _ in $(seq 1 150); do
    RAW=$("$BIN" --server "$(url "$LIVE")" --json shard info "$SHARD" 2> /dev/null || true)
    EP1=$(extract_epoch "$RAW" 1)
    EP2=$(extract_epoch "$RAW" 2)
    if printf '%s\n' "$EP1" | grep -q '"phase":"recovered"' \
        && printf '%s\n' "$EP2" | grep -q '"phase":"open"'; then
        recovered=yes
        break
    fi
    sleep 0.1
done
took=$((($(date +%s%N) - since) / 1000000))
[ -n "$recovered" ] || fail "shard $SHARD did not open epoch 2 and recover epoch 1 within ${took}ms after killing node $SEQ"
echo "   shard $SHARD replaced node $SEQ and recovered epoch 1 in ${took}ms"

printf '%s\n' "$EP1" | grep -q '"end":4,' \
    || fail "epoch 1 recovered end is not 4: $EP1"
printf '%s\n' "$EP1" | grep -q '"losses":\[\]' \
    || fail "epoch 1 reported unexpected losses: $EP1"

LOCS1=$(printf '%s\n' "$EP1" | sed -n 's/.*"locations":\[\([^]]*\)\].*/\1/p')
printf '%s\n' "$LOCS1" | grep -q '"node_id":4,' \
    || fail "node 4 is not among epoch 1 holders in shard info: $LOCS1"
for n in $ALIVE; do
    printf '%s\n' "$LOCS1" | grep -q "\"node_id\":$n," \
        || fail "surviving node $n is missing from epoch 1 holders: $LOCS1"
done
INFO_TEXT=$(client "$LIVE" shard info "$SHARD")
printf '%s\n' "$INFO_TEXT" | grep -q 'receipt: holder=[0-9a-f]*:4:' \
    || fail "shard info text does not show node 4 repair receipt: $INFO_TEXT"

REPLICAS2=$(printf '%s\n' "$EP2" | sed -n 's/.*"replicas":\[\([^]]*\)\].*/\1/p')
printf '%s\n' "$REPLICAS2" | grep -q ':4:' \
    || fail "node 4 is not a replica of shard $SHARD epoch 2: $REPLICAS2"
if printf '%s\n' "$REPLICAS2" | grep -q ":$SEQ:"; then
    fail "dead node $SEQ is still a replica of shard $SHARD epoch 2: $REPLICAS2"
fi

# Publish through every surviving node and verify every surviving node serves
# every acknowledged record in order without gaps.
EXPECTED="one-1 one-2 one-3 one-4 "
for n in $ALIVE; do
    OUT=$(client "$n" pub orders "two-$n")
    EXPECTED="${EXPECTED}two-$n "
done
for n in $ALIVE; do
    read_direct "$n" orders "$EXPECTED" "step 2 read at surviving node $n"
done

echo "== 3. killed node ($SEQ) returns and serves the same"
start "$SEQ"
nodes_up "$LIVE" 4
nodes_up "$SEQ" 4
read_direct "$SEQ" orders "$EXPECTED" "step 3 read at returned node $SEQ"
for n in $ALIVE; do
    read_direct "$n" orders "$EXPECTED" "step 3 read at node $n"
done

echo "== stop"
stop 4 TERM 0
stop 3 TERM 0
stop 2 TERM 0
stop 1 TERM 0
echo "e2e: ok"
