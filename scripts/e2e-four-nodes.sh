#!/bin/sh
# End-to-end check of four real nodes at three replicas per epoch: nodes 1
# to 3 create the cluster, become voters, and open all four shards before
# node 4 joins with storage and sequencer roles, so node 4 starts with no
# copy of any shard. Then:
#   1. Records published through all four nodes are read through node 4,
#      proving node 4 itself answered for a shard it holds no copy of.
#   2. A live node is refused as --destroyed-node for force-end plan
#      generation.
#   3. The sequencer of that shard is killed with SIGKILL and left down;
#      once it counts as down, a destroyed-node force-end plan lists zero
#      entries (explaining any epoch still unresolved), all shards recover
#      epoch 1 without any forced end (with node 4 holding a copy), and
#      every remaining node serves all acknowledged records.
#   4. The killed node returns and serves the same records.
#   5. All three replicas of epoch 2 are killed with SIGKILL and one voter
#      restarts first (dirty), so a plan naming node 4 excludes epoch 2
#      with needs_other_members. The second voter restarts (also dirty)
#      while node 4 stays down, so epoch 2 stays stuck in fenced; a plan
#      naming node 4 produces real entries and applies against the real
#      registry. Reapplying the same plan file replays idempotently
#      without applying twice; restarting node 4 causes applying the same
#      plan file to be refused with nothing proposed.
#
# The data directories must be on a filesystem the store accepts, so they
# are created under target/ and not under /tmp. Needs curl, for the numbers of
# the nodes.
set -eu

cd "$(dirname "$0")/.."
command -v curl > /dev/null 2>&1 || {
    echo "e2e: skipped, nothing was checked: curl is not installed"
    exit 0
}
BIN=${AUTOBUS_BIN:-}
if [ -z "$BIN" ]; then
    cargo build --locked -p autobus
    BIN=$PWD/target/debug/autobus
fi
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
        --listen "127.0.0.1:$((BASE + node))" --metrics-listen "127.0.0.1:$((BASE + 10 + node))" \
        --token-file "$DIR/token" "$@" \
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

# Waits until node $1 sees node $2 as down (up == no).
node_down() {
    for _ in $(seq 1 300); do
        up=$("$BIN" --server "$(url "$1")" node list 2> /dev/null \
            | awk -v n="$2" 'NR > 1 && $1 == n { print $4 }')
        [ "$up" = "no" ] && return 0
        sleep 0.05
    done
    fail "node $1 still sees node $2 as up: $("$BIN" --server "$(url "$1")" node list 2>&1)"
}

# Counts occurrences of fixed substring $2 in string $1.
count_substr() {
    printf '%s\n' "$1" | awk -v pat="$2" '{
        c = 0; s = $0;
        while ((i = index(s, pat)) > 0) {
            c++;
            s = substr(s, i + length(pat));
        }
        total += c;
    } END { print total + 0 }'
}

# Waits until shard $2 epoch $3 is in phase "fenced" with at least $4 dirty
# tail reports ("clean":false) recorded.
wait_shard_epoch_fenced_dirty() {
    node=$1
    shard=$2
    ep=$3
    want_dirty=$4
    for _ in $(seq 1 300); do
        ejson=$(epoch_json "$node" "$shard" "$ep")
        if printf '%s\n' "$ejson" | grep -q '"phase":"fenced"'; then
            dirty=$(count_substr "$ejson" '"clean":false')
            [ "$dirty" -ge "$want_dirty" ] && return 0
        fi
        sleep 0.1
    done
    fail "shard $shard epoch $ep did not reach fenced with $want_dirty dirty tail(s): $(epoch_json "$node" "$shard" "$ep")"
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

# Waits until the nodes $1 have all that they confirmed on the disk. A publish
# is confirmed once every copy is in memory, so what is younger than a flush can
# be lost if all of them are killed.
on_disk() {
    for n in $1; do
        age=""
        for _ in $(seq 1 100); do
            age=$(curl -sf --max-time 5 "http://127.0.0.1:$((BASE + 10 + n))/metrics" \
                | awk '$1 == "autobus_store_unsynced_seconds" { print $2 }')
            [ "$age" = 0.000000 ] && continue 2
            sleep 0.1
        done
        fail "node $n has records that are not on the disk: the oldest is $age s old"
    done
}

# Reads queue $2 from node $1 with --fail-on-gap and proves node $1 itself
# answered without failing over via INFO.connect_urls to another node. A node
# that has not heard yet of the last publishes gives the records before them, so
# this waits for the rest, and never accepts anything else.
read_direct() {
    node=$1
    queue=$2
    want=$3
    label=$4
    for _ in $(seq 1 100); do
        OUT=$("$BIN" -v --server "$(url "$node")" read "$queue" --fail-on-gap 2> "$DIR/read.err") \
            || fail "read $queue at node $node: exit $?: $(cat "$DIR/read.err")"
        got=""
        [ -z "$OUT" ] || got=$(joined "$OUT")
        [ "$got" != "$want" ] || break
        case "$want" in
            "$got"*) sleep 0.1 ;;
            *) break ;;
        esac
    done
    expect "$got" "$want" "$label"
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
    --listen "127.0.0.1:$((BASE + 1))" --metrics-listen "127.0.0.1:$((BASE + 11))" \
    --shards 4 --replication 3 2> "$DIR/init.log" \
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
    VOTERS=$("$BIN" --server "$(url 3)" info 2> /dev/null | awk '$1 == "voter_replicas:" { print $2 }')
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
VOTERS=$("$BIN" --server "$(url 4)" info 2> /dev/null | awk '$1 == "voter_replicas:" { print $2 }')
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

echo "== 2. live node is refused as --destroyed-node"
if [ "$SEQ" = 1 ]; then
    LIVE=2
else
    LIVE=1
fi
ALIVE=""
for n in 1 2 3 4; do
    [ "$n" = "$SEQ" ] || ALIVE="$ALIVE $n"
done

code=0
"$BIN" --server "$(url "$LIVE")" shard force-end \
    --destroyed-node "$SEQ_INC" --dry-run --plan-out "$DIR/live-plan.json" \
    > "$DIR/live-plan.out" 2> "$DIR/live-plan.err" || code=$?
expect "$code" 1 "live --destroyed-node exit code (stderr: $(cat "$DIR/live-plan.err"))"
grep -q "currently up" "$DIR/live-plan.err" \
    || fail "live --destroyed-node refusal missing reason: $(cat "$DIR/live-plan.err")"
[ ! -e "$DIR/live-plan.json" ] \
    || fail "live --destroyed-node unexpectedly wrote a plan file"
echo "   refused live node $SEQ ($SEQ_INC): exit $code ($(cat "$DIR/live-plan.err"))"

echo "== 3. kill sequencer (node $SEQ) for good; plan has no entry, ordinary recovery finishes"
since=$(date +%s%N)
stop "$SEQ" KILL 137

# Wait until node $SEQ counts as down, then immediately build the destroyed-node
# plan. With three surviving nodes holding every record, it must list zero
# entries and explain every epoch it left out.
node_down "$LIVE" "$SEQ"
PLAN_EMPTY=$(client "$LIVE" shard force-end \
    --destroyed-node "$SEQ_INC" --dry-run --plan-out "$DIR/plan-nothing-lost.json")
printf '%s\n' "$PLAN_EMPTY" | grep -q 'entries: 0 (' \
    || fail "plan after killing node $SEQ unexpectedly listed entries: $PLAN_EMPTY"
printf '%s\n' "$PLAN_EMPTY" | sed 's/^/   /'
EXCL_LINES=$(printf '%s\n' "$PLAN_EMPTY" | grep '^  excluded shard ' || true)
if [ -n "$EXCL_LINES" ]; then
    printf '%s\n' "$EXCL_LINES" | while IFS= read -r line; do
        printf '%s\n' "$line" | grep -q 'reason=' \
            || fail "excluded line missing reason: $line"
    done
fi

# Wait within the node timeout (5s) and a little more (bounded at 150 polls)
# for all 4 shards to open epoch 2 and recover epoch 1 without any forced end.
recovered=""
for _ in $(seq 1 150); do
    done_shards=0
    for s in 0 1 2 3; do
        RAW=$("$BIN" --server "$(url "$LIVE")" --json shard info "$s" 2> /dev/null || true)
        E1=$(extract_epoch "$RAW" 1)
        E2=$(extract_epoch "$RAW" 2)
        if printf '%s\n' "$E1" | grep -q '"phase":"recovered"' \
            && printf '%s\n' "$E2" | grep -q '"phase":"open"'; then
            done_shards=$((done_shards + 1))
        fi
    done
    if [ "$done_shards" = 4 ]; then
        recovered=yes
        break
    fi
    sleep 0.1
done
took=$((($(date +%s%N) - since) / 1000000))
[ -n "$recovered" ] || fail "shards did not open epoch 2 and recover epoch 1 within ${took}ms after killing node $SEQ"
echo "   all 4 shards replaced node $SEQ and recovered epoch 1 without forced end in ${took}ms"

for s in 0 1 2 3; do
    E1=$(epoch_json "$LIVE" "$s" 1)
    printf '%s\n' "$E1" | grep -q '"losses":\[\]' \
        || fail "shard $s epoch 1 reported unexpected losses: $E1"
    if printf '%s\n' "$E1" | grep -q '"forced_losses":\['; then
        fail "shard $s epoch 1 unexpectedly recorded forced_losses: $E1"
    fi
done

RAW=$("$BIN" --server "$(url "$LIVE")" --json shard info "$SHARD" 2> /dev/null || true)
EP1=$(extract_epoch "$RAW" 1)
EP2=$(extract_epoch "$RAW" 2)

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
    read_direct "$n" orders "$EXPECTED" "step 3 read at surviving node $n"
done

echo "== 4. killed node ($SEQ) returns and serves the same"
start "$SEQ"
nodes_up "$LIVE" 4
nodes_up "$SEQ" 4
read_direct "$SEQ" orders "$EXPECTED" "step 4 read at returned node $SEQ"
for n in $ALIVE; do
    read_direct "$n" orders "$EXPECTED" "step 4 read at node $n"
done

echo "== 5. kill all three epoch-2 replicas; needs_other_members, real plan apply, replay, live refusal"
NODE4_BOOT=$(printf '%s\n' "$REPLICAS2" | tr ',' '\n' | tr -d '"' | grep ':4:' | head -n 1)
[ -n "$NODE4_BOOT" ] || fail "could not determine node 4 boot from epoch 2 replicas: $REPLICAS2"

V1=""
V2=""
for n in $ALIVE; do
    [ "$n" = 4 ] && continue
    if [ -z "$V1" ]; then
        V1=$n
    else
        V2=$n
    fi
done
[ -n "$V1" ] && [ -n "$V2" ] || fail "could not find two epoch-2 voter replicas in '$ALIVE'"

# Switch failure diagnostics to node $SEQ, which stays up throughout step 5.
LIVE=$SEQ

# Kill all three open epoch-2 replicas (node 4, $V2, $V1) with SIGKILL so none
# writes a clean shutdown marker and every rebooted replica reports epoch 2 dirty.
on_disk "4 $V2 $V1"
stop 4 KILL 137
stop "$V2" KILL 137
stop "$V1" KILL 137

# Bring back voter $V1 alone (quorum restored with $SEQ + $V1), leaving $V2 and
# node 4 down. $V1 fences epoch 2 and reports a dirty tail; because $V2 has not
# reported either, a plan naming only node 4 must exclude epoch 2 with
# needs_other_members.
start "$V1"
nodes_up "$SEQ" 2
wait_shard_epoch_fenced_dirty "$SEQ" "$SHARD" 2 1

PLAN_PARTIAL=$(client "$SEQ" shard force-end \
    --destroyed-node "$NODE4_BOOT" --dry-run --plan-out "$DIR/plan-needs-other.json")
printf '%s\n' "$PLAN_PARTIAL" | grep -q 'entries: 0 (' \
    || fail "partial plan unexpectedly listed entries: $PLAN_PARTIAL"
printf '%s\n' "$PLAN_PARTIAL" | grep -q "excluded shard $SHARD epoch .*/2: phase=fenced reason=needs_other_members" \
    || fail "partial plan did not exclude shard $SHARD epoch 2 with needs_other_members: $PLAN_PARTIAL"
echo "   with only node $V1 back (dirty), plan for node 4 excluded shard $SHARD epoch 2:"
printf '%s\n' "$PLAN_PARTIAL" | sed 's/^/   /'

# Bring back voter $V2 (also dirty from SIGKILL) while node 4 stays down.
# Now both surviving replicas of epoch 2 are dirty and node 4 is silent, so
# epoch 2 is permanently stuck in fenced until a forced end runs.
start "$V2"
nodes_up "$SEQ" 3
wait_shard_epoch_fenced_dirty "$SEQ" "$SHARD" 2 2

PLAN_REAL=$(client "$SEQ" shard force-end \
    --destroyed-node "$NODE4_BOOT" --dry-run --plan-out "$DIR/plan-node4.json")
N_ENTRIES=$(printf '%s\n' "$PLAN_REAL" | sed -n 's/^  entries: \([0-9][0-9]*\) (.*/\1/p')
case "$N_ENTRIES" in
    '' | 0 | *[!0-9]*) fail "real plan expected at least 1 entry: $PLAN_REAL" ;;
esac
printf '%s\n' "$PLAN_REAL" \
    | grep -q "plan shard $SHARD epoch .*/2: state=fenced surviving=\[1:3\] proposed_loss=\[4:end\]" \
    || fail "real plan missing expected shard $SHARD epoch 2 entry: $PLAN_REAL"
echo "   with nodes $V1 and $V2 both dirty and node 4 down, generated real plan:"
printf '%s\n' "$PLAN_REAL" | sed 's/^/   /'

# Confirm dry-run proposed nothing yet.
EP2_BEFORE=$(epoch_json "$SEQ" "$SHARD" 2)
printf '%s\n' "$EP2_BEFORE" | grep -q '"phase":"fenced"' \
    || fail "dry-run mutated shard $SHARD epoch 2: $EP2_BEFORE"
if printf '%s\n' "$EP2_BEFORE" | grep -q '"forced_losses":\['; then
    fail "dry-run recorded forced_losses on shard $SHARD epoch 2: $EP2_BEFORE"
fi

# Apply the plan for real against the live cluster.
APPLY1=$(client "$SEQ" --json shard force-end \
    --plan "$DIR/plan-node4.json" --accept-loss --reason "node 4 destroyed in e2e")
printf '%s\n' "$APPLY1" | grep -q "\"applied\":$N_ENTRIES,\"skipped\":0,\"failed\":0" \
    || fail "first plan apply did not apply all $N_ENTRIES entries: $APPLY1"

EP2_AFTER1=$(epoch_json "$SEQ" "$SHARD" 2)
printf '%s\n' "$EP2_AFTER1" | grep -qE '"phase":"(decided|recovered)"' \
    || fail "shard $SHARD epoch 2 did not move out of fenced after plan apply: $EP2_AFTER1"
printf '%s\n' "$EP2_AFTER1" | grep -q '"end":3,' \
    || fail "shard $SHARD epoch 2 decided end is not 3: $EP2_AFTER1"
printf '%s\n' "$EP2_AFTER1" | grep -q '"losses":\[{"first":4}\]' \
    || fail "shard $SHARD epoch 2 losses are not [4:end]: $EP2_AFTER1"
FORCED1=$(count_substr "$EP2_AFTER1" '"reason":"node 4 destroyed in e2e"')
expect "$FORCED1" 1 "forced_losses count after first apply"
echo "   applied plan for real: $N_ENTRIES entry/entries applied, shard $SHARD epoch 2 end=3 losses=[4:end]"

# Apply the exact same plan file a second time: stored request_ids replay
# idempotently without applying twice.
APPLY2=$(client "$SEQ" --json shard force-end \
    --plan "$DIR/plan-node4.json" --accept-loss --reason "node 4 destroyed in e2e")
printf '%s\n' "$APPLY2" | grep -q "\"applied\":$N_ENTRIES,\"skipped\":0,\"failed\":0" \
    || fail "second plan apply did not replay idempotently: $APPLY2"
EP2_AFTER2=$(epoch_json "$SEQ" "$SHARD" 2)
FORCED2=$(count_substr "$EP2_AFTER2" '"reason":"node 4 destroyed in e2e"')
expect "$FORCED2" 1 "forced_losses count after second apply of same plan file"
printf '%s\n' "$EP2_AFTER2" | grep -q '"version":0,' \
    || fail "second apply bumped decision version: $EP2_AFTER2"
echo "   replayed same plan file: idempotent (forced_losses=1, decision version=0)"

# If node 4 was epoch 2's sequencer on $SHARD, it is still down so confirm-stop
# lets recovery finish to recovered; if $V1 or $V2 was sequencer, its new boot
# attests ProcessExited automatically.
SEQ2_INC=$(printf '%s\n' "$EP2_AFTER2" | sed -n 's/.*"sequencer":"\([^"]*\)".*/\1/p')
SEQ2=$(printf '%s\n' "$SEQ2_INC" | cut -d: -f2)
if [ "$SEQ2" = 4 ] && printf '%s\n' "$EP2_AFTER2" | grep -q '"stopped":false'; then
    GEN=$(printf '%s\n' "$NODE4_BOOT" | cut -d: -f1)
    OUT=$(client "$SEQ" shard confirm-stop "$SHARD" \
        --generation "$GEN" --epoch 2 --sequencer "$SEQ2_INC" \
        --confirm-fenced --reason "node 4 destroyed in e2e")
    echo "   confirmed stop for node 4 sequencer on shard $SHARD epoch 2"
fi

# Wait for shard $SHARD epoch 2 to reach recovered and verify all 7 records
# are readable with --skip-gap (and --fail-on-gap reports the forced loss gap).
rec2=""
for _ in $(seq 1 150); do
    EP2_NOW=$(epoch_json "$SEQ" "$SHARD" 2)
    if printf '%s\n' "$EP2_NOW" | grep -q '"phase":"recovered"'; then
        rec2=yes
        break
    fi
    sleep 0.1
done
[ -n "$rec2" ] || fail "shard $SHARD epoch 2 did not finish recovering after force-end: $EP2_NOW"

SKIP_OUT=$("$BIN" --server "$(url "$SEQ")" read orders --skip-gap 2> "$DIR/skip.err") \
    || fail "read orders --skip-gap failed: exit $?: $(cat "$DIR/skip.err")"
expect "$(joined "$SKIP_OUT")" "$EXPECTED" "step 5 read orders --skip-gap after forced end"
grep -qi "gap" "$DIR/skip.err" \
    || fail "read --skip-gap did not report the forced unknown-tail gap: $(cat "$DIR/skip.err")"

# Restart node 4 and verify the saved plan file is now refused with zero proposals.
start 4
nodes_up "$SEQ" 4
nodes_up 4 4

code=0
"$BIN" --server "$(url "$SEQ")" shard force-end \
    --plan "$DIR/plan-node4.json" --accept-loss --reason "node 4 destroyed in e2e" \
    > "$DIR/reapply-live.out" 2> "$DIR/reapply-live.err" || code=$?
expect "$code" 2 "apply plan after node 4 returned exit code (stderr: $(cat "$DIR/reapply-live.err"))"
grep -q "currently UP" "$DIR/reapply-live.err" \
    || fail "apply plan after node 4 returned missing live-node reason: $(cat "$DIR/reapply-live.err")"
EP2_AFTER_LIVE=$(epoch_json "$SEQ" "$SHARD" 2)
FORCED3=$(count_substr "$EP2_AFTER_LIVE" '"reason":"node 4 destroyed in e2e"')
expect "$FORCED3" 1 "forced_losses count after refused live-node plan apply"
echo "   refused saved plan after node 4 returned: exit $code ($(cat "$DIR/reapply-live.err"))"

echo "== stop"
stop 4 TERM 0
stop 3 TERM 0
stop 2 TERM 0
stop 1 TERM 0
echo "e2e: ok"
