#!/bin/sh
# End-to-end check of an update with the real binaries: the nodes of a
# cluster get a newer build one at a time, while clients go on publishing
# through all of them.
#
# Four nodes run the old build, three of them vote, and one of those that
# do not is killed for good. A node with the new build works beside the
# others and can be taken back to the old one. As long as a node that counts
# cannot follow, the cluster stays at its version and says who is in the
# way. Once all can, the dead node being blocked, an operator raises the
# version. From then on the old build is turned away and says what it needs,
# and with the new one the blocked node comes back. Everything that was
# acknowledged is read from every node, once and in order.
#
# The new build is this tree with a version of the cluster that is one higher
# and nothing else that differs. To check two releases against each other,
# name their binaries in AUTOBUS_OLD and AUTOBUS_NEW.
set -eu

cd "$(dirname "$0")/.."
OLD=${AUTOBUS_OLD:-}
NEW=${AUTOBUS_NEW:-}
if [ -z "$OLD" ]; then
    cargo build --locked -p autobus
    OLD=$PWD/target/debug/autobus
fi
if [ -z "$NEW" ]; then
    RUSTFLAGS="${RUSTFLAGS:-} --cfg autobus_next_version" \
        cargo build --locked -p autobus --target-dir target/next
    NEW=$PWD/target/next/debug/autobus
fi
DIR=$(mktemp -d "$PWD/target/e2eup.XXXXXX")
BASE=${AUTOBUS_E2E_PORT:-18900}
PIDS=""
QUEUES="orders invoices parcels"
PATIENCE_MS=15000
slow=""

cleanup() {
    : > "$DIR/enough"
    for pid in $PIDS; do
        kill -KILL "$pid" 2> /dev/null || true
    done
    # Whoever feeds a publisher notes that it got no answer.
    wait 2> /dev/null || true
    rm -rf "$DIR"
}
trap cleanup EXIT
trap "exit 130" INT TERM

fail() {
    echo "e2e: FAILED: $1" >&2
    for n in 1 2 3 4; do
        [ -f "$DIR/run$n.log" ] && tail -n 60 "$DIR/run$n.log" | sed "s/^/node $n: /" >&2
    done
    exit 1
}

expect() {
    [ "$1" = "$2" ] || fail "$3: expected '$2', got '$1'"
}

url() {
    echo "ws://127.0.0.1:$((BASE + $1))"
}

ALL="$(url 1),$(url 2),$(url 3)"

# Runs a client command of the old build against the servers $1, and prints
# its output only if it succeeded. Call it on its own or in an assignment.
client() {
    servers=$1
    shift
    "$OLD" --server "$servers" "$@" 2> "$DIR/client.err" \
        || fail "autobus $* at $servers: exit $?: $(cat "$DIR/client.err")"
}

# Starts node $1 with the binary $2 and waits until it admits clients.
start() {
    : > "$DIR/run$1.log"
    "$2" run --data "$DIR/n$1" >> "$DIR/run$1.log" 2>&1 &
    pid=$!
    PIDS="$PIDS $pid"
    echo "$pid" > "$DIR/pid$1"
    for _ in $(seq 1 300); do
        if grep -q "listening on" "$DIR/run$1.log" \
            && "$OLD" --server "$(url "$1")" info > /dev/null 2>&1; then
            return 0
        fi
        kill -0 "$pid" 2> /dev/null || fail "node $1 exited"
        sleep 0.1
    done
    fail "node $1 did not start serving"
}

# Sends node $1 the signal $2, waits for it and checks that it ended with
# $3.
stop() {
    pid=$(cat "$DIR/pid$1")
    kill "-$2" "$pid"
    code=0
    # The shell reports a killed child on its own; that is expected here.
    { wait "$pid" || code=$?; } 2> /dev/null
    [ "$code" = "$3" ] || fail "node $1 ended with $code after SIG$2, expected $3"
}

# Starts node $1 with the binary $2 and checks that it ends by itself, as
# the cluster has moved on to version 2.
turned_away() {
    code=0
    timeout 60 "$2" run --data "$DIR/n$1" > "$DIR/run$1.log" 2>&1 || code=$?
    [ "$code" != 0 ] && [ "$code" != 124 ] \
        || fail "node $1 went on with a build that is too old: exit $code"
    grep -q "the cluster runs with version 2" "$DIR/run$1.log" \
        || fail "node $1 did not say which version it needs"
}

# Waits until every shard is open with nothing left to recover.
shards_open() {
    for _ in $(seq 1 600); do
        open=$("$OLD" --server "$ALL" shard list 2> /dev/null \
            | awk 'NR > 1 && $3 == "open" && $4 == "0"' | wc -l)
        [ "$open" = 4 ] && return 0
        sleep 0.1
    done
    fail "the shards did not open: $("$OLD" --server "$ALL" shard list 2>&1)"
}

# Checks that every node which runs says that the cluster is at version $1.
at_version() {
    for n in $2; do
        now=""
        for _ in $(seq 1 100); do
            now=$("$OLD" --server "$(url "$n")" info 2> /dev/null \
                | awk '$1 == "cluster_version:" { print $2 }')
            [ "$now" = "$1" ] && break
            sleep 0.1
        done
        expect "$now" "$1" "the version of the cluster as node $n has it"
    done
}

# Asks to raise the version, with the options $1. PLAN is the answer without
# any space in it, and HELD the nodes that are in the way. If there are any,
# only a rehearsal may end without an error.
finalize() {
    code=0
    # The options are words of their own.
    # shellcheck disable=SC2086
    PLAN=$("$OLD" --server "$ALL" cluster upgrade-finalize $1 --json 2> "$DIR/client.err") || code=$?
    PLAN=$(printf '%s' "$PLAN" | tr -d ' \n')
    [ -n "$PLAN" ] || fail "upgrade-finalize $1 said nothing: $(cat "$DIR/client.err")"
    HELD=$(printf '%s' "$PLAN" | tr '{' '\n' | grep '"blocking":true' \
        | sed 's/.*"node_id":\([0-9]*\).*/\1/' | tr '\n' ' ') || true
    [ -n "$HELD" ] && [ "$1" != --dry-run ] && failed=yes || failed=no
    [ "$code" = 0 ] && ended=no || ended=yes
    expect "$ended" "$failed" "whether upgrade-finalize $1 ends with an error, held by '$HELD'"
}

plan_has() {
    case "$PLAN" in
        *"$1"*) ;;
        *) fail "$2: no '$1' in $PLAN" ;;
    esac
}

# Publishes numbered records to queue $1 through whichever node answers, one
# after the other, until it is told that it is enough. Each one that was
# acknowledged is noted, with how long that took.
publish() {
    mkfifo "$DIR/in.$1" "$DIR/out.$1"
    : > "$DIR/acked.$1"
    "$OLD" --server "$ALL" pub "$1" --lines --json --retry-timeout 60s \
        < "$DIR/in.$1" > "$DIR/out.$1" 2> "$DIR/pub.$1.err" &
    PIDS="$PIDS $!"
    (
        exec 3> "$DIR/in.$1" 4< "$DIR/out.$1"
        at=0
        while [ ! -f "$DIR/enough" ]; do
            at=$((at + 1))
            before=$(date +%s%N)
            echo "$1-$at" >&3
            if ! read -r _ <&4; then
                echo "$1-$at got no answer" > "$DIR/failed.$1"
                exit 1
            fi
            echo "$1-$at" >> "$DIR/acked.$1"
            echo "$((($(date +%s%N) - before) / 1000000)) $(cat "$DIR/doing")" >> "$DIR/waits"
            sleep 0.02
        done
    ) &
    echo "$!" > "$DIR/feeder.$1"
}

# Waits until every publisher had another record acknowledged.
goes_on() {
    for queue in $QUEUES; do
        before=$(wc -l < "$DIR/acked.$queue")
        for _ in $(seq 1 600); do
            [ ! -f "$DIR/failed.$queue" ] \
                || fail "$(cat "$DIR/failed.$queue"): $(cat "$DIR/pub.$queue.err")"
            now=$(wc -l < "$DIR/acked.$queue")
            [ "$now" -gt "$before" ] && continue 2
            sleep 0.1
        done
        fail "nothing is acknowledged in $queue: $(cat "$DIR/pub.$queue.err")"
    done
}

# Gives node $1 the binary $2 while clients go on.
replace() {
    echo "node $1" > "$DIR/doing"
    stop "$1" TERM 0
    start "$1" "$2"
    shards_open
    goes_on
}

echo "== four nodes with the old build, and clients that publish"
"$OLD" init --data "$DIR/n1" --advertise "$(url 1)" --admin-key-out "$DIR/admin.nk" \
    --listen "127.0.0.1:$((BASE + 1))" --shards 4 --replication 3 2> "$DIR/init.log" \
    || fail "init: $(cat "$DIR/init.log")"
export AUTOBUS_KEY="$DIR/admin.nk"
start 1 "$OLD"
(umask 077 && "$OLD" --server "$(url 1)" token create --ttl 10m --uses 3 > "$DIR/token")
for n in 2 3 4; do
    "$OLD" join --data "$DIR/n$n" --seed "$(url 1)" --advertise "$(url "$n")" \
        --listen "127.0.0.1:$((BASE + n))" --token-file "$DIR/token" 2> "$DIR/join$n.log" \
        || fail "join of node $n: $(cat "$DIR/join$n.log")"
    start "$n" "$OLD"
done
client "$(url 1)" node promote 2 3 > "$DIR/out"
shards_open
echo "the start" > "$DIR/doing"
for queue in $QUEUES; do
    publish "$queue"
done
goes_on
at_version 1 "1 2 3 4"
finalize --dry-run
plan_has '"target_version":1' "nothing newer is there"
expect "$HELD" "" "the nodes in the way when nothing newer is there"

echo "== a node dies for good, still with the old build"
echo "the node that dies" > "$DIR/doing"
stop 4 KILL 137
for _ in $(seq 1 300); do
    UP=$("$OLD" --server "$ALL" node list 2> /dev/null | awk -F '\t' '$1 == 4 { print $4 }')
    [ "$UP" = no ] && break
    sleep 0.1
done
expect "$UP" no "whether the dead node is up"
shards_open
goes_on

echo "== one node gets the new build, goes back to the old one, and gets it again"
replace 1 "$NEW"
finalize ""
plan_has '"changed":false' "three nodes cannot follow"
expect "$HELD" "2 3 4 " "the nodes in the way of the first with the new build"
at_version 1 "1 2 3"
replace 1 "$OLD"
finalize ""
expect "$HELD" "" "the nodes in the way when all have the old build again"
replace 1 "$NEW"

echo "== the others follow"
replace 2 "$NEW"
replace 3 "$NEW"
finalize ""
plan_has '"changed":false' "the dead node cannot follow"
expect "$HELD" "4 " "the nodes in the way when only the dead one is left"
at_version 1 "1 2 3"

echo "== the dead node is blocked, and the version is raised"
echo "the switch" > "$DIR/doing"
client "$ALL" node block 4 --force > "$DIR/out"
finalize --dry-run
plan_has '"target_version":2' "all that count can follow"
plan_has '"changed":false' "a rehearsal"
at_version 1 "1 2 3"
finalize ""
plan_has '"changed":true' "the switch"
at_version 2 "1 2 3"
goes_on
finalize ""
plan_has '"changed":false' "the switch once more"
plan_has '"current_version":2' "the switch once more"

echo "== the old build is turned away, and changes nothing"
echo "node 3" > "$DIR/doing"
stop 3 TERM 0
turned_away 3 "$OLD"
start 3 "$NEW"
shards_open
goes_on
client "$ALL" node unblock 4 > "$DIR/out"
turned_away 4 "$OLD"
start 4 "$NEW"
at_version 2 "4"
shards_open
goes_on

echo "== everything that was acknowledged is there, once and in order"
: > "$DIR/enough"
for queue in $QUEUES; do
    wait "$(cat "$DIR/feeder.$queue")" || fail "$(cat "$DIR/failed.$queue"): $(cat "$DIR/pub.$queue.err")"
    for n in 1 2 3 4; do
        "$OLD" --server "$(url "$n")" read "$queue" --fail-on-gap \
            > "$DIR/read" 2> "$DIR/client.err" \
            || fail "read of $queue at node $n: $(cat "$DIR/client.err")"
        cmp -s "$DIR/read" "$DIR/acked.$queue" \
            || fail "node $n serves something else in $queue: $(diff "$DIR/acked.$queue" "$DIR/read" | head -5)"
    done
done
echo "records: $(cat "$DIR"/acked.* | wc -l)"
for doing in "the start" "the node that dies" "node 1" "node 2" "node 3" "the switch"; do
    longest=$(awk -v doing="$doing" '{ of = $0; sub(/^[0-9]+ /, "", of) } of == doing && $1 > most { most = $1 }
        END { print most + 0 }' "$DIR/waits")
    echo "longest wait of a publisher, $doing: $longest ms"
    # The shards of a node that is replaced beside a dead one have nowhere to
    # go. They wait until it runs again, and not for the dead one as well,
    # for which a cluster that starts anew has half a minute.
    [ "$longest" -lt "$PATIENCE_MS" ] || slow="$slow $doing"
done
[ -z "$slow" ] || fail "a publisher waited for more than $PATIENCE_MS ms:$slow"
for n in 1 2 3 4; do
    stop "$n" TERM 0
done
echo "e2e: ok"
