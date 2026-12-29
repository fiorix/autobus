#!/bin/sh
# End-to-end check of what becomes of damaged records, with the real binary:
# one byte of a record is changed in the files of a node. The node tells the
# cluster that it lacks the record, copies it from a node that has it, and
# lacks nothing any more. Nobody who reads notices.
#
# It is done to a node that is down, which finds the damage as it starts, and
# to nodes that run, which find it when somebody reads. The second time both
# other nodes lose the record that the first one was given back. What they
# serve and copy can then only be from there.
#
# At last one record is damaged on every node. Nobody can read it any more,
# and nobody passes over it either, until an operator gives it up. What a node
# still has cannot be given up.
#
# A node that lacks something says so in its log, a look at its files ends with
# 1, and a read that gets no further names the record and its shard.
#
# The data directories must be on a filesystem the store accepts, so they are
# created under target/ and not under /tmp. Needs curl, for the numbers that
# the nodes keep.
set -eu

cd "$(dirname "$0")/.."
command -v curl > /dev/null || {
    echo "e2e: skipped, nothing was checked: curl is not installed"
    exit 0
}
BIN=${AUTOBUS_BIN:-}
if [ -z "$BIN" ]; then
    cargo build --locked -p autobus
    BIN=$PWD/target/debug/autobus
fi
DIR=$(mktemp -d "$PWD/target/e2edmg.XXXXXX")
BASE=${AUTOBUS_E2E_PORT:-18960}
PIDS=""
RECORDS=6

cleanup() {
    for pid in $PIDS; do
        kill -KILL "$pid" 2> /dev/null || true
    done
    wait 2> /dev/null || true
    rm -rf "$DIR"
}
trap cleanup EXIT
trap "exit 130" INT TERM

fail() {
    echo "e2e: FAILED: $1" >&2
    for n in 1 2 3; do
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

# Runs a client command against the servers $1, and prints its output only if
# it succeeded. Call it on its own or in an assignment.
client() {
    servers=$1
    shift
    "$BIN" --server "$servers" "$@" 2> "$DIR/client.err" \
        || fail "autobus $* at $servers: exit $?: $(cat "$DIR/client.err")"
}

launch() {
    : > "$DIR/run$1.log"
    "$BIN" run --data "$DIR/n$1" >> "$DIR/run$1.log" 2>&1 &
    pid=$!
    PIDS="$PIDS $pid"
    echo "$pid" > "$DIR/pid$1"
}

# Waits until node $1 answers. It does not before most of the nodes run.
serving() {
    for _ in $(seq 1 300); do
        if grep -q "listening on" "$DIR/run$1.log" \
            && "$BIN" --server "$(url "$1")" info > /dev/null 2>&1; then
            return 0
        fi
        kill -0 "$(cat "$DIR/pid$1")" 2> /dev/null || fail "node $1 exited"
        sleep 0.1
    done
    fail "node $1 did not start serving"
}

start() {
    launch "$1"
    serving "$1"
}

stop() {
    pid=$(cat "$DIR/pid$1")
    kill -TERM "$pid"
    code=0
    # The shell reports a killed child on its own; that is expected here.
    { wait "$pid" || code=$?; } 2> /dev/null
    [ "$code" = 0 ] || fail "node $1 ended with $code"
}

# Waits until every shard is open with nothing left to recover.
shards_open() {
    for _ in $(seq 1 600); do
        open=$("$BIN" --server "$ALL" shard list 2> /dev/null \
            | awk 'NR > 1 && $3 == "open" && $4 == "0"' | wc -l)
        [ "$open" = 4 ] && return 0
        sleep 0.1
    done
    fail "the shards did not open: $("$BIN" --server "$ALL" shard list 2>&1)"
}

# The number $2 on the page of node $1.
number() {
    curl -sf --max-time 5 "http://127.0.0.1:$((BASE + 10 + $1))/metrics" > "$DIR/page" \
        || fail "node $1 shows no numbers"
    awk -v name="$2" '$1 == name { print $2; seen = 1 } END { exit !seen }' "$DIR/page" \
        || fail "node $1 has no $2"
}

# Changes one byte in every whole copy of record $2 in the files of node $1.
damage() {
    found=0
    for file in "$DIR/n$1"/log/p-*.data; do
        LC_ALL=C grep -aboF "record-$2-" "$file" > "$DIR/places" || continue
        while IFS=: read -r at _; do
            printf '#' | dd of="$file" bs=1 seek="$at" conv=notrunc,fsync 2> /dev/null \
                || fail "cannot write to $file"
            found=$((found + 1))
        done < "$DIR/places"
    done
    [ "$found" -gt 0 ] || fail "record $2 is not in the files of node $1"
}

# Waits until node $1 has copied more than the $2 records that it had copied
# before, and lacks nothing.
mended() {
    for _ in $(seq 1 600); do
        copied=$(number "$1" autobus_node_copied_records_total)
        lacks=$(number "$1" autobus_node_lacking_epochs)
        [ "$copied" -gt "$2" ] && [ "$lacks" = 0 ] && return 0
        sleep 0.1
    done
    fail "node $1 lacks something of $lacks epochs, with $copied records copied, $2 of them before"
}

# Checks that node $1, which does not run, has the exit code $2 when it is
# looked at.
inspected() {
    code=0
    "$BIN" local inspect --verify-crc --data "$DIR/n$1" > "$DIR/look" 2>&1 || code=$?
    expect "$code" "$2" "a look at the files of node $1 ($(cat "$DIR/look"))"
}

# Checks whether node $1 has said since its start that it lacks records. A node
# writes what it has to say a few times a second, so its numbers can be ahead of
# that, and whether it says nothing is known only a little later.
says_so() {
    said=no
    looks=50
    [ "$2" = yes ] || looks=5
    for _ in $(seq 1 "$looks"); do
        grep -q "are damaged or gone on this node" "$DIR/run$1.log" && said=yes && break
        sleep 0.1
    done
    expect "$said" "$2" "whether node $1 says that it lacks records"
}

# Checks that every node serves all records, once and in order.
all_there() {
    for n in 1 2 3; do
        client "$(url "$n")" read orders --fail-on-gap > "$DIR/read"
        cmp -s "$DIR/read" "$DIR/acked" \
            || fail "node $n serves something else: $(diff "$DIR/acked" "$DIR/read" | head -5)"
    done
}

echo "== three nodes, and an epoch that has ended"
"$BIN" init --data "$DIR/n1" --advertise "$(url 1)" --admin-key-out "$DIR/admin.nk" \
    --listen "127.0.0.1:$((BASE + 1))" --metrics-listen "127.0.0.1:$((BASE + 11))" \
    --shards 4 --replication 3 2> "$DIR/init.log" || fail "init: $(cat "$DIR/init.log")"
export AUTOBUS_KEY="$DIR/admin.nk"
start 1
(umask 077 && "$BIN" --server "$(url 1)" token create --ttl 10m --uses 2 > "$DIR/token")
for n in 2 3; do
    "$BIN" join --data "$DIR/n$n" --seed "$(url 1)" --advertise "$(url "$n")" \
        --listen "127.0.0.1:$((BASE + n))" --metrics-listen "127.0.0.1:$((BASE + 10 + n))" \
        --token-file "$DIR/token" 2> "$DIR/join$n.log" \
        || fail "join of node $n: $(cat "$DIR/join$n.log")"
    start "$n"
done
client "$(url 1)" node promote 2 3 > "$DIR/out"
shards_open
: > "$DIR/acked"
for at in $(seq 1 "$RECORDS"); do
    client "$ALL" pub orders "record-$at-of-$RECORDS" > "$DIR/out"
    echo "record-$at-of-$RECORDS" >> "$DIR/acked"
    # What is written within a second is in one block, and one block is
    # damaged as a whole.
    sleep 1.5
done
# With a node gone no epoch has all its members, so every one ends. What a node
# wrote lately it serves from memory, and after a restart from its files.
for n in 1 2 3; do
    stop "$n"
    start "$n"
    shards_open
done
all_there
for n in 1 2 3; do
    expect "$(number "$n" autobus_node_lacking_epochs)" 0 "epochs that node $n lacks something of"
    says_so "$n" no
done

echo "== a node that is down loses a record, and has it again once it runs"
stop 1
inspected 1 0
damage 1 2
inspected 1 1
start 1
shards_open
mended 1 0
says_so 1 yes
all_there

echo "== nobody can tell what was in a block of a node that is down"
stop 1
file=$(grep -l "record-2-" "$DIR"/n1/log/p-*.data | head -n 1)
printf '#' | dd of="$file" bs=1 conv=notrunc,fsync 2> /dev/null || fail "cannot write to $file"
inspected 1 1
start 1
shards_open
mended 1 0
says_so 1 yes
all_there
stop 1
inspected 1 0
start 1
shards_open
says_so 1 no

echo "== the others lose the same one while they run"
before=$(number 2 autobus_node_copied_records_total)
before3=$(number 3 autobus_node_copied_records_total)
damage 2 2
damage 3 2
all_there
mended 2 "$before"
mended 3 "$before3"
says_so 2 yes
says_so 3 yes
all_there

echo "== nothing of it is left after a restart"
for n in 1 2 3; do
    stop "$n"
    inspected "$n" 0
    start "$n"
    shards_open
done
all_there
for n in 1 2 3; do
    expect "$(number "$n" autobus_node_lacking_epochs)" 0 "epochs that node $n lacks something of"
    says_so "$n" no
done

echo "== every node loses the same one, and nobody passes over it"
LOST=4
# generation:epoch:offset
at=$(client "$ALL" read orders --format jsonl | grep "record-$LOST-" \
    | sed 's/.*"cursor":"\([^"]*\)".*/\1/')
generation=${at%%:*}
offset=${at##*:}
epoch=${at#*:}
epoch=${epoch%:*}
for n in 1 2 3; do
    stop "$n"
done
for n in 1 2 3; do
    damage "$n" "$LOST"
done
for n in 1 2 3; do
    launch "$n"
done
for n in 1 2 3; do
    serving "$n"
done
shards_open
head -n $((LOST - 1)) "$DIR/acked" > "$DIR/before"
for n in 1 2 3; do
    code=0
    "$BIN" --server "$(url "$n")" read orders > "$DIR/read" 2> "$DIR/read.err" || code=$?
    expect "$code" 3 "read in front of a lost record at node $n ($(cat "$DIR/read.err"))"
    grep -q "no node gave $generation:$epoch:$offset of shard [0-3]" "$DIR/read.err" \
        || fail "node $n does not name the lost record $offset: $(cat "$DIR/read.err")"
    says_so "$n" yes
    cmp -s "$DIR/read" "$DIR/before" \
        || fail "node $n serves something else: $(diff "$DIR/before" "$DIR/read" | head -5)"
    expect "$(number "$n" autobus_node_lacking_epochs)" 1 "epochs that node $n lacks something of"
done

# Asks to give up the records $1. Whatever else is said goes with it.
give_up() {
    records=$1
    shift
    code=0
    "$BIN" --server "$ALL" shard force-end "$shard" --generation "$generation" \
        --epoch "$epoch" --expected-state recovered --decision-version 0 \
        --loss-range "$records" --accept-loss --reason "damaged on every node" "$@" \
        > "$DIR/review" 2>&1 || code=$?
}

echo "== it is given up, and only that one"
shard=
for at in 0 1 2 3; do
    client "$ALL" --json shard info "$at" > "$DIR/info"
    grep -q '"lacking":\[{' "$DIR/info" && shard=$at
done
[ -n "$shard" ] || fail "no shard says that a node lacks something"
# What ran the epoch then has been stopped since, by this script.
sequencer=$(client "$ALL" --json shard info "$shard" \
    | grep -o "\"epoch\":$epoch,\"phase\":\"recovered\",\"sequencer\":\"[^\"]*\"" \
    | sed 's/.*:"\(.*\)"/\1/')
client "$ALL" shard confirm-stop "$shard" --generation "$generation" --epoch "$epoch" \
    --sequencer "$sequencer" --confirm-fenced --reason "the process has ended" > "$DIR/out"
give_up "$offset:$offset"
expect "$code" 2 "review of a loss ($(cat "$DIR/review"))"
gone=$(sed -n 's/.*gone: \[\(.*\)\].*/\1/p' "$DIR/review")
for records in "$((offset - 1)):$((offset - 1))" "$offset:$((offset + 1))"; do
    give_up "$records" --gone "$gone"
    expect "$code" 1 "review of $records, which nodes still have ($(cat "$DIR/review"))"
    grep -q "still has" "$DIR/review" || fail "who has $records is not said: $(cat "$DIR/review")"
done
give_up "$offset:$offset" --gone "$gone"
expect "$code" 2 "review of what no node has ($(cat "$DIR/review"))"
token=$(sed -n 's/.*--confirm-force-end \(.*\)/\1/p' "$DIR/review")
give_up "$offset:$offset" --gone "$gone" --confirm-force-end "$token"
expect "$code" 0 "giving up what no node has ($(cat "$DIR/review"))"

grep -v "record-$LOST-" "$DIR/acked" > "$DIR/rest"
for n in 1 2 3; do
    client "$(url "$n")" read orders > "$DIR/read"
    cmp -s "$DIR/read" "$DIR/rest" \
        || fail "node $n serves something else: $(diff "$DIR/rest" "$DIR/read" | head -5)"
    expect "$(grep -c "gap (loss)" "$DIR/client.err")" 1 "gaps that node $n tells of"
done
# It is still damaged in the files, and nobody asks for it any more.
for n in 1 2 3; do
    stop "$n"
    inspected "$n" 0
done
echo "e2e: ok"
