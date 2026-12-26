#!/bin/sh
# Four nodes that take several times what they keep, with the real binary at
# three replicas per epoch. Old files go while new ones come, and the space
# that a node takes stays bounded:
#   1. Four publishers, one per shard, each through another node, write
#      without a pause. A file is closed after five seconds, and records are
#      kept for little more than two minutes, which is the least that the
#      window of message IDs allows.
#   2. On the way node 4 is drained. Its last copies are trimmed like
#      everything else, and it is removed without --force.
#   3. In the end every node that is left has the same records of each queue:
#      all from some record on, in order, and none is gone that is younger
#      than the retention. A reader that kept up has seen every record there
#      ever was, and one with an old cursor is told of what it missed.
#   4. With nothing new to write, everything goes, and the space with it.
#
# Measures and prints what each node wrote, what it held at most, and the
# longest time between two records of a queue.
#
# The data directories must be on a filesystem the store accepts, so they
# are created under target/ and not under /tmp. A run takes about ten
# minutes, writes some 4 GB there and holds up to 2 GB at a time.
set -eu

cd "$(dirname "$0")/.."
cargo build --locked -p autobus
BIN=$PWD/target/debug/autobus
DIR=$(mktemp -d "$PWD/target/e2e-ret.XXXXXX")
BASE=${AUTOBUS_E2E_PORT:-17570}
# How long the others go on once node 4 is removed.
WITH_THREE=${AUTOBUS_E2E_SECONDS:-150}
RETENTION=122
PIDS=""

cleanup() {
    : > "$DIR/stop" 2> /dev/null || true
    # Clients would go on trying for a while after their nodes are gone.
    for pid in $(cat "$DIR"/pub[1-4].pid "$DIR"/follow[1-4].pid 2> /dev/null) $PIDS; do
        kill -KILL "$pid" 2> /dev/null || true
    done
    wait 2> /dev/null || true
    if [ "${AUTOBUS_E2E_KEEP_LOGS:-0}" = 1 ]; then
        rm -rf "$DIR"/n[1-4]
        echo "e2e-retention: kept logs under $DIR" >&2
    else
        rm -rf "$DIR"
    fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

fail() {
    echo "e2e-retention: FAILED: $1" >&2
    for n in 1 2 3 4; do
        [ -f "$DIR/run$n.log" ] && tail -n 20 "$DIR/run$n.log" | sed "s/^/node $n: /" >&2
    done
    exit 1
}

url() {
    echo "ws://127.0.0.1:$((BASE + $1))"
}

# Runs a client command against node $1. Call it in an assignment of its own
# or as a command, so that its failure ends the script.
client() {
    node=$1
    shift
    "$BIN" --server "$(url "$node")" "$@" 2> "$DIR/client.err" \
        || fail "autobus $* at node $node: exit $?: $(cat "$DIR/client.err")"
}

# Files small enough that some are closed, and deleted, all the time.
start() {
    "$BIN" run --data "$DIR/n$1" --partition-size 64MiB --partition-span 5s \
        >> "$DIR/run$1.log" 2>&1 &
    pid=$!
    PIDS="$PIDS $pid"
    echo "$pid" > "$DIR/pid$1"
    for _ in $(seq 1 300); do
        if grep -q "listening on" "$DIR/run$1.log" \
            && "$BIN" --server "$(url "$1")" info > /dev/null 2>&1; then
            return 0
        fi
        kill -0 "$pid" 2> /dev/null || fail "node $1 exited"
        sleep 0.1
    done
    fail "node $1 did not start serving"
}

join() {
    "$BIN" join --data "$DIR/n$1" --seed "$(url 1)" --advertise "$(url "$1")" \
        --listen "127.0.0.1:$((BASE + $1))" --token-file "$DIR/token" 2> "$DIR/join$1.log" \
        || fail "join $1: $(cat "$DIR/join$1.log")"
    start "$1"
}

# Waits up to $1 tenths of a second for the command that follows to succeed.
until_ok() {
    left=$1
    shift
    while ! "$@"; do
        left=$((left - 1))
        [ "$left" -gt 0 ] || return 1
        sleep 0.1
    done
}

# Column $2 of node $1 in `node list`: 3=STATE 4=UP 13=FULL 14=TO_LEAVE
node_col() {
    "$BIN" --server "$(url 1)" node list 2> /dev/null \
        | awk -F '\t' -v n="$1" -v col="$2" 'NR > 1 && $1 == n { print $col }'
}

all_up() {
    [ "$("$BIN" --server "$(url 1)" node list 2> /dev/null \
        | awk -F '\t' 'NR > 1 && $4 == "yes"' | wc -l)" = "$1" ]
}

three_voters() {
    "$BIN" --server "$(url 3)" info 2> /dev/null | grep -Eq '^voters: +1,2,3$'
}

all_open() {
    [ "$("$BIN" --server "$(url 1)" shard list 2> /dev/null \
        | awk -F '\t' 'NR > 1 && $3 == "open" && $4 == "0"' | wc -l)" = 4 ]
}

has_left() {
    [ "$(node_col 4 14)" = 0 ]
}

copies_gone() {
    "$BIN" --server "$(url 1)" node remove 4 --dry-run > /dev/null 2> "$DIR/remove.err"
}

# KiB that the files of node $1 take, whatever their length says.
held() {
    du -sk "$DIR/n$1" 2> /dev/null | cut -f 1
}

# The number in the name of the oldest file of records at node $1, if there is
# one.
oldest_file() {
    for file in "$DIR/n$1"/log/p-*.data; do
        name=${file##*/p-}
        [ "$name" = "*.data" ] || echo "$((0x${name%.data}))"
        return 0
    done
}

# Runs the command from $2 on with its process ID in file $1.
as_pid() {
    # shellcheck disable=SC2016
    sh -c 'echo $$ > "$1"; shift; exec "$@"' sh "$@"
}

# Writes numbered lines of some 8 KB, a hundred in a second, until it is
# told to stop, to queue $1 through node $1. There is an answer for each line.
publish() {
    awk -v stop="$DIR/stop" 'BEGIN {
        pad = sprintf("%8000s", ""); gsub(/ /, "x", pad)
        for (i = 1; ; i++) {
            print i " " pad
            if (i % 10 == 0) {
                fflush()
                if (system("sleep 0.1; [ ! -f " stop " ]") != 0) exit 0
            }
        }
    }' \
        | as_pid "$DIR/pub$1.pid" "$BIN" --server "$(url "$1")" \
            pub "$(cat "$DIR/queue.$1")" --lines --json --retry-timeout 30s \
            2> "$DIR/pub$1.err" > "$DIR/acked.$1"
}

# Reads queue $1 behind its first record as it grows, through node $2, and
# notes the number and the time of each record, or the gap that it is told of.
follow() {
    as_pid "$DIR/follow$1.pid" "$BIN" --server "$(url "$2")" \
        read "$(cat "$DIR/queue.$1")" --after "$(cat "$DIR/first.$1")" --follow --format jsonl \
        2> "$DIR/follow$1.err" \
        | sed -u 's/.*"timestamp":"\([^"]*\)".*"data":"\([0-9]*\) .*/\2 \1/' > "$DIR/seen.$1"
}

echo "== setup: four nodes, retention ${RETENTION} s, files of 5 s"
"$BIN" init --data "$DIR/n1" --advertise "$(url 1)" --admin-key-out "$DIR/admin.nk" \
    --listen "127.0.0.1:$((BASE + 1))" --shards 4 --replication 3 \
    2> "$DIR/init.log" || fail "init: $(cat "$DIR/init.log")"
export AUTOBUS_KEY="$DIR/admin.nk"
start 1
client 1 config set --retention "${RETENTION}s" --force > /dev/null
(umask 077 && : > "$DIR/token")
client 1 token create --ttl 10m --uses 3 > "$DIR/token"
join 2
join 3
until_ok 300 all_up 3 || fail "three nodes are not up"
client 1 node promote 2 3 > /dev/null
until_ok 400 three_voters || fail "nodes 2 and 3 do not vote"
join 4
until_ok 300 all_up 4 || fail "four nodes are not up"
until_ok 600 all_open || fail "the shards did not open"

# One queue for each shard.
cand=0
found=0
while [ "$found" -lt 4 ]; do
    cand=$((cand + 1))
    answer=$(client 1 --json pub "ret-$cand" "0")
    shard=$(printf '%s\n' "$answer" | sed -n 's/.*"stream":"shard-\([0-9]*\)-.*/\1/p')
    [ -n "$shard" ] || fail "no shard in $answer"
    if [ ! -f "$DIR/queue.$((shard + 1))" ]; then
        echo "ret-$cand" > "$DIR/queue.$((shard + 1))"
        printf '%s\n' "$answer" | sed 's/.*"cursor":"\([^"]*\)".*/\1/' > "$DIR/first.$((shard + 1))"
        found=$((found + 1))
    fi
done

echo "== 1. publish through every node, 3 MB in a second"
for n in 1 2 3 4; do
    follow "$n" $((n % 3 + 1)) &
    publish "$n" &
    eval "PUB$n=$!"
    echo 0 > "$DIR/most.$n"
done
# Looks at the space of every node until it is told to stop.
(
    while [ ! -f "$DIR/stop" ]; do
        for n in 1 2 3 4; do
            now=$(held "$n")
            [ "${now:-0}" -le "$(cat "$DIR/most.$n")" ] || echo "$now" > "$DIR/most.$n"
        done
        "$BIN" --server "$(url 1)" node list 2> /dev/null \
            | awk -F '\t' 'NR > 1 && $13 == "yes"' >> "$DIR/full"
        sleep 1
    done
) &
WATCH=$!
began=$(date +%s)
deletes() {
    oldest=$(oldest_file "$1")
    [ "${oldest:-0}" -gt 1 ]
}
# Node 4 has its first record only once a shard has moved to it.
for n in 1 2 3 4; do
    until_ok 3000 deletes "$n" || fail "node $n has not deleted a file"
done
echo "   every node has deleted a file after $(($(date +%s) - began)) s"

echo "== 2. drain node 4 and remove it once its copies are trimmed"
began=$(date +%s)
client 1 node drain 4 > /dev/null
until_ok 300 has_left || fail "node 4 still takes part in $(node_col 4 14) shards"
until_ok 1500 copies_gone || fail "node 4 still holds copies: $(cat "$DIR/remove.err")"
client 1 --timeout 30s node remove 4 > /dev/null
[ "$(node_col 4 3)" = removed ] || fail "node 4 is $(node_col 4 3)"
echo "   drained, trimmed and removed in $(($(date +%s) - began)) s"
sleep "$WITH_THREE"

echo "== 3. every node has the same, and nothing went too early"
# No more is trimmed while it is read.
client 1 config set --retention 1h > /dev/null
due=$(date -u -d "$RETENTION seconds ago" +%Y-%m-%dT%H:%M:%S.%3NZ)
: > "$DIR/stop"
for n in 1 2 3 4; do
    eval "pid=\$PUB$n"
    wait "$pid" || fail "publisher $n: $(cat "$DIR/pub$n.err")"
done
wait "$WATCH" || true
[ ! -s "$DIR/full" ] || fail "a node was full: $(head -n 1 "$DIR/full")"
sent=0
for q in 1 2 3 4; do
    queue=$(cat "$DIR/queue.$q")
    count=$(wc -l < "$DIR/acked.$q")
    sent=$((sent + count))
    has_seen() {
        [ "$(wc -l < "$DIR/seen.$q")" -ge "$count" ]
    }
    until_ok 300 has_seen || fail "$queue: the reader is behind: $(tail -n 1 "$DIR/seen.$q")"
    cut -d ' ' -f 1 "$DIR/seen.$q" > "$DIR/numbers"
    seq 1 "$count" | cmp -s - "$DIR/numbers" \
        || fail "$queue: the reader that kept up has not seen every record once"
    # The first that was too young to go when retention was raised.
    young=$(awk -v due="$due" '$2 "" > due { print $1; exit }' "$DIR/seen.$q")
    for n in 1 2 3; do
        "$BIN" --server "$(url "$n")" read "$queue" --format raw 2> "$DIR/read.err" \
            | cut -d ' ' -f 1 > "$DIR/read.$q.$n" || fail "read $queue at node $n"
        # The very first record was published by itself, before the lines.
        first=$(head -n 1 "$DIR/read.$q.$n")
        [ "$first" -gt 1 ] || fail "$queue at node $n: nothing is trimmed"
        [ "$first" -le "$young" ] \
            || fail "$queue at node $n begins at $first, and $young was too young to go at $due"
        seq "$first" "$count" | cmp -s - "$DIR/read.$q.$n" \
            || fail "$queue at node $n: not every record from $first through $count"
    done
    # Trimming goes by the state of the registry, which all nodes share.
    for n in 2 3; do
        cmp -s "$DIR/read.$q.1" "$DIR/read.$q.$n" \
            || fail "$queue: node $n does not begin where node 1 does"
    done
    code=0
    "$BIN" --server "$(url 2)" read "$queue" --after "$(cat "$DIR/first.$q")" --limit 1 \
        --format jsonl > "$DIR/gap.out" 2> "$DIR/gap.err" || code=$?
    grep -q trimmed "$DIR/gap.out" "$DIR/gap.err" \
        || fail "$queue: an old cursor is not told of a trim (exit $code): $(cat "$DIR/gap.out")"
    echo "   $queue: $count records written, those from $first on are there"
done

echo "== 4. with nothing new, everything goes"
client 1 config set --retention "${RETENTION}s" --force > /dev/null
is_empty() {
    for q in 1 2 3 4; do
        [ -z "$("$BIN" --server "$(url 1)" read "$(cat "$DIR/queue.$q")" --format raw \
            --limit 1 2> /dev/null | head -c 1)" ] || return 1
    done
}
until_ok 1500 is_empty || fail "there are still records"
is_small() {
    for n in 1 2 3; do
        [ "$(held "$n")" -lt $((400 * 1024)) ] || return 1
    done
}
until_ok 600 is_small || fail "the nodes still hold $(held 1), $(held 2) and $(held 3) KiB"

echo "== metrics"
echo "   acknowledged: $sent records of 8 KB, $((sent * 8 / 1000)) MB on three nodes each"
for q in 1 2 3 4; do
    awk -v queue="$(cat "$DIR/queue.$q")" '{
        split(substr($2, 12, 12), at, ":")
        ms = (at[1] * 60 + at[2]) * 60000 + at[3] * 1000
        # A run can go past midnight.
        if (NR > 1 && ms >= last && ms - last > most) { most = ms - last; number = $1 }
        last = ms
    }
    END { printf "   %s: at most %d ms between two records, before %d\n", queue, most, number }
    ' "$DIR/seen.$q"
done
for n in 1 2 3; do
    most=$(($(cat "$DIR/most.$n") / 1024))
    # Four shards at three replicas are all on each of three nodes.
    wrote=$((sent * 8 * 3 / 4 / 1000))
    echo "   node $n: at least $wrote MB written, at most $most MiB held, $(held "$n") KiB at the end"
    [ "$((most * 2))" -lt "$wrote" ] || fail "node $n held $most MiB of $wrote MB"
done
echo "e2e-retention: ok"
