#!/bin/sh
# Four nodes that take several times what they keep, with the real binary at
# three replicas per epoch. Old files go while new ones come, and the space
# that a node takes stays bounded:
#   1. Four publishers, one per shard, each through another node, write
#      without a pause. A file is closed after five seconds, and records are
#      kept for little more than two minutes, which is the least that the
#      window of message IDs allows.
#   2. On the way node 4 is drained. Its last copies are trimmed like
#      everything else, its disk shrinks, and it is removed without --force
#      and exits on its own.
#   3. In the end every node that is left has the same records and payloads of
#      each queue: all from some record on, in order, with no gaps, none is
#      gone that is younger than the retention, and none stays that is much
#      older. A reader that kept up has seen every record there ever was with
#      no stderr or gap, and one with an old cursor is told of a trim at every
#      node and resumes cleanly at the first surviving record.
#   4. With nothing new to write, every queue becomes empty on every surviving
#      node (exit 0, empty read, empty `queue list` with `uncounted` 0), and
#      the space on disk shrinks below 8 MiB per node.
#
# Measures and prints what each node wrote, what it held at most, and the
# longest time between two records of a queue (failing above 10 s).
#
# The data directories must be on a filesystem the store accepts, so they
# are created under target/ and not under /tmp. A run takes about ten
# minutes, writes some 4 GB there and holds up to 2 GB at a time.
set -eu

cd "$(dirname "$0")/.."
if [ -n "${AUTOBUS_BIN:-}" ]; then
    BIN=$AUTOBUS_BIN
else
    cargo build --locked -p autobus
    BIN=$PWD/target/debug/autobus
fi
DIR=$(mktemp -d "$PWD/target/e2e-ret.XXXXXX")
BASE=${AUTOBUS_E2E_PORT:-17570}
# How long the others go on once node 4 is removed.
WITH_THREE=${AUTOBUS_E2E_SECONDS:-150}
RETENTION=122
PARTITION_SIZE_MIB=64
PARTITION_SPAN=5
# At the end (and on node 4 once its copies trim), only sparse unwritten
# partition files and registry metadata remain (~600 KiB in normal runs).
SMALL_MIB=8
SMALL_KIB=$((SMALL_MIB * 1024))
# Longest allowed pause between two consecutive records of one queue.
MAX_PAUSE_MS=10000
# Upper bound on how old the first surviving record may be when retention is
# raised in step 3:
#   - RETENTION (122 s): age a mark must reach in State::age (trim_after_ms).
#   - MARK_EVERY = ceil(RETENTION / 16) = 8 s: minimum spacing between marks
#     in Settings::mark_every_ms = (trim_after_ms / 16).max(tick_interval_ms)
#     (= 7625 ms here).
#   - REPORT_PAUSE = 5 s: sequencer proposal cadence (Reports::PAUSE in
#     crates/autobus-node/src/trim.rs).
#   - TICK_SLACK = 3 s: up to three tick_interval_ms (1 s) quantizations
#     (previous mark since_ms, new mark since_ms, and expiry tick).
#   - SCRIPT_SLACK = 5 s: consensus apply, config set round-trip, and host
#     scheduling jitter under load.
MARK_EVERY=$(((RETENTION + 15) / 16))
REPORT_PAUSE=5
TICK_SLACK=3
SCRIPT_SLACK=5
MAX_AGE=$((RETENTION + MARK_EVERY + REPORT_PAUSE + TICK_SLACK + SCRIPT_SLACK))
# Upper bound on how many seconds of acknowledged records may legitimately sit
# on disk at one node at the same time:
#   - RETENTION (122 s): age a mark must reach before State::age trims it.
#   - PARTITION_SPAN (5 s): a partition file is unlinked only as a whole once
#     every record in it is below the trim floor, so its oldest record stays
#     up to one --partition-span past its newest record.
#   - MARK_EVERY (8 s): minimum spacing between release marks.
#   - REPORT_PAUSE (5 s): sequencer proposal cadence for Command::Released.
#   - TICK_SLACK (3 s): tick_interval_ms (1 s) and clock quantizations.
#   - DELETE_SLACK (5 s): registry apply, SetFloors, journal Entry::Dropped
#     sync, background unlink, partition rotation tick, and 1 s du polling.
DELETE_SLACK=5
SPACE_WINDOW=$((RETENTION + PARTITION_SPAN + MARK_EVERY + REPORT_PAUSE + TICK_SLACK + DELETE_SLACK))
# Per-record on-disk size bound for the 8000-byte payload lines: ~8007 B
# payload + canonical record/block framing + index entry + 4 KiB O_DIRECT
# block alignment (~8 KiB/record).
RECORD_DISK_BYTES=8192
PIDS=""
FOLLOWING=0
# Use block-buffered awk with per-line fflush() instead of `sed -u` (which
# reads one byte per syscall and falls behind on a busy host). On mawk,
# `-W interactive` avoids input block holdback; gawk ignores or warns on it.
FOLLOW_AWK_OPTS=""
if awk -W version 2>&1 | grep -qi mawk; then
    FOLLOW_AWK_OPTS="-W interactive"
fi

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
    "$BIN" run --data "$DIR/n$1" \
        --partition-size "${PARTITION_SIZE_MIB}MiB" \
        --partition-span "${PARTITION_SPAN}s" \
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

# Fails immediately if any active follower exited on its own, reporting its
# exit code and stderr before cleanup deletes the working directory.
check_followers() {
    [ "$FOLLOWING" = 1 ] || return 0
    for cf_q in 1 2 3 4; do
        [ ! -f "$DIR/follow$cf_q.stopping" ] || continue
        if [ -f "$DIR/follow$cf_q.died" ]; then
            cf_code=$(cat "$DIR/follow$cf_q.died" 2> /dev/null || echo "?")
            cf_err=$(cat "$DIR/follow$cf_q.err" 2> /dev/null || true)
            fail "$(cat "$DIR/queue.$cf_q"): follower exited early (exit $cf_code): ${cf_err:-<no stderr>}"
        fi
        if [ -f "$DIR/follow$cf_q.pid" ]; then
            cf_pid=$(cat "$DIR/follow$cf_q.pid" 2> /dev/null || true)
            if [ -n "$cf_pid" ] && ! kill -0 "$cf_pid" 2> /dev/null; then
                sleep 0.1
                cf_code=$(cat "$DIR/follow$cf_q.died" 2> /dev/null || echo "?")
                cf_err=$(cat "$DIR/follow$cf_q.err" 2> /dev/null || true)
                fail "$(cat "$DIR/queue.$cf_q"): follower exited early (exit $cf_code): ${cf_err:-<no stderr>}"
            fi
        fi
    done
}

# Waits up to $1 tenths of a second for the command that follows to succeed.
until_ok() {
    left=$1
    shift
    while ! "$@"; do
        check_followers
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

# Same as node_col, but fails the script if `node list` itself errors.
node_col_strict() {
    list_out=$(client 1 node list)
    printf '%s\n' "$list_out" \
        | awk -F '\t' -v n="$1" -v col="$2" 'NR > 1 && $1 == n { print $col }'
}

all_up() {
    [ "$("$BIN" --server "$(url 1)" node list 2> /dev/null \
        | awk -F '\t' 'NR > 1 && $4 == "yes"' | wc -l)" = "$1" ]
}

three_voters() {
    "$BIN" --server "$(url 3)" info 2> /dev/null | grep -Eq '^voter_replicas: +1,2,3$'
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

node_small() {
    kib=$(held "$1")
    [ -n "$kib" ] && [ "$kib" -lt "$SMALL_KIB" ]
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

# Block-buffered JSONL filter extracting "<record_num> <timestamp>" per line.
run_follow_filter() {
    # shellcheck disable=SC2086
    awk $FOLLOW_AWK_OPTS -F '"' '{
        at = ""
        n[1] = ""
        for (i = 2; i < NF; i += 2) {
            if ($i == "timestamp") at = $(i + 2)
            if ($i == "data") { split($(i + 2), n, " "); break }
        }
        if (n[1] != "" && at != "") {
            print n[1], at
            fflush()
        }
    }'
}

# Reads queue $1 behind its first record as it grows, through node $2, and
# notes the number and the time of each record; fails immediately on any gap.
follow() {
    fq=$1
    fnode=$2
    (
        code=0
        as_pid "$DIR/follow$fq.pid" "$BIN" --server "$(url "$fnode")" \
            read "$(cat "$DIR/queue.$fq")" --after "$(cat "$DIR/first.$fq")" \
            --follow --fail-on-gap --format jsonl \
            2> "$DIR/follow$fq.err" || code=$?
        if [ ! -f "$DIR/follow$fq.stopping" ]; then
            printf '%d\n' "$code" > "$DIR/follow$fq.died"
        fi
    ) | run_follow_filter > "$DIR/seen.$fq"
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
    : > "$DIR/acked.$n"
    : > "$DIR/seen.$n"
    follow "$n" $((n % 3 + 1)) &
    publish "$n" &
    eval "PUB$n=$!"
    echo 0 > "$DIR/most.$n"
    echo "0 0" > "$DIR/lag.$n"
done
FOLLOWING=1
# Looks at space, fullness, and follower lag of every node until told to stop.
(
    while [ ! -f "$DIR/stop" ]; do
        for n in 1 2 3 4; do
            now=$(held "$n")
            [ "${now:-0}" -le "$(cat "$DIR/most.$n")" ] || echo "$now" > "$DIR/most.$n"
        done
        now_s=$(date -u +%s)
        for q in 1 2 3 4; do
            acked_n=$(wc -l < "$DIR/acked.$q" 2> /dev/null || echo 0)
            seen_n=$(wc -l < "$DIR/seen.$q" 2> /dev/null || echo 0)
            lag_n=$((acked_n - seen_n))
            [ "$lag_n" -gt 0 ] || lag_n=0
            last_ts=$(tail -n 1 "$DIR/seen.$q" 2> /dev/null | cut -d ' ' -f 2)
            lag_s=0
            if [ -n "$last_ts" ]; then
                rec_s=$(date -u -d "${last_ts%.*}Z" +%s 2> /dev/null || echo "$now_s")
                lag_s=$((now_s - rec_s))
                [ "$lag_s" -gt 0 ] || lag_s=0
            fi
            prev_lag=$(cat "$DIR/lag.$q")
            prev_n=$(printf '%s\n' "$prev_lag" | cut -d ' ' -f 1)
            prev_s=$(printf '%s\n' "$prev_lag" | cut -d ' ' -f 2)
            [ "$lag_n" -gt "$prev_n" ] && prev_n=$lag_n
            [ "$lag_s" -gt "$prev_s" ] && prev_s=$lag_s
            printf '%d %d\n' "$prev_n" "$prev_s" > "$DIR/lag.$q"
        done
        if "$BIN" --server "$(url 1)" node list > "$DIR/watch.list" 2> "$DIR/watch.tmp"; then
            awk -F '\t' 'NR > 1 && $13 == "yes"' "$DIR/watch.list" >> "$DIR/full"
        else
            printf 'node list failed (exit %d): %s\n' "$?" "$(cat "$DIR/watch.tmp")" \
                >> "$DIR/watch.err"
        fi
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
for n in 1 2 3; do
    oldest_file "$n" > "$DIR/step1_oldest.$n"
done
echo "   every node has deleted a file after $(($(date +%s) - began)) s"

echo "== 2. drain node 4 and remove it once its copies are trimmed"
began=$(date +%s)
client 1 node drain 4 > /dev/null
until_ok 300 has_left || fail "node 4 still takes part in $(node_col 4 14) shards"
until_ok 1500 copies_gone || fail "node 4 still holds copies: $(cat "$DIR/remove.err")"
until_ok 300 node_small 4 \
    || fail "node 4 still holds $(held 4) KiB after its copies trimmed (limit ${SMALL_KIB} KiB)"
client 1 --timeout 30s node remove 4 > /dev/null
[ "$(node_col_strict 4 3)" = removed ] || fail "node 4 state is $(node_col_strict 4 3)"
[ "$(node_col_strict 4 4)" = no ] || fail "node 4 up column is $(node_col_strict 4 4)"
pid4=$(cat "$DIR/pid4")
node4_exited() {
    ! kill -0 "$pid4" 2> /dev/null
}
until_ok 200 node4_exited || fail "removed node 4 (pid $pid4) did not exit within 20 s"
code4=0
{ wait "$pid4" || code4=$?; } 2> /dev/null
rm -f "$DIR/pid4"
[ "$code4" -ne 0 ] || fail "removed node 4 exited with 0, expected non-zero"
grep -q "an operator removed this node from the cluster" "$DIR/run4.log" \
    || fail "removed node 4 log did not explain removal"
node_small 4 || fail "removed node 4 holds $(held 4) KiB (limit ${SMALL_KIB} KiB)"
echo "   drained, trimmed ($(held 4) KiB left), removed and exited (code $code4) in $(($(date +%s) - began)) s"
for _ in $(seq 1 "$WITH_THREE"); do
    check_followers
    sleep 1
done
check_followers

echo "== 3. every node has the same, and nothing went too early or too late"
# Formats UTC RFC 3339 timestamp $1 seconds ago to milliseconds by trimming %N
# (avoiding %3N, which drops leading zeros in some date implementations).
# Falls back to $2 (.000Z or .999Z on the safe side) if %N is unavailable.
utc_ts_ago() {
    secs=$1
    fallback_frac=$2
    raw=$(date -u -d "$secs seconds ago" +%Y-%m-%dT%H:%M:%S.%N 2> /dev/null || true)
    case "$raw" in
        *.*[!0-9]* | "")
            echo "$(date -u -d "$secs seconds ago" +%Y-%m-%dT%H:%M:%S)${fallback_frac}"
            ;;
        *.*)
            frac=${raw#*.}
            if [ "${#frac}" -eq 9 ]; then
                echo "${raw%??????}Z"
            else
                echo "$(date -u -d "$secs seconds ago" +%Y-%m-%dT%H:%M:%S)${fallback_frac}"
            fi
            ;;
        *)
            echo "$(date -u -d "$secs seconds ago" +%Y-%m-%dT%H:%M:%S)${fallback_frac}"
            ;;
    esac
}

# Capture the late-trim cutoff BEFORE raising retention: anything older than
# MAX_AGE s before config set was already past retention + 1/16 + cadence +
# ticks + script slack, so it must already be gone. Capture the early-trim
# cutoff AFTER config set returns: anything younger than RETENTION s then was
# strictly younger than retention when config set applied, so it must remain.
oldest_due=$(utc_ts_ago "$MAX_AGE" ".000Z")
# No more is trimmed while it is read.
client 1 config set --retention 1h > /dev/null
due=$(utc_ts_ago "$RETENTION" ".999Z")
: > "$DIR/stop"
for n in 1 2 3 4; do
    eval "pid=\$PUB$n"
    wait "$pid" || fail "publisher $n: $(cat "$DIR/pub$n.err")"
done
wait "$WATCH" || true
[ ! -s "$DIR/watch.err" ] || fail "watch failed: $(head -n 1 "$DIR/watch.err")"
[ ! -s "$DIR/full" ] || fail "a node was full: $(head -n 1 "$DIR/full")"
for n in 1 2 3; do
    now_oldest=$(oldest_file "$n")
    prev_oldest=$(cat "$DIR/step1_oldest.$n")
    [ "${now_oldest:-0}" -gt "$prev_oldest" ] \
        || fail "node $n stopped deleting files (oldest still ${now_oldest:-none}, was $prev_oldest)"
done
sent=0
for q in 1 2 3 4; do
    queue=$(cat "$DIR/queue.$q")
    count=$(wc -l < "$DIR/acked.$q")
    [ "$count" -gt 0 ] || fail "$queue: zero acknowledged records"
    sent=$((sent + count))
    has_seen() {
        [ "$(wc -l < "$DIR/seen.$q")" -ge "$count" ]
    }
    until_ok 300 has_seen || fail "$queue: the reader is behind: $(tail -n 1 "$DIR/seen.$q")"
    check_followers
    fpid=$(cat "$DIR/follow$q.pid")
    kill -0 "$fpid" 2> /dev/null \
        || fail "$queue: follower exited early: $(cat "$DIR/follow$q.err")"
    [ ! -s "$DIR/follow$q.err" ] \
        || fail "$queue: follower wrote stderr: $(cat "$DIR/follow$q.err")"
    : > "$DIR/follow$q.stopping"
    kill -TERM "$fpid" 2> /dev/null || true
    cut -d ' ' -f 1 "$DIR/seen.$q" > "$DIR/numbers"
    seq 1 "$count" | cmp -s - "$DIR/numbers" \
        || fail "$queue: the reader that kept up has not seen every record once"
    # The first record that was too young to go when retention was raised.
    young=$(awk -v due="$due" '$2 > due { print $1; exit }' "$DIR/seen.$q")
    [ -n "$young" ] || fail "$queue: no record younger than $due in seen.$q"
    # The last record old enough that it must already have been trimmed.
    stale=$(awk -v cut="$oldest_due" '$2 < cut { last = $1 } END { print last }' "$DIR/seen.$q")
    [ -n "$stale" ] || fail "$queue: no record older than $oldest_due in seen.$q"
    for n in 1 2 3; do
        "$BIN" --server "$(url "$n")" read "$queue" --fail-on-gap --format raw \
            > "$DIR/raw.$q.$n" 2> "$DIR/read.err" \
            || fail "read $queue at node $n (exit $?): $(cat "$DIR/read.err")"
        [ ! -s "$DIR/read.err" ] \
            || fail "read $queue at node $n wrote stderr: $(cat "$DIR/read.err")"
        first=$(head -n 1 "$DIR/raw.$q.$n" | cut -d ' ' -f 1)
        [ -n "$first" ] || fail "$queue at node $n: read returned empty"
        first_ts=$(awk -v r="$first" '$1 == r { print $2; exit }' "$DIR/seen.$q")
        [ -n "$first_ts" ] || fail "$queue at node $n: record $first missing from seen.$q"
        [ "$first" -gt 1 ] || fail "$queue at node $n: nothing is trimmed"
        [ "$first" -le "$young" ] \
            || fail "$queue at node $n begins at $first ($first_ts), and $young was too young to go at $due"
        [ "$first" -gt "$stale" ] \
            || fail "$queue at node $n still holds $first ($first_ts), older than max age ${MAX_AGE} s ($oldest_due, through record $stale)"
        if [ "$n" = 1 ]; then
            awk -v first="$first" -v last="$count" 'BEGIN {
                pad = sprintf("%8000s", ""); gsub(/ /, "x", pad)
                for (i = first; i <= last; i++) print i " " pad
            }' | cmp -s - "$DIR/raw.$q.1" \
                || fail "$queue at node 1: records or payloads do not match $first..$count"
        else
            cmp -s "$DIR/raw.$q.1" "$DIR/raw.$q.$n" \
                || fail "$queue: node $n records or payloads differ from node 1"
        fi
        # An old cursor gets a trimmed gap and resumes cleanly at record $first.
        "$BIN" --server "$(url "$n")" read "$queue" --after "$(cat "$DIR/first.$q")" \
            --limit 1 --format jsonl > "$DIR/gap.out" 2> "$DIR/gap.err" \
            || fail "$queue at node $n: old-cursor read failed (exit $?): $(cat "$DIR/gap.err")"
        [ ! -s "$DIR/gap.err" ] \
            || fail "$queue at node $n: old-cursor read wrote stderr: $(cat "$DIR/gap.err")"
        [ "$(wc -l < "$DIR/gap.out")" -eq 2 ] \
            || fail "$queue at node $n: expected gap + 1 record, got: $(cat "$DIR/gap.out")"
        gap_line=$(head -n 1 "$DIR/gap.out")
        if ! printf '%s\n' "$gap_line" | grep -q '"type":"gap"' \
            || ! printf '%s\n' "$gap_line" | grep -q '"gap":"trimmed"'; then
            fail "$queue at node $n: old cursor did not get trimmed gap: $gap_line"
        fi
        gap_after=$(printf '%s\n' "$gap_line" | sed -n 's/.*"next_after":"\([^"]*\)".*/\1/p')
        [ -n "$gap_after" ] \
            || fail "$queue at node $n: missing next_after in gap: $gap_line"
        "$BIN" --server "$(url "$n")" read "$queue" --after "$gap_after" \
            --limit 1 --fail-on-gap --format raw > "$DIR/after_gap.out" 2> "$DIR/after_gap.err" \
            || fail "$queue at node $n: read after gap failed (exit $?): $(cat "$DIR/after_gap.err")"
        [ ! -s "$DIR/after_gap.err" ] \
            || fail "$queue at node $n: read after gap wrote stderr: $(cat "$DIR/after_gap.err")"
        awk 'NR == 1 { printf "%s", $0; exit }' "$DIR/raw.$q.$n" | cmp -s - "$DIR/after_gap.out" \
            || fail "$queue at node $n: read after gap did not resume at record $first"
    done
    rm -f "$DIR/raw.$q".*
    echo "   $queue: $count records written, $first ($first_ts) through $count match on nodes 1..3 (bounds: stale=$stale < first=$first <= young=$young)"
done

echo "== 4. with nothing new, everything goes"
client 1 config set --retention "${RETENTION}s" --force > /dev/null
is_empty() {
    for n in 1 2 3; do
        for q in 1 2 3 4; do
            "$BIN" --server "$(url "$n")" read "$(cat "$DIR/queue.$q")" \
                --fail-on-gap --format raw --limit 1 \
                > "$DIR/empty.out" 2> "$DIR/empty.err" || return 1
            if [ -s "$DIR/empty.out" ] || [ -s "$DIR/empty.err" ]; then
                return 1
            fi
        done
        "$BIN" --server "$(url "$n")" --json queue list \
            > "$DIR/qlist.out" 2> "$DIR/qlist.err" || return 1
        [ ! -s "$DIR/qlist.err" ] || return 1
        if ! grep -q '"queues":\[\]' "$DIR/qlist.out" \
            || ! grep -q '"uncounted":0' "$DIR/qlist.out"; then
            return 1
        fi
    done
}
until_ok 1500 is_empty \
    || fail "queues are not empty or queue list failed (empty.err=$(cat "$DIR/empty.err" 2> /dev/null), qlist=$(cat "$DIR/qlist.out" 2> /dev/null), qlist.err=$(cat "$DIR/qlist.err" 2> /dev/null))"
is_small() {
    for n in 1 2 3; do
        node_small "$n" || return 1
    done
}
until_ok 600 is_small \
    || fail "the nodes still hold $(held 1), $(held 2) and $(held 3) KiB (limit ${SMALL_KIB} KiB)"

echo "== metrics"
echo "   acknowledged: $sent records of 8 KB, $((sent * 8 / 1000)) MB on three nodes each"
for q in 1 2 3 4; do
    queue=$(cat "$DIR/queue.$q")
    pause=$(awk '{
        split(substr($2, 12, 12), at, ":")
        ms = (at[1] * 60 + at[2]) * 60000 + at[3] * 1000
        if (NR > 1) {
            delta = (ms >= last) ? (ms - last) : (ms + 86400000 - last)
            if (delta > most) { most = delta; number = $1 }
        }
        last = ms
    }
    END { printf "%d %d\n", most + 0, number + 0 }
    ' "$DIR/seen.$q")
    most_ms=$(printf '%s\n' "$pause" | cut -d ' ' -f 1)
    before_num=$(printf '%s\n' "$pause" | cut -d ' ' -f 2)
    lag_line=$(cat "$DIR/lag.$q")
    lag_recs=$(printf '%s\n' "$lag_line" | cut -d ' ' -f 1)
    lag_secs=$(printf '%s\n' "$lag_line" | cut -d ' ' -f 2)
    echo "   $queue: at most $most_ms ms between two records, before $before_num; follower at most $lag_recs records (${lag_secs} s) behind"
    [ "$most_ms" -le "$MAX_PAUSE_MS" ] \
        || fail "$queue: pause of $most_ms ms between two records before $before_num exceeded $MAX_PAUSE_MS ms"
done
# Peak number of acknowledged records across all four queues in any sliding
# stretch of SPACE_WINDOW seconds of this run, computed from the real
# sequencer timestamps recorded in seen.1..4.
peak_window_records=$(LC_ALL=C sort -k2,2 "$DIR"/seen.[1-4] | awk -v win_ms="$((SPACE_WINDOW * 1000))" '
function to_days(y, m, d) {
    if (m <= 2) { y -= 1; m += 9 } else { m -= 3 }
    return int(y * 365) + int(y / 4) - int(y / 100) + int(y / 400) + int((m * 153 + 2) / 5) + d
}
function parse_ms(ts,   days, H, M, S, ms) {
    days = to_days(substr(ts, 1, 4) + 0, substr(ts, 6, 2) + 0, substr(ts, 9, 2) + 0)
    if (!has_base) { base_days = days; has_base = 1 }
    H = substr(ts, 12, 2) + 0
    M = substr(ts, 15, 2) + 0
    S = substr(ts, 18, 2) + 0
    ms = substr(ts, 21, 3) + 0
    return ((((days - base_days) * 24 + H) * 60 + M) * 60 + S) * 1000 + ms
}
{
    t = parse_ms($2)
    ts[NR] = t
    if (NR == 1) head = 1
    while (head <= NR && t - ts[head] > win_ms) {
        delete ts[head]
        head++
    }
    count = NR - head + 1
    if (count > best) best = count
}
END { print best + 0 }
')
[ "$peak_window_records" -gt 0 ] || fail "zero records counted in ${SPACE_WINDOW}s sliding window"
# Bound on peak disk usage per surviving node (which holds all four shards
# after node 4 leaves):
#   - window_mib: peak acknowledged records in any SPACE_WINDOW-second stretch
#     of this run at RECORD_DISK_BYTES per record (ceil to MiB).
#   - PARTITION_SIZE_MIB (64 MiB): the one currently open partition file,
#     preallocated up to --partition-size via fallocate(FALLOC_FL_KEEP_SIZE)
#     until it closes and truncates at --partition-span.
#   - SMALL_MIB (8 MiB): registry log/snapshots, storage journal, and index
#     overhead (same bound enforced at rest in step 4).
window_mib=$(((peak_window_records * RECORD_DISK_BYTES + 1048575) / 1048576))
space_limit_mib=$((window_mib + PARTITION_SIZE_MIB + SMALL_MIB))
echo "   space limit: ${space_limit_mib} MiB (${peak_window_records} peak records in ${SPACE_WINDOW}s = ${window_mib} MiB + ${PARTITION_SIZE_MIB} MiB open file + ${SMALL_MIB} MiB metadata)"
for n in 1 2 3; do
    most=$(($(cat "$DIR/most.$n") / 1024))
    echo "   node $n: at most $most MiB held (limit ${space_limit_mib} MiB), $(held "$n") KiB at the end"
    [ "$most" -le "$space_limit_mib" ] \
        || fail "node $n held $most MiB, exceeding limit $space_limit_mib MiB (${peak_window_records} peak records in ${SPACE_WINDOW}s = ${window_mib} MiB + ${PARTITION_SIZE_MIB} MiB open file + ${SMALL_MIB} MiB metadata)"
done
echo "   node 4 (removed): at most $(($(cat "$DIR/most.4") / 1024)) MiB held, $(held 4) KiB at the end"
echo "e2e-retention: ok"
