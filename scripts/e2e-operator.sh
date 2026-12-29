#!/bin/sh
# End-to-end check of operator commands against four real nodes at three
# replicas per epoch while continuous publishers write through every node:
#   1. Drain a node that sequences at least one shard (--dry-run first, then
#      real): node list counts down to 0 shards to leave while the node stays
#      up and still serves reads and publishes; a second drain without --force
#      is refused.
#   2. Undrain it and run `shard rebalance` (--dry-run then real) while
#      publishers keep running: verify the rebalance finishes and moves shards
#      back onto the undrained node.
#   3. Settings: --max-planned-moves 0 pauses a drain (nothing moves); setting
#      it back lets the shards leave, then undrain that node.
#   4. Node weight and storage role: update node 4's weight (--dry-run then
#      real), take its storage role away so its storage replicas leave (and
#      confirm removing storage from a second node refuses without --force),
#      give storage back and rebalance so it takes replicas again, then restore
#      its weight.
#   5. Keys and join tokens: generate and add a client key, use it to publish
#      and read across nodes, revoke it and verify every node turns it away;
#      create and revoke a join token and verify nobody can join with it.
#   6. Voter demote and promote: demote a voter (node 1, first in leader order)
#      so info shows two voters, verify cluster continues and node 1 still
#      serves, promote it back to three voters, and check cluster cancel-voters
#      with no pending change refuses cleanly saying no voter change is pending.
#   7. Block and unblock both a non-voter (node 4, which cannot learn of its
#      block from the registry) and a voter holding shards: verify voter demote
#      reminder only on the voter, confirm each blocked node takes no clients
#      (HTTP 503) while publishers keep moving via failover, then unblock each
#      and confirm it rejoins and serves directly again.
#   8. Stop publishers, read back every acknowledged record from every node,
#      once and in order, with --fail-on-gap, and verify `queue info`,
#      `queue info --after`, and `queue list` across all 4 nodes (uncounted=0).
#   8b. Stop voter node 3, grant a new admin key with `local add-admin-key`,
#       start node 3, verify the new key lists keys and `key list` attributes
#       it to `node 3` (`by_node: 3`, no `by`), revoke it, restart node 3,
#       and confirm it stays revoked.
#   8c. Stop non-voter node 4, remove its registry directory, confirm `run`
#       refuses, run `local rebind-registry` through node 1 behind a drop-reply
#       listener so the cluster commits a new member ID while the command never
#       receives the answer (`node list` shows the new ID, `node.json` keeps
#       the old ID, and `rebind.json` stays on disk), repeat through node 2 and
#       confirm node 4 gets the exact same new ID with `rebind.json` removed,
#       start node 4 and boot it once more, confirm replaying the saved first
#       operation is refused and the member ID stays unchanged, confirm the
#       same on voter node 3 is refused with "demote it first", and rebalance
#       so rebound node 4 takes shards again.
#   9. Drain node 4, verify `node remove 4` refuses naming how many copies stay
#      and how long it still holds them, shorten retention (above the default
#      2-minute dedup window), remove node 4 once its copies trim, verify its
#      daemon exits on its own and logs why, start node 4 again and verify it
#      exits non-zero by itself with the same reason, then verify `queue info`,
#      `queue info --after`, and `queue list` across the 3 surviving nodes
#      (uncounted=0).
#  10. `local inspect`: verify a running node refuses inspection (with and
#      without --verify-crc), stop node 3 cleanly, and inspect it without
#      --verify-crc, with --verify-crc, and as JSON.
#
# Measures and prints:
#   - Longest publish acknowledgement wait by phase (and overall)
#   - Drain and rebalance durations
#   - Time until each blocked node refuses direct reads (must be <= 7 s)
#
# The data directories must be on a filesystem the store accepts, so they
# are created under target/ and not under /tmp.
set -eu

cd "$(dirname "$0")/.."
command -v python3 > /dev/null || {
    echo "e2e: skipped, nothing was checked: python3 is not installed"
    exit 0
}

BIN=${AUTOBUS_BIN:-}
if [ -z "$BIN" ]; then
    cargo build --locked -p autobus
    BIN=$PWD/target/debug/autobus
fi
DIR=$(mktemp -d "$PWD/target/e2e-ops.XXXXXX")
BASE=${AUTOBUS_E2E_PORT:-17510}
PIDS=""
PUB_PIDS=""
FEEDER_PIDS=""

cleanup() {
    : > "$DIR/stop_pubs" 2>/dev/null || true
    for pid in $FEEDER_PIDS $PUB_PIDS $PIDS; do
        kill -KILL "$pid" 2>/dev/null || true
    done
    for n in 1 2 3 4 rebind_proxy; do
        if [ -f "$DIR/pid$n" ]; then
            pid=$(cat "$DIR/pid$n" 2>/dev/null || true)
            [ -n "$pid" ] && kill -KILL "$pid" 2>/dev/null || true
        fi
    done
    wait 2>/dev/null || true
    if [ "${AUTOBUS_E2E_KEEP_LOGS:-0}" = "1" ]; then
        echo "e2e-operator: kept logs under $DIR" >&2
    else
        rm -rf "$DIR"
    fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

url() {
    echo "ws://127.0.0.1:$((BASE + $1))"
}

dump_cluster() {
    echo "--- info (node 1) ---" >&2
    "$BIN" --server "$(url 1)" info >&2 || true
    echo "--- node list (node 1) ---" >&2
    "$BIN" --server "$(url 1)" node list >&2 || true
    echo "--- shard list (node 1) ---" >&2
    "$BIN" --server "$(url 1)" shard list >&2 || true
    for s in 0 1 2 3; do
        echo "--- shard $s info (node 1) ---" >&2
        "$BIN" --server "$(url 1)" shard info "$s" >&2 || true
    done
    for n in 1 2 3 4; do
        [ -f "$DIR/lat.$n" ] && echo "--- lat.$n (tail 10) ---" >&2 && tail -n 10 "$DIR/lat.$n" >&2
        [ -f "$DIR/pub$n.err" ] && [ -s "$DIR/pub$n.err" ] && sed "s/^/pub $n err: /" "$DIR/pub$n.err" >&2
        [ -f "$DIR/run$n.log" ] && sed "s/^/node $n: /" "$DIR/run$n.log" >&2
    done
    [ -f "$DIR/run4-restart.log" ] && sed "s/^/node 4 (restart): /" "$DIR/run4-restart.log" >&2
    [ -f "$DIR/rebind-proxy.err" ] && [ -s "$DIR/rebind-proxy.err" ] && sed "s/^/rebind proxy err: /" "$DIR/rebind-proxy.err" >&2
}

fail() {
    echo "e2e-operator: FAILED: $1" >&2
    dump_cluster
    exit 1
}

expect() {
    [ "$1" = "$2" ] || fail "$3: expected '$2', got '$1'"
}

client() {
    node=$1
    shift
    "$BIN" --server "$(url "$node")" "$@" 2> "$DIR/client.err" \
        || fail "autobus $* at node $node: exit $?: $(cat "$DIR/client.err")"
}

# Column $3 of node $2 in `node list` as shown by node $1:
#   3=STATE 4=UP 5=VOTER 6=ROLES 7=WEIGHT 13=FULL 14=TO_LEAVE
node_col() {
    "$BIN" --server "$(url "$1")" node list 2> /dev/null \
        | awk -F '\t' -v n="$2" -v col="$3" 'NR > 1 && $1 == n { print $col }'
}

# Counts how many open epochs across shards 0..3 currently assign node $2
# as a storage replica (excluding sequencer-only assignments).
open_replica_shards_on_node() {
    qnode=$1
    target=$2
    count=0
    for s in 0 1 2 3; do
        line=$("$BIN" --server "$(url "$qnode")" shard info "$s" 2> /dev/null \
            | grep 'phase=open ' | tail -n 1 || true)
        if printf '%s\n' "$line" | grep -qE "replicas=\[[^]]*:${target}:"; then
            count=$((count + 1))
        fi
    done
    echo "$count"
}

# Waits until `info` at node $1 reports the rebalance started at slot $2 as
# finished (checked=4/4) and all 4 shards are open with 0 unresolved epochs.
wait_rebalance_finished() {
    wr_node=$1
    wr_slot=$2
    for _ in $(seq 1 600); do
        if "$BIN" --server "$(url "$wr_node")" info 2> /dev/null \
            | grep -q "rebalance: finished (started_slot=${wr_slot}, checked=4/4)"; then
            shards_open "$wr_node"
            return 0
        fi
        sleep 0.05
    done
    fail "rebalance started_slot=$wr_slot did not finish: $("$BIN" --server "$(url "$wr_node")" info 2>&1)"
}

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

stop() {
    pid=$(cat "$DIR/pid$1")
    kill "-$2" "$pid"
    code=0
    { wait "$pid" || code=$?; } 2> /dev/null
    rm -f "$DIR/pid$1"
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

nodes_up() {
    for _ in $(seq 1 300); do
        up=$("$BIN" --server "$(url "$1")" node list 2> /dev/null \
            | awk -F '\t' 'NR > 1 && $4 == "yes"' | wc -l)
        [ "$up" = "$2" ] && return 0
        sleep 0.1
    done
    fail "node $1 does not see $2 nodes up: $("$BIN" --server "$(url "$1")" node list 2>&1)"
}

shards_open() {
    for _ in $(seq 1 600); do
        open=$("$BIN" --server "$(url "$1")" shard list 2> /dev/null \
            | awk -F '\t' 'NR > 1 && $3 == "open" && $4 == "0"' | wc -l)
        [ "$open" = 4 ] && return 0
        sleep 0.1
    done
    fail "shards did not open: $("$BIN" --server "$(url "$1")" shard list 2>&1)"
}

wait_voters() {
    node=$1
    want=$2
    for _ in $(seq 1 400); do
        got=$("$BIN" --server "$(url "$node")" info 2> /dev/null | awk '$1 == "voter_replicas:" { print $2 }')
        [ "$got" = "$want" ] && return 0
        sleep 0.1
    done
    fail "voters at node $node stayed '$got', expected '$want': $("$BIN" --server "$(url "$node")" info 2>&1)"
}

# Counts how many open epochs across shards 0..3 currently assign node $2
# (as sequencer or replica).
open_shards_on_node() {
    qnode=$1
    target=$2
    count=0
    for s in 0 1 2 3; do
        line=$("$BIN" --server "$(url "$qnode")" shard info "$s" 2> /dev/null \
            | grep 'phase=open ' | tail -n 1 || true)
        if printf '%s\n' "$line" | grep -qE "(seq=[^ ]*:${target}:|replicas=\[[^]]*:${target}:)"; then
            count=$((count + 1))
        fi
    done
    echo "$count"
}

# Prints one of Q0..Q3 whose open epoch currently assigns node $2, so a
# blocked-node read probe tests a shard that node holds locally.
held_queue_for_node() {
    hq_qnode=$1
    hq_target=$2
    for s in 0 1 2 3; do
        line=$("$BIN" --server "$(url "$hq_qnode")" shard info "$s" 2> /dev/null \
            | grep 'phase=open ' | tail -n 1 || true)
        if printf '%s\n' "$line" | grep -qE "(seq=[^ ]*:${hq_target}:|replicas=\[[^]]*:${hq_target}:)"; then
            cat "$DIR/q.$s"
            return 0
        fi
    done
    cat "$DIR/q.1"
}

# Polls direct reads against blocked node $1 on queue $2 until refused with
# exit 3 (HTTP 503 / unavailable), failing if that takes longer than 7 s from
# $3 (nanoseconds). Prints elapsed milliseconds on stdout.
wait_blocked_read_refusal() {
    wbr_node=$1
    wbr_queue=$2
    wbr_since_ns=$3
    wbr_tag=$4
    while :; do
        wbr_code=0
        "$BIN" --server "$(url "$wbr_node")" --timeout 500ms read "$wbr_queue" --limit 1 \
            > "$DIR/${wbr_tag}-read.out" 2> "$DIR/${wbr_tag}-read.err" || wbr_code=$?
        wbr_ms=$((($(date +%s%N) - wbr_since_ns) / 1000000))
        if [ "$wbr_code" -eq 3 ]; then
            if [ "$wbr_ms" -gt 7000 ]; then
                fail "blocked node $wbr_node took ${wbr_ms}ms (> 7000ms) to refuse read"
            fi
            echo "$wbr_ms"
            return 0
        fi
        if [ "$wbr_code" -ne 0 ]; then
            fail "blocked node $wbr_node read exited $wbr_code (expected 0 then 3): $(cat "$DIR/${wbr_tag}-read.err")"
        fi
        if [ "$wbr_ms" -gt 7000 ]; then
            fail "blocked node $wbr_node still answered read after ${wbr_ms}ms (> 7000ms)"
        fi
        sleep 0.1
    done
}

# Verifies `queue info`, `queue info --after <mid>`, and `queue list` from every
# node in $2 (space-separated node IDs) against the four publisher queues
# Q0..Q3. When $3 is "exact", every queue must match $DIR/acked.$s verbatim
# (--fail-on-gap); when $3 is "live", reads each queue with --skip-gap --json
# to obtain exact surviving count, first, last, and middle cursor (requiring at
# least $4 records per queue). In every case `uncounted` must be 0 at every node
# and every queue must appear once in `queue list` at every node.
verify_queues() {
    vq_tag=$1
    vq_nodes=$2
    vq_mode=$3
    vq_min=${4:-1}

    vq_ref=$(printf '%s\n' "$vq_nodes" | awk '{ print $1 }')
    for s in 0 1 2 3; do
        q=$(cat "$DIR/q.$s")
        if [ "$vq_mode" = "exact" ]; then
            "$BIN" --server "$(url "$vq_ref")" --json read "$q" --fail-on-gap \
                > "$DIR/vq.${vq_tag}.read.$s.jsonl" 2> "$DIR/vq.err" \
                || fail "verify_queues ($vq_tag): read $q failed: $(cat "$DIR/vq.err")"
        else
            "$BIN" --server "$(url "$vq_ref")" --json read "$q" --skip-gap \
                > "$DIR/vq.${vq_tag}.read.$s.jsonl" 2> "$DIR/vq.err" \
                || fail "verify_queues ($vq_tag): read --skip-gap $q failed: $(cat "$DIR/vq.err")"
        fi
        grep '"type":"record"' "$DIR/vq.${vq_tag}.read.$s.jsonl" \
            > "$DIR/vq.${vq_tag}.recs.$s.jsonl" || true
        cnt=$(wc -l < "$DIR/vq.${vq_tag}.recs.$s.jsonl" | tr -d ' ')
        if [ "$vq_mode" = "exact" ]; then
            acked_cnt=$(wc -l < "$DIR/acked.$s" | tr -d ' ')
            expect "$cnt" "$acked_cnt" "verify_queues ($vq_tag) read count for $q"
        fi
        [ "$cnt" -ge "$vq_min" ] \
            || fail "verify_queues ($vq_tag): $q has $cnt records (expected >= $vq_min)"
        first_cur=$(head -n 1 "$DIR/vq.${vq_tag}.recs.$s.jsonl" \
            | sed -n 's/.*"cursor":"\([^"]*\)".*/\1/p')
        last_cur=$(tail -n 1 "$DIR/vq.${vq_tag}.recs.$s.jsonl" \
            | sed -n 's/.*"cursor":"\([^"]*\)".*/\1/p')
        mid_idx=$((cnt / 2))
        [ "$mid_idx" -ge 1 ] || mid_idx=1
        mid_cur=$(sed -n "${mid_idx}p" "$DIR/vq.${vq_tag}.recs.$s.jsonl" \
            | sed -n 's/.*"cursor":"\([^"]*\)".*/\1/p')
        rest_cnt=$((cnt - mid_idx))
        [ -n "$first_cur" ] && [ -n "$last_cur" ] && [ -n "$mid_cur" ] \
            || fail "verify_queues ($vq_tag): failed to parse cursors for $q"

        printf '%s\t%s\t%s\t%s\n' "$q" "$first_cur" "$last_cur" "$cnt" \
            > "$DIR/vq.${vq_tag}.expect.$s"

        for n in $vq_nodes; do
            "$BIN" --server "$(url "$n")" queue info "$q" \
                > "$DIR/vq.info.out" 2> "$DIR/vq.info.err" \
                || fail "verify_queues ($vq_tag): queue info $q at node $n failed: $(cat "$DIR/vq.info.err")"
            [ ! -s "$DIR/vq.info.err" ] \
                || fail "verify_queues ($vq_tag): unexpected stderr on queue info $q at node $n: $(cat "$DIR/vq.info.err")"
            expect "$(awk '$1 == "queue:" { print $2 }' "$DIR/vq.info.out")" "$q" \
                "queue info name ($vq_tag, n$n)"
            expect "$(awk '$1 == "first:" { print $2 }' "$DIR/vq.info.out")" "$first_cur" \
                "queue info first ($vq_tag, $q, n$n)"
            expect "$(awk '$1 == "last:" { print $2 }' "$DIR/vq.info.out")" "$last_cur" \
                "queue info last ($vq_tag, $q, n$n)"
            expect "$(awk '$1 == "records:" { print $2 }' "$DIR/vq.info.out")" "$cnt" \
                "queue info records ($vq_tag, $q, n$n)"
            expect "$(awk '$1 == "uncounted:" { print $2 }' "$DIR/vq.info.out")" "0" \
                "queue info uncounted ($vq_tag, $q, n$n)"

            "$BIN" --server "$(url "$n")" queue info "$q" --after "$mid_cur" \
                > "$DIR/vq.after.out" 2> "$DIR/vq.after.err" \
                || fail "verify_queues ($vq_tag): queue info --after $q at node $n failed: $(cat "$DIR/vq.after.err")"
            [ ! -s "$DIR/vq.after.err" ] \
                || fail "verify_queues ($vq_tag): unexpected stderr on queue info --after $q at node $n: $(cat "$DIR/vq.after.err")"
            expect "$(awk '$1 == "first:" { print $2 }' "$DIR/vq.after.out")" "$first_cur" \
                "queue info --after first ($vq_tag, $q, n$n)"
            expect "$(awk '$1 == "last:" { print $2 }' "$DIR/vq.after.out")" "$last_cur" \
                "queue info --after last ($vq_tag, $q, n$n)"
            expect "$(awk '$1 == "records:" { print $2 }' "$DIR/vq.after.out")" "$rest_cnt" \
                "queue info --after records ($vq_tag, $q, n$n)"
            expect "$(awk '$1 == "after:" { print $2 }' "$DIR/vq.after.out")" "$mid_cur" \
                "queue info --after echo ($vq_tag, $q, n$n)"
            expect "$(awk '$1 == "uncounted:" { print $2 }' "$DIR/vq.after.out")" "0" \
                "queue info --after uncounted ($vq_tag, $q, n$n)"
        done
    done

    for n in $vq_nodes; do
        "$BIN" --server "$(url "$n")" queue list \
            > "$DIR/vq.list.out" 2> "$DIR/vq.list.err" \
            || fail "verify_queues ($vq_tag): queue list at node $n failed: $(cat "$DIR/vq.list.err")"
        [ ! -s "$DIR/vq.list.err" ] \
            || fail "verify_queues ($vq_tag): unexpected stderr on queue list at node $n: $(cat "$DIR/vq.list.err")"
        expect "$(head -n 1 "$DIR/vq.list.out")" "$(printf 'QUEUE\tFIRST\tLAST\tRECORDS')" \
            "queue list heading ($vq_tag, n$n)"
        dup_cnt=$(awk -F '\t' 'NR > 1 { seen[$1]++; if (seen[$1] > 1) dups++ } END { print dups + 0 }' "$DIR/vq.list.out")
        expect "$dup_cnt" "0" "duplicate queue names in queue list ($vq_tag, n$n)"

        "$BIN" --server "$(url "$n")" --json queue list \
            > "$DIR/vq.list.json" 2> "$DIR/vq.list.json.err" \
            || fail "verify_queues ($vq_tag): queue list --json at node $n failed: $(cat "$DIR/vq.list.json.err")"
        grep -q '"uncounted":0' "$DIR/vq.list.json" \
            || fail "verify_queues ($vq_tag): queue list --json at node $n had non-zero uncounted: $(cat "$DIR/vq.list.json")"

        for s in 0 1 2 3; do
            want_line=$(cat "$DIR/vq.${vq_tag}.expect.$s")
            q=$(cat "$DIR/q.$s")
            matches=$(awk -F '\t' -v q="$q" 'NR > 1 && $1 == q { c++ } END { print c + 0 }' "$DIR/vq.list.out")
            expect "$matches" "1" "queue $q occurrences in queue list ($vq_tag, n$n)"
            got_line=$(awk -F '\t' -v q="$q" 'NR > 1 && $1 == q { print $0 }' "$DIR/vq.list.out")
            expect "$got_line" "$want_line" "queue list row for $q ($vq_tag, n$n)"
        done
    done
}

set_phase() {
    printf '%s\n' "$1" > "$DIR/phase.tmp"
    mv -f "$DIR/phase.tmp" "$DIR/phase"
}

# Starts a persistent `autobus pub --lines --json` worker attached to node $1
# writing to queue $2 (which hashes to shard $3). Each line waits for its JSON
# ack before sending the next, recording:
#   - exact acked payload in $DIR/acked.$3
#   - latency sample "<wait_ms> <phase> <node> <shard>" in $DIR/lat.$1
start_publisher() {
    pnode=$1
    pqueue=$2
    pshard=$3
    mkfifo "$DIR/in.$pnode" "$DIR/out.$pnode"
    "$BIN" -v --server "$(url "$pnode")" pub "$pqueue" --lines --json --retry-timeout 30s \
        < "$DIR/in.$pnode" > "$DIR/out.$pnode" 2> "$DIR/pub$pnode.err" &
    pub_pid=$!
    PUB_PIDS="$PUB_PIDS $pub_pid"
    echo "$pub_pid" > "$DIR/pubpid.$pnode"

    (
        exec 3> "$DIR/in.$pnode"
        exec 4< "$DIR/out.$pnode"
        seq_no=0
        while [ ! -f "$DIR/stop_pubs" ]; do
            seq_no=$((seq_no + 1))
            payload="n${pnode}-s${pshard}-m${seq_no}"
            ph=$(cat "$DIR/phase" 2>/dev/null || echo "steady")
            t0=$(date +%s%N)
            printf '%s\n' "$payload" >&3 || break
            if ! IFS= read -r _ <&4; then
                echo "publisher $pnode EOF waiting for ack of $payload" > "$DIR/pub$pnode.fail"
                break
            fi
            t1=$(date +%s%N)
            wait_ms=$(((t1 - t0) / 1000000))
            ph_after=$(cat "$DIR/phase" 2>/dev/null || echo "steady")
            # Keep the full phase name, preferring a move phase if overlapped.
            case "$ph" in
                move:*) sample_ph="$ph" ;;
                *)
                    case "$ph_after" in
                        move:*) sample_ph="$ph_after" ;;
                        *)
                            if [ "$ph" != "steady" ]; then
                                sample_ph="$ph"
                            else
                                sample_ph="$ph_after"
                            fi
                            ;;
                    esac
                    ;;
            esac
            printf '%s\n' "$payload" >> "$DIR/acked.$pshard"
            printf '%s %s %s %s %s\n' "$wait_ms" "$sample_ph" "$pnode" "$pshard" "$payload" >> "$DIR/lat.$pnode"
            sleep 0.02
        done
        exec 3>&-
        exec 4<&-
    ) &
    feeder_pid=$!
    FEEDER_PIDS="$FEEDER_PIDS $feeder_pid"
    echo "$feeder_pid" > "$DIR/feederpid.$pnode"
}

stop_publishers() {
    : > "$DIR/stop_pubs"
    for n in 1 2 3 4; do
        fpid=$(cat "$DIR/feederpid.$n")
        wait "$fpid" || fail "feeder $n exited non-zero"
        ppid=$(cat "$DIR/pubpid.$n")
        wait "$ppid" || fail "publisher $n exited non-zero: $(cat "$DIR/pub$n.err")"
        if [ -f "$DIR/pub$n.fail" ]; then
            fail "publisher $n failed: $(cat "$DIR/pub$n.fail"); stderr: $(cat "$DIR/pub$n.err")"
        fi
    done
}

# Ensures every background publisher is still alive and making progress.
check_publishers_alive() {
    for n in 1 2 3 4; do
        ppid=$(cat "$DIR/pubpid.$n")
        kill -0 "$ppid" 2>/dev/null || fail "publisher $n died early: $(cat "$DIR/pub$n.err")"
        [ ! -f "$DIR/pub$n.fail" ] || fail "publisher $n failed: $(cat "$DIR/pub$n.fail")"
    done
}

# Waits until every background publisher observes at least one new ack.
wait_publishers_progress() {
    wp_tag=$1
    check_publishers_alive
    for n in 1 2 3 4; do
        wc -l < "$DIR/lat.$n" > "$DIR/before_${wp_tag}.$n"
    done
    for n in 1 2 3 4; do
        before_cnt=$(cat "$DIR/before_${wp_tag}.$n")
        progressed=""
        for _ in $(seq 1 100); do
            check_publishers_alive
            after_cnt=$(wc -l < "$DIR/lat.$n")
            if [ "$after_cnt" -gt "$before_cnt" ]; then
                progressed=yes
                break
            fi
            sleep 0.1
        done
        [ -n "$progressed" ] \
            || fail "publisher on node $n (shard $((n - 1))) made no progress for 10s ($wp_tag: $before_cnt -> $after_cnt)"
    done
    check_publishers_alive
}

# Checks that node $1 ITSELF serves a read on $2 and an ID-bearing publish on
# dedicated queue $3 (so ordering never races with a background publisher),
# without failing over to another node in INFO.connect_urls.
check_direct_node() {
    dnode=$1
    dreadq=$2
    dpubq=$3
    dtag=$4
    dport=$((BASE + dnode))
    dpayload="direct-${dtag}-n${dnode}"
    # A node that has just come back admits clients before all of its links stand.
    # A read that needs another node is told to try again until then.
    direct=""
    for _ in $(seq 1 50); do
        "$BIN" -v --server "$(url "$dnode")" read "$dreadq" --limit 1 --fail-on-gap \
            > /dev/null 2> "$DIR/direct.read.err" \
            || fail "direct read $dreadq at node $dnode ($dtag) failed: $(cat "$DIR/direct.read.err")"
        grep -q "ws://127.0.0.1:${dport}" "$DIR/direct.read.err" \
            || fail "direct read ($dtag) did not connect to node $dnode: $(cat "$DIR/direct.read.err")"
        if ! grep -q "retrying" "$DIR/direct.read.err"; then
            direct=yes
            break
        fi
        sleep 0.1
    done
    [ -n "$direct" ] \
        || fail "direct read ($dtag) at node $dnode still retries or fails over: $(cat "$DIR/direct.read.err")"
    "$BIN" -v --server "$(url "$dnode")" pub "$dpubq" "$dpayload" --id "$dpayload" --retry-timeout 15s \
        > /dev/null 2> "$DIR/direct.pub.err" \
        || fail "direct pub $dpubq at node $dnode ($dtag) failed: $(cat "$DIR/direct.pub.err")"
    grep -q "ws://127.0.0.1:${dport}" "$DIR/direct.pub.err" \
        || fail "direct pub ($dtag) did not connect to node $dnode: $(cat "$DIR/direct.pub.err")"
    printf '%s\t%s\n' "$dpubq" "$dpayload" >> "$DIR/direct.acked"
}

echo "== setup: four nodes at replication 3 (voters 1,2,3; node 4 joins after shards open)"
"$BIN" init --data "$DIR/n1" --advertise "$(url 1)" --admin-key-out "$DIR/admin.nk" \
    --listen "127.0.0.1:$((BASE + 1))" --shards 4 --replication 3 2> "$DIR/init.log" \
    || fail "init: $(cat "$DIR/init.log")"
export AUTOBUS_KEY="$DIR/admin.nk"
start 1
nodes_up 1 1

if [ -n "${AUTOBUS_E2E_DEDUP_WINDOW:-}" ]; then
    client 1 config set --dedup-window "$AUTOBUS_E2E_DEDUP_WINDOW" > /dev/null
    echo "   configured dedup-window=${AUTOBUS_E2E_DEDUP_WINDOW} (override)"
fi

(umask 077 && : > "$DIR/token")
"$BIN" --server "$(url 1)" token create --ttl 10m --uses 3 > "$DIR/token" 2> "$DIR/token.err" \
    || fail "token create: $(cat "$DIR/token.err")"
join 2 1 || fail "join 2: $(cat "$DIR/join2.log")"
start 2
join 3 1 || fail "join 3: $(cat "$DIR/join3.log")"
start 3
nodes_up 1 3

client 1 node promote 2 3 > /dev/null
wait_voters 3 "1,2,3"
shards_open 1

join 4 1 --roles storage,sequencer || fail "join 4: $(cat "$DIR/join4.log")"
start 4
nodes_up 1 4
nodes_up 4 4

# Discover one queue name per shard (0..3) so background publishers hit every
# shard AND arrive at every node (node 1->s0, node 2->s1, node 3->s2, node 4->s3).
for s in 0 1 2 3; do
    rm -f "$DIR/q.$s" "$DIR/acked.$s"
done
cand=0
found=0
while [ "$found" -lt 4 ]; do
    cand=$((cand + 1))
    qname="ops-q-$cand"
    info_json=$("$BIN" --server "$(url 1)" --json pub "$qname" "seed-$qname" --id "seed-$qname" 2> "$DIR/client.err") \
        || fail "seed pub $qname: $(cat "$DIR/client.err")"
    sh=$(printf '%s\n' "$info_json" | sed -n 's/.*"stream":"shard-\([0-9][0-9]*\)-[^"]*".*/\1/p')
    case "$sh" in
        0 | 1 | 2 | 3)
            if [ ! -f "$DIR/q.$sh" ]; then
                printf '%s\n' "$qname" > "$DIR/q.$sh"
                printf '%s\n' "seed-$qname" > "$DIR/acked.$sh"
                found=$((found + 1))
            fi
            ;;
    esac
done
Q0=$(cat "$DIR/q.0")
Q1=$(cat "$DIR/q.1")
Q2=$(cat "$DIR/q.2")
Q3=$(cat "$DIR/q.3")
echo "   queues mapped to shards 0..3: $Q0, $Q1, $Q2, $Q3"

# Pick a node among 1..3 that currently sequences at least one shard.
DRAIN_NODE=""
for s in 0 1 2 3; do
    seq_node=$("$BIN" --server "$(url 1)" shard list 2> /dev/null \
        | awk -F '\t' -v s="$s" 'NR > 1 && $1 == s { print $8 }' | cut -d: -f2)
    case "$seq_node" in
        1 | 2 | 3)
            DRAIN_NODE=$seq_node
            break
            ;;
    esac
done
[ -n "$DRAIN_NODE" ] || fail "could not find a sequencer node among 1..3"
OTHER_NODE=""
for n in 1 2 3; do
    if [ "$n" != "$DRAIN_NODE" ]; then
        OTHER_NODE=$n
        break
    fi
done
echo "   selected drain target: node $DRAIN_NODE (second drain target: node $OTHER_NODE)"

set_phase "steady"
start_publisher 1 "$Q0" 0
start_publisher 2 "$Q1" 1
start_publisher 3 "$Q2" 2
start_publisher 4 "$Q3" 3
sleep 0.3
check_publishers_alive

echo "== 1. drain node $DRAIN_NODE (--dry-run first, then real; second drain refused without --force)"
DRY_DRAIN=$(client "$OTHER_NODE" node drain "$DRAIN_NODE" --dry-run)
FIRST_LINE=$(printf '%s\n' "$DRY_DRAIN" | head -n 1)
expect "$FIRST_LINE" "dry run: nothing was changed" "node drain --dry-run first line"
expect "$(node_col "$OTHER_NODE" "$DRAIN_NODE" 3)" "active" "node $DRAIN_NODE state after --dry-run"
expect "$(node_col "$OTHER_NODE" "$DRAIN_NODE" 14)" "0" "node $DRAIN_NODE TO_LEAVE after --dry-run"

set_phase "move:drain1"
drain1_start=$(date +%s%N)
REAL_DRAIN=$(client "$OTHER_NODE" node drain "$DRAIN_NODE")
printf '%s\n' "$REAL_DRAIN" | grep -q "autobus node list" \
    || fail "node drain output missing progress hint: $REAL_DRAIN"
printf '%s\n' "$REAL_DRAIN" | sed 's/^/   /'

# Wait until node list counts down to 0 shards leaving and all shards are open.
seen_zero=""
for _ in $(seq 1 600); do
    st=$(node_col "$OTHER_NODE" "$DRAIN_NODE" 3)
    up=$(node_col "$OTHER_NODE" "$DRAIN_NODE" 4)
    left=$(node_col "$OTHER_NODE" "$DRAIN_NODE" 14)
    expect "$st" "draining" "node $DRAIN_NODE state while draining"
    expect "$up" "yes" "node $DRAIN_NODE stays up while draining"
    if [ "$left" = "0" ]; then
        seen_zero=yes
        break
    fi
    sleep 0.05
done
drain1_ms=$((($(date +%s%N) - drain1_start) / 1000000))
[ -n "$seen_zero" ] || fail "node $DRAIN_NODE did not reach 0 shards to leave within ${drain1_ms}ms"
shards_open "$OTHER_NODE"
set_phase "steady"
echo "   node $DRAIN_NODE drained to 0 shards in ${drain1_ms}ms"

# Wait for every publisher to observe at least one ack after the move settles
# (bounded so a stalled shard surfaces promptly), then confirm drained node
# holds 0 open shards, stays up, and serves direct reads and publishes itself.
expect "$(open_shards_on_node "$OTHER_NODE" "$DRAIN_NODE")" "0" "open shards on drained node $DRAIN_NODE"
expect "$(node_col "$OTHER_NODE" "$DRAIN_NODE" 4)" "yes" "drained node $DRAIN_NODE still up"
check_direct_node "$DRAIN_NODE" "$Q1" "ops-direct-drained" "drained"
check_publishers_alive
for n in 1 2 3 4; do
    wc -l < "$DIR/lat.$n" > "$DIR/before.$n"
done
for n in 1 2 3 4; do
    before_cnt=$(cat "$DIR/before.$n")
    progressed=""
    for _ in $(seq 1 100); do
        check_publishers_alive
        after_cnt=$(wc -l < "$DIR/lat.$n")
        if [ "$after_cnt" -gt "$before_cnt" ]; then
            progressed=yes
            break
        fi
        sleep 0.1
    done
    [ -n "$progressed" ] \
        || fail "publisher on node $n (shard $((n - 1))) made no progress for 10s after drain ($before_cnt -> $after_cnt)"
done
check_publishers_alive

# Draining a second node without --force must be refused (3 copies need 3 nodes).
code=0
"$BIN" --server "$(url "$OTHER_NODE")" node drain "$OTHER_NODE" \
    > "$DIR/drain2-refuse.out" 2> "$DIR/drain2-refuse.err" || code=$?
expect "$code" 1 "second drain without --force exit code (stderr: $(cat "$DIR/drain2-refuse.err"))"
grep -q -- "--force" "$DIR/drain2-refuse.err" \
    || fail "second drain refusal missing --force guidance: $(cat "$DIR/drain2-refuse.err")"
expect "$(node_col "$OTHER_NODE" "$OTHER_NODE" 3)" "active" "node $OTHER_NODE stayed active after refusal"
echo "   second drain (node $OTHER_NODE) refused without --force as expected"

echo "== 2. undrain node $DRAIN_NODE and rebalance with publishers running"
UNDRAIN_OUT=$(client "$OTHER_NODE" node undrain "$DRAIN_NODE")
expect "$(node_col "$OTHER_NODE" "$DRAIN_NODE" 3)" "active" "node $DRAIN_NODE state after undrain"
expect "$(open_shards_on_node "$OTHER_NODE" "$DRAIN_NODE")" "0" "node $DRAIN_NODE open shards before rebalance"
echo "   $UNDRAIN_OUT"

DRY_REBAL=$(client "$OTHER_NODE" shard rebalance --dry-run)
expect "$(printf '%s\n' "$DRY_REBAL" | head -n 1)" "dry run: nothing was changed" "shard rebalance --dry-run first line"
if client "$OTHER_NODE" info | grep -q "^rebalance:"; then
    fail "info unexpectedly reported a rebalance after --dry-run"
fi

set_phase "move:rebalance"
rebal1_start=$(date +%s%N)
REBAL1_OUT=$(client "$OTHER_NODE" shard rebalance)
echo "   $REBAL1_OUT"
REBAL1_SLOT=$(printf '%s\n' "$REBAL1_OUT" | sed -n 's/.*started_slot=\([0-9][0-9]*\).*/\1/p')
[ -n "$REBAL1_SLOT" ] || fail "shard rebalance output missing started_slot: $REBAL1_OUT"
wait_rebalance_finished "$OTHER_NODE" "$REBAL1_SLOT"
rebal1_ms=$((($(date +%s%N) - rebal1_start) / 1000000))
set_phase "steady"
REBAL1_SHARDS=$(open_shards_on_node "$OTHER_NODE" "$DRAIN_NODE")
[ "$REBAL1_SHARDS" -ge 1 ] \
    || fail "rebalance did not move any shard back onto undrained node $DRAIN_NODE"
wait_publishers_progress "rebal1"
echo "   rebalance finished in ${rebal1_ms}ms; undrained node $DRAIN_NODE now holds $REBAL1_SHARDS open shard(s)"

echo "== 3. settings: --max-planned-moves 0 pauses drain, restoring it lets shards leave"
client "$OTHER_NODE" config set --max-planned-moves 0 > /dev/null
CFG_GET=$(client "$OTHER_NODE" config get)
printf '%s\n' "$CFG_GET" | grep -qx "max-planned-moves: 0" \
    || fail "config get did not show max-planned-moves: 0: $CFG_GET"

BEFORE_PAUSE=$(open_shards_on_node "$OTHER_NODE" "$OTHER_NODE")
[ "$BEFORE_PAUSE" -ge 1 ] || fail "node $OTHER_NODE has no open shards to pause drain"
client "$OTHER_NODE" node drain "$OTHER_NODE" > /dev/null
expect "$(node_col "$OTHER_NODE" "$OTHER_NODE" 3)" "draining" "node $OTHER_NODE state under paused moves"
sleep 3
AFTER_PAUSE=$(node_col "$OTHER_NODE" "$OTHER_NODE" 14)
expect "$AFTER_PAUSE" "$BEFORE_PAUSE" "shards moved despite --max-planned-moves 0"
INFO_PAUSED=$(client "$OTHER_NODE" info)
printf '%s\n' "$INFO_PAUSED" | grep -q "moves: waiting=$BEFORE_PAUSE running=0 stalled=0" \
    || fail "info did not show waiting=$BEFORE_PAUSE running=0 under paused moves: $INFO_PAUSED"
echo "   paused drain held at $AFTER_PAUSE/$BEFORE_PAUSE shards for 3s"

set_phase "move:drain2"
drain2_start=$(date +%s%N)
client "$OTHER_NODE" config set --max-planned-moves 8 > /dev/null
seen_zero2=""
for _ in $(seq 1 600); do
    left=$(node_col "$OTHER_NODE" "$OTHER_NODE" 14)
    if [ "$left" = "0" ]; then
        seen_zero2=yes
        break
    fi
    sleep 0.05
done
drain2_ms=$((($(date +%s%N) - drain2_start) / 1000000))
[ -n "$seen_zero2" ] || fail "node $OTHER_NODE did not drain after restoring max-planned-moves within ${drain2_ms}ms"
shards_open "$OTHER_NODE"
set_phase "steady"
echo "   node $OTHER_NODE drained to 0 shards in ${drain2_ms}ms after restoring max-planned-moves=8"

REGAINED=$(open_shards_on_node "$OTHER_NODE" "$DRAIN_NODE")
[ "$REGAINED" -ge 1 ] || fail "undrained node $DRAIN_NODE did not hold shards after draining node $OTHER_NODE"
echo "   undrained node $DRAIN_NODE now holds $REGAINED open shard(s)"

client "$OTHER_NODE" node undrain "$OTHER_NODE" > /dev/null
expect "$(node_col "$OTHER_NODE" "$OTHER_NODE" 3)" "active" "node $OTHER_NODE active after undrain"
check_publishers_alive

echo "== 4. node weight update and storage role off/on (node 4, publishers running)"
ORIG_WEIGHT=$(node_col 1 4 7)
[ "$(open_replica_shards_on_node 1 4)" -ge 1 ] \
    || fail "node 4 holds no open storage replicas before weight/roles check"

DRY_WT=$(client 1 node update 4 --weight 20 --dry-run)
expect "$(printf '%s\n' "$DRY_WT" | head -n 1)" "dry run: nothing was changed" "node update --weight --dry-run first line"
expect "$(node_col 1 4 7)" "$ORIG_WEIGHT" "node 4 weight unchanged after --dry-run"

WT_UP=$(client 1 node update 4 --weight 20)
echo "   $WT_UP"
expect "$(node_col 1 4 7)" "20" "node 4 weight after update to 20"

DRY_ROLES=$(client 1 node roles 4 --roles sequencer --dry-run)
expect "$(printf '%s\n' "$DRY_ROLES" | head -n 1)" "dry run: nothing was changed" "node roles --dry-run first line"
expect "$(node_col 1 4 6)" "storage,sequencer" "node 4 roles unchanged after --dry-run"

set_phase "move:roles"
roles_off_start=$(date +%s%N)
ROLES_OFF=$(client 1 node roles 4 --roles sequencer)
echo "   $ROLES_OFF"
expect "$(node_col 1 4 6)" "sequencer" "node 4 roles after taking storage away"
seen_roles_zero=""
for _ in $(seq 1 600); do
    left=$(node_col 1 4 14)
    if [ "$left" = "0" ] && [ "$(open_replica_shards_on_node 1 4)" = "0" ]; then
        seen_roles_zero=yes
        break
    fi
    sleep 0.05
done
roles_off_ms=$((($(date +%s%N) - roles_off_start) / 1000000))
[ -n "$seen_roles_zero" ] || fail "node 4 storage replicas did not leave after removing storage role"
shards_open 1
set_phase "steady"
expect "$(node_col 1 4 3)" "active" "node 4 stayed active without storage role"
expect "$(node_col 1 4 4)" "yes" "node 4 stayed up without storage role"
expect "$(open_replica_shards_on_node 1 4)" "0" "node 4 holds 0 storage replicas"
echo "   node 4 storage replicas vacated in ${roles_off_ms}ms (roles=sequencer)"

# Removing storage from a second node without --force must refuse (TooFewStores).
code=0
"$BIN" --server "$(url 1)" node roles "$OTHER_NODE" --roles sequencer \
    > "$DIR/roles-refuse.out" 2> "$DIR/roles-refuse.err" || code=$?
expect "$code" 1 "second storage-role removal without --force exit code (stderr: $(cat "$DIR/roles-refuse.err"))"
grep -q -- "--force" "$DIR/roles-refuse.err" \
    || fail "second storage-role removal refusal missing --force hint: $(cat "$DIR/roles-refuse.err")"
expect "$(node_col 1 "$OTHER_NODE" 6)" "storage,sequencer" "node $OTHER_NODE kept storage role after refusal"

# Give storage role back to node 4 and rebalance (with weight 20) so it receives
# storage replicas again, then restore its original weight.
ROLES_ON=$(client 1 node roles 4 --roles storage,sequencer)
echo "   $ROLES_ON"
expect "$(node_col 1 4 6)" "storage,sequencer" "node 4 roles after giving storage back"

set_phase "move:rebalance_weight"
rebal2_start=$(date +%s%N)
REBAL2_OUT=$(client 1 shard rebalance)
echo "   $REBAL2_OUT"
REBAL2_SLOT=$(printf '%s\n' "$REBAL2_OUT" | sed -n 's/.*started_slot=\([0-9][0-9]*\).*/\1/p')
[ -n "$REBAL2_SLOT" ] || fail "second shard rebalance output missing started_slot: $REBAL2_OUT"
wait_rebalance_finished 1 "$REBAL2_SLOT"
rebal2_ms=$((($(date +%s%N) - rebal2_start) / 1000000))
set_phase "steady"
N4_REGAINED_REPLICAS=$(open_replica_shards_on_node 1 4)
[ "$N4_REGAINED_REPLICAS" -ge 1 ] \
    || fail "node 4 did not regain storage replicas after restoring storage role and rebalancing"
WT_RESTORE=$(client 1 node update 4 --weight "$ORIG_WEIGHT")
echo "   $WT_RESTORE"
expect "$(node_col 1 4 7)" "$ORIG_WEIGHT" "node 4 weight restored to $ORIG_WEIGHT"
wait_publishers_progress "roles"
echo "   node 4 regained $N4_REGAINED_REPLICAS storage replica(s) in ${rebal2_ms}ms and weight restored to $ORIG_WEIGHT"

# Waits until every node knows what `key add` or `key revoke` said in $1. A node
# that is no voter hears of it a moment later, and until then goes by the old
# state. `info` has a node look at the newest state before it answers.
known_everywhere() {
    slot=$(printf '%s\n' "$1" | sed -n 's/.*(changed_slot=\([0-9][0-9]*\).*/\1/p')
    [ -n "$slot" ] || fail "no changed_slot in: $1"
    for n in 1 2 3 4; do
        INFO=$(client "$n" info)
        at=$(printf '%s\n' "$INFO" | awk '$1 == "applied_slot:" { print $2 }')
        [ "$at" -ge "$slot" ] || fail "node $n is at slot $at after info, before $slot"
    done
}

echo "== 5. client keys (add, use, revoke across every node) and join token revocation"
"$BIN" key gen --out "$DIR/app.nk" > "$DIR/keygen.out" 2> "$DIR/keygen.err" \
    || fail "key gen failed: $(cat "$DIR/keygen.err")"
APP_PUBKEY=$(awk '$1 == "public_key:" { print $2 }' "$DIR/keygen.out")
[ -n "$APP_PUBKEY" ] || fail "key gen did not print public_key: $(cat "$DIR/keygen.out")"

DRY_KADD=$(client 1 key add "$APP_PUBKEY" --perms publish,read --name e2e-app --dry-run)
expect "$(printf '%s\n' "$DRY_KADD" | head -n 1)" "dry run: nothing was changed" "key add --dry-run first line"
if client 1 key list | grep -q "$APP_PUBKEY"; then
    fail "key list unexpectedly contained $APP_PUBKEY after --dry-run"
fi
code=0
"$BIN" --server "$(url 1)" --key "$DIR/app.nk" info > /dev/null 2> "$DIR/key-pre.err" || code=$?
expect "$code" 4 "unadded key info exit code (stderr: $(cat "$DIR/key-pre.err"))"

KADD_OUT=$(client 1 key add "$APP_PUBKEY" --perms publish,read --name e2e-app)
echo "   $KADD_OUT"
known_everywhere "$KADD_OUT"
client 1 key list | awk -F '\t' -v k="$APP_PUBKEY" 'NR > 1 && $1 == k && $2 == "publish,read" && $3 == "e2e-app" { found = 1 } END { exit(found ? 0 : 1) }' \
    || fail "key list missing added key $APP_PUBKEY: $(client 1 key list)"

# Use the new key across different nodes (publish via node 2, read via node 4)
# and confirm it is refused on admin-only commands.
"$BIN" --server "$(url 2)" --key "$DIR/app.nk" pub ops-key-test "hello-from-app-key" --id "app-key-1" \
    > /dev/null 2> "$DIR/key-pub.err" \
    || fail "added key failed to publish via node 2: $(cat "$DIR/key-pub.err")"
APP_READ=$("$BIN" --server "$(url 4)" --key "$DIR/app.nk" read ops-key-test --fail-on-gap 2> "$DIR/key-read.err") \
    || fail "added key failed to read via node 4: $(cat "$DIR/key-read.err")"
expect "$APP_READ" "hello-from-app-key" "record read back with added key"
code=0
"$BIN" --server "$(url 1)" --key "$DIR/app.nk" key list > /dev/null 2> "$DIR/key-noadmin.err" || code=$?
expect "$code" 4 "non-admin key on key list exit code (stderr: $(cat "$DIR/key-noadmin.err"))"

DRY_KREV=$(client 1 key revoke "$APP_PUBKEY" --dry-run)
expect "$(printf '%s\n' "$DRY_KREV" | head -n 1)" "dry run: nothing was changed" "key revoke --dry-run first line"
"$BIN" --server "$(url 1)" --key "$DIR/app.nk" read ops-key-test --limit 1 > /dev/null 2> "$DIR/key-dryrev.err" \
    || fail "key stopped working after key revoke --dry-run: $(cat "$DIR/key-dryrev.err")"

KREV_OUT=$(client 1 key revoke "$APP_PUBKEY")
echo "   $KREV_OUT"
known_everywhere "$KREV_OUT"
if client 1 key list | grep -q "$APP_PUBKEY"; then
    fail "active key list still contained revoked key $APP_PUBKEY"
fi
client 1 key list --all | awk -F '\t' -v k="$APP_PUBKEY" 'NR > 1 && $1 == k && $2 == "revoked" { found = 1 } END { exit(found ? 0 : 1) }' \
    || fail "key list --all missing revoked entry for $APP_PUBKEY: $(client 1 key list --all)"

# Every node (1..4) must turn the revoked key away on info (read barrier), read, and pub.
for n in 1 2 3 4; do
    code=0
    "$BIN" --server "$(url "$n")" --key "$DIR/app.nk" info \
        > /dev/null 2> "$DIR/rev-info-$n.err" || code=$?
    expect "$code" 4 "revoked key info at node $n (stderr: $(cat "$DIR/rev-info-$n.err"))"

    code=0
    "$BIN" --server "$(url "$n")" --key "$DIR/app.nk" read ops-key-test --limit 1 \
        > /dev/null 2> "$DIR/rev-read-$n.err" || code=$?
    expect "$code" 4 "revoked key read at node $n (stderr: $(cat "$DIR/rev-read-$n.err"))"

    code=0
    "$BIN" --server "$(url "$n")" --key "$DIR/app.nk" pub ops-key-test "after-revoke-$n" --id "after-revoke-$n" \
        > /dev/null 2> "$DIR/rev-pub-$n.err" || code=$?
    expect "$code" 4 "revoked key pub at node $n (stderr: $(cat "$DIR/rev-pub-$n.err"))"
done
# Confirm none of the rejected publishes wrote anything.
AFTER_REV_READ=$(client 1 read ops-key-test --fail-on-gap)
expect "$AFTER_REV_READ" "hello-from-app-key" "ops-key-test unchanged after revoked publishes"
echo "   added key $APP_PUBKEY used across nodes, revoked, and turned away (exit 4) on all 4 nodes"

# Create a join token, revoke it, and confirm nobody can join with it.
TOK_JSON=$("$BIN" --server "$(url 1)" --json token create --ttl 10m --uses 2 2> "$DIR/tok2.err") \
    || fail "token create for revoke test failed: $(cat "$DIR/tok2.err")"
TOK_RAW=$(printf '%s\n' "$TOK_JSON" | sed -n 's/.*"token":"\([^"]*\)".*/\1/p')
TOK_ID=$(printf '%s\n' "$TOK_JSON" | sed -n 's/.*"token_id":"\([^"]*\)".*/\1/p')
[ -n "$TOK_RAW" ] && [ -n "$TOK_ID" ] || fail "could not parse token create JSON: $TOK_JSON"
(umask 077 && printf '%s\n' "$TOK_RAW" > "$DIR/revoked.token")

client 1 token list | awk -F '\t' -v t="$TOK_ID" 'NR > 1 && $1 == t && $2 == "2" { found = 1 } END { exit(found ? 0 : 1) }' \
    || fail "token list missing new token $TOK_ID with uses_left=2: $(client 1 token list)"

DRY_TREV=$(client 1 token revoke "$TOK_ID" --dry-run)
expect "$(printf '%s\n' "$DRY_TREV" | head -n 1)" "dry run: nothing was changed" "token revoke --dry-run first line"
client 1 token list | awk -F '\t' -v t="$TOK_ID" 'NR > 1 && $1 == t && $2 == "2" { found = 1 } END { exit(found ? 0 : 1) }' \
    || fail "token $TOK_ID uses_left changed after --dry-run"

TREV_OUT=$(client 1 token revoke "$TOK_ID")
echo "   $TREV_OUT"
client 1 token list | awk -F '\t' -v t="$TOK_ID" 'NR > 1 && $1 == t && $2 == "0" { found = 1 } END { exit(found ? 0 : 1) }' \
    || fail "token list did not show uses_left=0 for revoked token $TOK_ID: $(client 1 token list)"

jcode=0
"$BIN" join --data "$DIR/n5-revoked" --seed "$(url 1)" --advertise "$(url 5)" \
    --listen "127.0.0.1:$((BASE + 5))" --token-file "$DIR/revoked.token" \
    > "$DIR/join5.out" 2> "$DIR/join5.err" || jcode=$?
[ "$jcode" -ne 0 ] || fail "join with revoked token $TOK_ID unexpectedly succeeded"
NODE_CNT=$(client 1 node list | awk -F '\t' 'NR > 1 { c++ } END { print c + 0 }')
expect "$NODE_CNT" "4" "node count after refused join with revoked token"
[ ! -f "$DIR/n5-revoked/node.json" ] || fail "refused join unexpectedly wrote node.json"
echo "   revoked token $TOK_ID refused join (exit $jcode): $(tail -n 1 "$DIR/join5.err")"
check_publishers_alive

echo "== 6. voter demote (node 1, first in leader order), continue, promote back, cancel-voters refusal"
set_phase "voter:demote"
demote_start=$(date +%s%N)
DEMOTE_OUT=$(client 2 node demote 1)
echo "   $DEMOTE_OUT"
wait_voters 2 "2,3"
wait_voters 1 "2,3"
demote_ms=$((($(date +%s%N) - demote_start) / 1000000))
echo "   voters are now 2,3 (took ${demote_ms}ms); verifying cluster and demoted node 1 continue serving"
check_direct_node 1 "$Q1" "ops-direct-demoted" "demoted"
before_n1=$(wc -l < "$DIR/lat.1")
before_n2=$(wc -l < "$DIR/lat.2")
sleep 0.5
after_n1=$(wc -l < "$DIR/lat.1")
after_n2=$(wc -l < "$DIR/lat.2")
[ "$after_n1" -gt "$before_n1" ] || fail "demoted node 1 stopped serving publishes"
[ "$after_n2" -gt "$before_n2" ] || fail "voter node 2 stopped serving publishes after demote"
check_publishers_alive

set_phase "voter:promote"
promote_start=$(date +%s%N)
PROMOTE_OUT=$(client 2 node promote 1)
echo "   $PROMOTE_OUT"
wait_voters 2 "1,2,3"
wait_voters 1 "1,2,3"
promote_ms=$((($(date +%s%N) - promote_start) / 1000000))
set_phase "steady"
echo "   voters restored to 1,2,3 (took ${promote_ms}ms)"

code=0
"$BIN" --server "$(url 1)" cluster cancel-voters \
    > "$DIR/cancel.out" 2> "$DIR/cancel.err" || code=$?
expect "$code" 1 "cluster cancel-voters without pending change exit code (stderr: $(cat "$DIR/cancel.err"))"
grep -q "no voter change is pending" "$DIR/cancel.err" \
    || fail "cluster cancel-voters refusal did not say no voter change is pending: $(cat "$DIR/cancel.err")"
echo "   cluster cancel-voters with no pending change refused (exit $code): $(cat "$DIR/cancel.err")"

echo "== 7. block and unblock non-voter node 4 and voter node $DRAIN_NODE (both hold shards)"
# 5a. Non-voter node 4 (cannot learn of its block from the registry; stops
#     admitting clients once freshness runs out, then rejoins after unblock).
N4_BLOCK_SHARDS=$(open_shards_on_node "$OTHER_NODE" 4)
[ "$N4_BLOCK_SHARDS" -ge 1 ] || fail "node 4 has no open shards to test block"
BLOCK4_QUEUE=$(held_queue_for_node "$OTHER_NODE" 4)

set_phase "move:block4"
block4_start=$(date +%s%N)
BLOCK4_OUT=$(client "$OTHER_NODE" node block 4)
printf '%s\n' "$BLOCK4_OUT" | sed 's/^/   /'
if printf '%s\n' "$BLOCK4_OUT" | grep -q "autobus node demote"; then
    fail "node block on non-voter node 4 unexpectedly printed voter demote reminder: $BLOCK4_OUT"
fi

blocked4_settled=""
for _ in $(seq 1 300); do
    st=$(node_col "$OTHER_NODE" 4 3)
    up=$(node_col "$OTHER_NODE" 4 4)
    if [ "$st" = "blocked" ] && [ "$up" = "no" ]; then
        blocked4_settled=yes
        break
    fi
    sleep 0.05
done
[ -n "$blocked4_settled" ] || fail "node 4 did not settle to state=blocked up=no"
shards_open "$OTHER_NODE"
block4_ms=$((($(date +%s%N) - block4_start) / 1000000))
set_phase "blocked:4"
expect "$(open_shards_on_node "$OTHER_NODE" 4)" "0" "open shards on blocked node 4"
echo "   non-voter node 4 blocked and all 4 shards reopened without it in ${block4_ms}ms"

# A blocked node may serve reads until its last proof of contact expires (up to
# node_timeout=5s); poll read until refused (<= 7s), then verify info refuses too.
read4_refuse_ms=$(wait_blocked_read_refusal 4 "$BLOCK4_QUEUE" "$block4_start" "block4")
b4code=0
"$BIN" --server "$(url 4)" --timeout 1s info \
    > "$DIR/block4-info.out" 2> "$DIR/block4-info.err" || b4code=$?
expect "$b4code" 3 "blocked node 4 direct info exit code (stderr: $(cat "$DIR/block4-info.err"))"
echo "   blocked node 4 refused client read after ${read4_refuse_ms}ms and info (exit 3 / 503)"

check_publishers_alive
for n in 1 2 3 4; do
    wc -l < "$DIR/lat.$n" > "$DIR/before_blk4.$n"
done
for n in 1 2 3 4; do
    before_cnt=$(cat "$DIR/before_blk4.$n")
    progressed=""
    for _ in $(seq 1 100); do
        check_publishers_alive
        after_cnt=$(wc -l < "$DIR/lat.$n")
        if [ "$after_cnt" -gt "$before_cnt" ]; then
            progressed=yes
            break
        fi
        sleep 0.1
    done
    [ -n "$progressed" ] \
        || fail "publisher on node $n (shard $((n - 1))) stalled while node 4 was blocked"
done

UNBLOCK4_OUT=$(client "$OTHER_NODE" node unblock 4)
echo "   $UNBLOCK4_OUT"
expect "$(node_col "$OTHER_NODE" 4 3)" "active" "node 4 state after unblock"
nodes_up "$OTHER_NODE" 4
nodes_up 4 4
check_direct_node 4 "$Q1" "ops-direct-unblocked4" "unblocked4"
set_phase "steady"
check_publishers_alive
echo "   node 4 unblocked, rejoined cluster (4 up), and serves directly again"

# 5b. Voter node $DRAIN_NODE (--dry-run + real, voter demote reminder, client refusal,
#     and moving shards back onto active node 4 for step 7).
BLOCK_NODE="$DRAIN_NODE"
BLOCK_SHARDS=$(open_shards_on_node "$OTHER_NODE" "$BLOCK_NODE")
[ "$BLOCK_SHARDS" -ge 1 ] || fail "node $BLOCK_NODE has no open shards to test block"
BLOCK_QUEUE=$(held_queue_for_node "$OTHER_NODE" "$BLOCK_NODE")

DRY_BLOCK=$(client "$OTHER_NODE" node block "$BLOCK_NODE" --dry-run)
expect "$(printf '%s\n' "$DRY_BLOCK" | head -n 1)" "dry run: nothing was changed" "node block --dry-run first line"
printf '%s\n' "$DRY_BLOCK" | grep -q "autobus node demote $BLOCK_NODE" \
    || fail "node block --dry-run on voter missing demote reminder: $DRY_BLOCK"
expect "$(node_col "$OTHER_NODE" "$BLOCK_NODE" 3)" "active" "node $BLOCK_NODE state after block --dry-run"

set_phase "move:block"
block_start=$(date +%s%N)
BLOCK_OUT=$(client "$OTHER_NODE" node block "$BLOCK_NODE")
printf '%s\n' "$BLOCK_OUT" | sed 's/^/   /'
printf '%s\n' "$BLOCK_OUT" | grep -q "autobus node demote $BLOCK_NODE" \
    || fail "node block on voter missing demote reminder: $BLOCK_OUT"

blocked_settled=""
for _ in $(seq 1 300); do
    st=$(node_col "$OTHER_NODE" "$BLOCK_NODE" 3)
    up=$(node_col "$OTHER_NODE" "$BLOCK_NODE" 4)
    if [ "$st" = "blocked" ] && [ "$up" = "no" ]; then
        blocked_settled=yes
        break
    fi
    sleep 0.05
done
[ -n "$blocked_settled" ] || fail "node $BLOCK_NODE did not settle to state=blocked up=no"
shards_open "$OTHER_NODE"
block_ms=$((($(date +%s%N) - block_start) / 1000000))
set_phase "blocked:voter"
expect "$(open_shards_on_node "$OTHER_NODE" "$BLOCK_NODE")" "0" "open shards on blocked node $BLOCK_NODE"
echo "   node $BLOCK_NODE blocked and all 4 shards reopened without it in ${block_ms}ms"

# Confirm the blocked voter stops taking reads within 7 s, then refuses info too.
read_refuse_ms=$(wait_blocked_read_refusal "$BLOCK_NODE" "$BLOCK_QUEUE" "$block_start" "block")
bcode=0
"$BIN" --server "$(url "$BLOCK_NODE")" --timeout 1s info \
    > "$DIR/block-info.out" 2> "$DIR/block-info.err" || bcode=$?
expect "$bcode" 3 "blocked node $BLOCK_NODE direct info exit code (stderr: $(cat "$DIR/block-info.err"))"
echo "   blocked node $BLOCK_NODE refused client read after ${read_refuse_ms}ms and info (exit 3 / 503)"

# Confirm every background publisher (including the one started against $BLOCK_NODE,
# which must have failed over via INFO.connect_urls) keeps making progress.
check_publishers_alive
for n in 1 2 3 4; do
    wc -l < "$DIR/lat.$n" > "$DIR/before_blk.$n"
done
for n in 1 2 3 4; do
    before_cnt=$(cat "$DIR/before_blk.$n")
    progressed=""
    for _ in $(seq 1 100); do
        check_publishers_alive
        after_cnt=$(wc -l < "$DIR/lat.$n")
        if [ "$after_cnt" -gt "$before_cnt" ]; then
            progressed=yes
            break
        fi
        sleep 0.1
    done
    [ -n "$progressed" ] \
        || fail "publisher on node $n (shard $((n - 1))) stalled while node $BLOCK_NODE was blocked"
done

UNBLOCK_OUT=$(client "$OTHER_NODE" node unblock "$BLOCK_NODE")
echo "   $UNBLOCK_OUT"
expect "$(node_col "$OTHER_NODE" "$BLOCK_NODE" 3)" "active" "node $BLOCK_NODE state after unblock"
nodes_up "$OTHER_NODE" 4
nodes_up "$BLOCK_NODE" 4
check_direct_node "$BLOCK_NODE" "$Q1" "ops-direct-unblocked" "unblocked"
set_phase "steady"
check_publishers_alive
echo "   node $BLOCK_NODE unblocked, rejoined cluster (4 up), and serves directly again"

echo "== 8. stop publishers, read every acknowledged record from every node with --fail-on-gap"
stop_publishers

total_acked=0
for s in 0 1 2 3; do
    q=$(cat "$DIR/q.$s")
    cnt=$(wc -l < "$DIR/acked.$s")
    total_acked=$((total_acked + cnt))
    [ "$cnt" -gt 10 ] || fail "shard $s queue $q had too few acknowledged records ($cnt)"
    for n in 1 2 3 4; do
        "$BIN" --server "$(url "$n")" read "$q" --fail-on-gap > "$DIR/read.s$s.n$n" 2> "$DIR/read.err" \
            || fail "read $q at node $n failed: exit $?: $(cat "$DIR/read.err")"
        if ! diff -u "$DIR/acked.$s" "$DIR/read.s$s.n$n" > "$DIR/diff.out"; then
            head -n 40 "$DIR/diff.out" >&2
            fail "mismatch reading $q (shard $s) from node $n"
        fi
    done
done
if [ -f "$DIR/direct.acked" ]; then
    while IFS="$(printf '\t')" read -r dq dpay; do
        for n in 1 2 3 4; do
            got=$("$BIN" --server "$(url "$n")" read "$dq" --fail-on-gap 2> "$DIR/read.err") \
                || fail "read direct queue $dq at node $n failed: $(cat "$DIR/read.err")"
            expect "$got" "$dpay" "direct queue $dq payload at node $n"
        done
    done < "$DIR/direct.acked"
fi
echo "   verified all $total_acked acknowledged records across 4 queues from all 4 nodes (--fail-on-gap)"
verify_queues "quiet" "1 2 3 4" "exact" 10
echo "   verified queue info, queue info --after, and queue list across all 4 nodes while quiet (uncounted=0)"

# Compute max ack wait during moves, by phase, and overall.
cat "$DIR"/lat.* > "$DIR/lat.all"
MOVE_MAX=$(awk '$2 ~ /^move:/ { if ($1 + 0 >= max) { max = $1 + 0; line = $0 } } END { if (line == "") print "0 none - - -"; else print line }' "$DIR/lat.all")
ALL_MAX=$(awk '{ if ($1 + 0 >= max) { max = $1 + 0; line = $0 } } END { if (line == "") print "0 none - - -"; else print line }' "$DIR/lat.all")
MOVE_MS=$(printf '%s\n' "$MOVE_MAX" | awk '{ print $1 }')
MOVE_PHASE=$(printf '%s\n' "$MOVE_MAX" | awk '{ print $2 }')
MOVE_NODE=$(printf '%s\n' "$MOVE_MAX" | awk '{ print $3 }')
MOVE_SHARD=$(printf '%s\n' "$MOVE_MAX" | awk '{ print $4 }')
ALL_MS=$(printf '%s\n' "$ALL_MAX" | awk '{ print $1 }')
ALL_PHASE=$(printf '%s\n' "$ALL_MAX" | awk '{ print $2 }')
ALL_NODE=$(printf '%s\n' "$ALL_MAX" | awk '{ print $3 }')
ALL_SHARD=$(printf '%s\n' "$ALL_MAX" | awk '{ print $4 }')

VOTER_MAX=$(awk '$2 ~ /^voter:/ { if ($1 + 0 >= max) { max = $1 + 0; line = $0 } } END { if (line == "") print "0 none - - -"; else print line }' "$DIR/lat.all")
VOTER_MS=$(printf '%s\n' "$VOTER_MAX" | awk '{ print $1 }')
VOTER_PHASE=$(printf '%s\n' "$VOTER_MAX" | awk '{ print $2 }')
VOTER_NODE=$(printf '%s\n' "$VOTER_MAX" | awk '{ print $3 }')
VOTER_SHARD=$(printf '%s\n' "$VOTER_MAX" | awk '{ print $4 }')

echo "== 8b. local add-admin-key on voter node 3, verify by_node, revoke, restart"
"$BIN" key gen --json --out "$DIR/grant.nk" > "$DIR/grant-gen.json" 2> "$DIR/grant-gen.err" \
    || fail "key gen for local add-admin-key failed: $(cat "$DIR/grant-gen.err")"
GRANT_PUB=$(sed -n 's/.*"public_key":"\([^"]*\)".*/\1/p' "$DIR/grant-gen.json")
[ -n "$GRANT_PUB" ] || fail "missing public_key in $(cat "$DIR/grant-gen.json")"

code=0
"$BIN" --server "$(url 1)" --key "$DIR/grant.nk" key list > /dev/null 2> "$DIR/grant-pre.err" || code=$?
expect "$code" 4 "ungranted key list exit code"

stop 3 TERM 0
env -u AUTOBUS_KEY "$BIN" --json local add-admin-key --data "$DIR/n3" --pubkey "$GRANT_PUB" \
    > "$DIR/grant-add.json" 2> "$DIR/grant-add.err" \
    || fail "local add-admin-key failed: $(cat "$DIR/grant-add.err")"
grep -q '"node":3' "$DIR/grant-add.json" \
    || fail "local add-admin-key json missing node:3: $(cat "$DIR/grant-add.json")"
grep -q '"state":"pending"' "$DIR/grant-add.json" \
    || fail "local add-admin-key json missing pending state: $(cat "$DIR/grant-add.json")"

start 3
nodes_up 1 4
nodes_up 3 4

grant_active=""
for _ in $(seq 1 200); do
    if "$BIN" --server "$(url 1)" --key "$DIR/grant.nk" key list \
        > "$DIR/grant-klist.out" 2> "$DIR/grant-klist.err"; then
        grant_active=yes
        break
    fi
    sleep 0.1
done
[ -n "$grant_active" ] \
    || fail "granted admin key did not become active on node 3 restart: $(cat "$DIR/grant-klist.err")"

GRANT_BY=$(awk -F '\t' -v k="$GRANT_PUB" 'NR > 1 && $1 == k { print $4 }' "$DIR/grant-klist.out")
expect "$GRANT_BY" "node 3" "key list BY column for voter-granted key"

"$BIN" --server "$(url 1)" --key "$DIR/grant.nk" --json key list \
    > "$DIR/grant-klist.json" 2> "$DIR/grant-klist-json.err" \
    || fail "key list --json with granted key failed: $(cat "$DIR/grant-klist-json.err")"
GRANT_JSON_OBJ=$(tr '{}' '\n' < "$DIR/grant-klist.json" | grep "\"key\":\"${GRANT_PUB}\"" || true)
[ -n "$GRANT_JSON_OBJ" ] || fail "granted key missing from key list --json: $(cat "$DIR/grant-klist.json")"
printf '%s\n' "$GRANT_JSON_OBJ" | grep -q '"by_node":3' \
    || fail "granted key json missing by_node:3: $GRANT_JSON_OBJ"
if printf '%s\n' "$GRANT_JSON_OBJ" | grep -q '"by":'; then
    fail "granted key json unexpectedly included by field: $GRANT_JSON_OBJ"
fi

client 1 key revoke "$GRANT_PUB" > /dev/null
code=0
"$BIN" --server "$(url 1)" --key "$DIR/grant.nk" key list > /dev/null 2> "$DIR/grant-rev.err" || code=$?
expect "$code" 4 "revoked granted key list exit code"

stop 3 TERM 0
start 3
nodes_up 1 4
nodes_up 3 4
client 3 key list > "$DIR/grant-post.out"
if grep -q "$GRANT_PUB" "$DIR/grant-post.out"; then
    fail "revoked granted key reappeared in key list after node 3 restart: $(cat "$DIR/grant-post.out")"
fi
code=0
"$BIN" --server "$(url 3)" --key "$DIR/grant.nk" key list > /dev/null 2> "$DIR/grant-post.err" || code=$?
expect "$code" 4 "revoked granted key stayed out after node 3 restart"
echo "   verified local add-admin-key on voter node 3 (by_node=3 / 'node 3'), revoke, and restart"

# Runs a one-shot TCP listener on 127.0.0.1:$1 forwarding to 127.0.0.1:$2 that
# passes the WebSocket upgrade, JoinHello, JoinServerHello, and JoinSubmit
# frames unchanged, then reads and drops the seed's JoinAnswer frame and closes
# both sockets. This guarantees the seed committed the rebind while the client
# never receives the reply.
start_rebind_drop_proxy() {
    srp_listen=$1
    srp_target=$2
    srp_ready=$3
    srp_out=$4
    srp_err=$5
    rm -f "$srp_ready"
    python3 - "$srp_listen" "$srp_target" "$srp_ready" > "$srp_out" 2> "$srp_err" << 'PY' &
import socket
import sys

listen_port = int(sys.argv[1])
target_port = int(sys.argv[2])
ready_file = sys.argv[3]


class BufSock:
    def __init__(self, sock):
        self.sock = sock
        self.buf = bytearray()

    def recv_exact(self, n):
        while len(self.buf) < n:
            chunk = self.sock.recv(max(4096, n - len(self.buf)))
            if not chunk:
                raise EOFError("unexpected EOF")
            self.buf.extend(chunk)
        out = bytes(self.buf[:n])
        del self.buf[:n]
        return out

    def recv_http(self):
        while True:
            idx = self.buf.find(b"\r\n\r\n")
            if idx != -1:
                end = idx + 4
                out = bytes(self.buf[:end])
                del self.buf[:end]
                return out
            chunk = self.sock.recv(4096)
            if not chunk:
                raise EOFError("EOF reading HTTP headers")
            self.buf.extend(chunk)

    def recv_ws_frame(self):
        hdr = self.recv_exact(2)
        fin = (hdr[0] & 0x80) != 0
        opcode = hdr[0] & 0x0F
        masked = (hdr[1] & 0x80) != 0
        length = hdr[1] & 0x7F
        ext = b""
        if length == 126:
            ext = self.recv_exact(2)
            length = int.from_bytes(ext, "big")
        elif length == 127:
            ext = self.recv_exact(8)
            length = int.from_bytes(ext, "big")
        mask = self.recv_exact(4) if masked else b""
        payload = self.recv_exact(length)
        return fin, opcode, hdr + ext + mask + payload

    def recv_ws_data_message(self, forward_control_to=None):
        chunks = []
        while True:
            fin, opcode, raw = self.recv_ws_frame()
            if opcode >= 8:
                if forward_control_to is not None:
                    forward_control_to.sendall(raw)
                continue
            chunks.append(raw)
            if fin:
                return b"".join(chunks)


srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
srv.bind(("127.0.0.1", listen_port))
srv.listen(1)
srv.settimeout(30.0)
with open(ready_file, "w", encoding="ascii") as f:
    f.write("ready\n")

cli_raw, _ = srv.accept()
cli_raw.settimeout(30.0)
up_raw = socket.create_connection(("127.0.0.1", target_port), timeout=30.0)
up_raw.settimeout(30.0)
cli = BufSock(cli_raw)
up = BufSock(up_raw)

# 1. HTTP upgrade both ways.
up_raw.sendall(cli.recv_http())
cli_raw.sendall(up.recv_http())
# 2. Client JoinHello -> server.
up_raw.sendall(cli.recv_ws_data_message(up_raw))
# 3. Server JoinServerHello::Challenge -> client.
cli_raw.sendall(up.recv_ws_data_message(cli_raw))
# 4. Client JoinSubmit(SeedRequest::Rebind) -> server.
up_raw.sendall(cli.recv_ws_data_message(up_raw))
# 5. Read Server JoinAnswer from node 1, then drop it without forwarding.
dropped = up.recv_ws_data_message(None)
sys.stdout.write(f"dropped_reply_bytes={len(dropped)}\n")
sys.stdout.flush()
cli_raw.close()
up_raw.close()
srv.close()
PY
    srp_pid=$!
    PIDS="$PIDS $srp_pid"
    echo "$srp_pid" > "$DIR/pidrebind_proxy"
    for _ in $(seq 1 100); do
        if [ -f "$srp_ready" ]; then
            return 0
        fi
        kill -0 "$srp_pid" 2>/dev/null || fail "rebind drop proxy exited before ready: $(cat "$srp_err")"
        sleep 0.05
    done
    fail "rebind drop proxy did not become ready"
}

echo "== 8c. local rebind-registry on non-voter node 4 (lost answer retried via node 2, stale replay refused) and voter refusal on node 3"
OLD_REP4=$(node_col 1 4 2)
[ -n "$OLD_REP4" ] || fail "could not read node 4 replica_id before rebind"
NL_PRE=$(client 1 --json node list)
if printf '%s\n' "$NL_PRE" | grep -q '"previous_replica"'; then
    fail "node list --json unexpectedly included previous_replica before rebind: $NL_PRE"
fi

stop 4 TERM 0
n4_down=""
for _ in $(seq 1 200); do
    if [ "$(node_col 1 4 4)" = "no" ]; then
        n4_down=yes
        break
    fi
    sleep 0.1
done
[ -n "$n4_down" ] || fail "cluster still sees stopped node 4 as up before rebind"

rm -rf "$DIR/n4/registry"
code=0
"$BIN" run --data "$DIR/n4" > "$DIR/run4-missing-reg.out" 2> "$DIR/run4-missing-reg.err" || code=$?
[ "$code" -ne 0 ] || fail "autobus run unexpectedly succeeded on node 4 with registry removed"

# 8c(1). Run `local rebind-registry` through node 1 via the drop-reply listener
#        so node 1 commits the new member ID while the command never receives
#        the answer. Verify `node list` shows the new ID, `node.json` keeps the
#        old ID, and `rebind.json` stays on disk.
REBIND_PROXY_PORT=$((BASE + 9))
start_rebind_drop_proxy "$REBIND_PROXY_PORT" "$((BASE + 1))" \
    "$DIR/rebind-proxy.ready" "$DIR/rebind-proxy.out" "$DIR/rebind-proxy.err"

cut_code=0
env -u AUTOBUS_KEY "$BIN" --json local rebind-registry --data "$DIR/n4" \
    --seed "ws://127.0.0.1:${REBIND_PROXY_PORT}" \
    > "$DIR/rebind4-cut.out" 2> "$DIR/rebind4-cut.err" || cut_code=$?
[ "$cut_code" -ne 0 ] || fail "rebind-registry through drop-reply proxy unexpectedly succeeded: $(cat "$DIR/rebind4-cut.out")"
grep -q "Run this again to find out" "$DIR/rebind4-cut.err" \
    || fail "cut-off rebind-registry did not report an uncertain outcome: $(cat "$DIR/rebind4-cut.err")"

proxy_pid=$(cat "$DIR/pidrebind_proxy")
proxy_code=0
{ wait "$proxy_pid" || proxy_code=$?; } 2> /dev/null
rm -f "$DIR/pidrebind_proxy"
expect "$proxy_code" "0" "rebind drop-reply proxy exit code (stderr: $(cat "$DIR/rebind-proxy.err"))"
grep -q "^dropped_reply_bytes=[1-9]" "$DIR/rebind-proxy.out" \
    || fail "rebind drop-reply proxy did not drop a non-empty reply: $(cat "$DIR/rebind-proxy.out")"

MID_REP4=$(node_col 1 4 2)
[ -n "$MID_REP4" ] || fail "could not read node 4 replica_id after cut-off rebind"
[ "$MID_REP4" != "$OLD_REP4" ] \
    || fail "cluster did not assign a new replica_id on cut-off rebind (old=$OLD_REP4, now=$MID_REP4)"
expect "$(node_col 2 4 2)" "$MID_REP4" "node 2 replica_id for node 4 after cut-off rebind via node 1"
NODE4_JSON_MID=$(sed -n 's/.*"replica": *\([0-9][0-9]*\).*/\1/p' "$DIR/n4/node.json")
expect "$NODE4_JSON_MID" "$OLD_REP4" "node 4 node.json replica stayed at old ID after cut-off rebind"
[ -f "$DIR/n4/rebind.json" ] \
    || fail "rebind.json missing after cut-off rebind (expected in $DIR/n4/rebind.json)"

# Preserve a copy of node 4 carrying the original pending `rebind.json` and old
# `node.json` so we can verify the first operation is refused after later boots.
cp -a "$DIR/n4" "$DIR/n4-rebind-op1"
echo "   cut off rebind-registry via node 1 ($(cat "$DIR/rebind-proxy.out")): cluster gave replica $OLD_REP4 -> $MID_REP4 while node.json stayed at $NODE4_JSON_MID and rebind.json remained on disk"

# 8c(2). Repeat `local rebind-registry` through node 2 (a different voter). It
#        must succeed and return the exact same new member ID ($MID_REP4), not a
#        second one, updating `node.json` and removing `rebind.json`.
env -u AUTOBUS_KEY "$BIN" --json local rebind-registry --data "$DIR/n4" --seed "$(url 2)" \
    > "$DIR/rebind4.json" 2> "$DIR/rebind4.err" \
    || fail "retry local rebind-registry on node 4 via node 2 failed: $(cat "$DIR/rebind4.err")"
REBIND4_NODE=$(sed -n 's/.*"node":\([0-9][0-9]*\).*/\1/p' "$DIR/rebind4.json")
REBIND4_PREV=$(sed -n 's/.*"previous_replica":\([0-9][0-9]*\).*/\1/p' "$DIR/rebind4.json")
NEW_REP4=$(sed -n 's/.*"replica":\([0-9][0-9]*\).*/\1/p' "$DIR/rebind4.json")
expect "$REBIND4_NODE" "4" "rebind-registry node id"
expect "$REBIND4_PREV" "$OLD_REP4" "rebind-registry previous_replica"
expect "$NEW_REP4" "$MID_REP4" "rebind-registry via node 2 must return the exact same replica_id from node 1"
NODE4_JSON_POST=$(sed -n 's/.*"replica": *\([0-9][0-9]*\).*/\1/p' "$DIR/n4/node.json")
expect "$NODE4_JSON_POST" "$NEW_REP4" "node 4 node.json replica updated after retry via node 2"
[ ! -e "$DIR/n4/rebind.json" ] \
    || fail "rebind.json still present after successful retry via node 2"
expect "$(node_col 1 4 2)" "$NEW_REP4" "cluster replica_id did not change a second time"
expect "$(node_col 2 4 2)" "$NEW_REP4" "node 2 replica_id matches single new assignment"
echo "   retried rebind-registry via node 2: kept single replica $NEW_REP4 (previous_replica=$OLD_REP4) and removed rebind.json"

start 4
nodes_up 1 4
nodes_up 4 4
shards_open 1
expect "$(node_col 1 4 2)" "$NEW_REP4" "node 4 replica_id after rebind"
expect "$(node_col 1 4 3)" "active" "node 4 state after rebind"
expect "$(node_col 1 4 4)" "yes" "node 4 up column after rebind"
expect "$(node_col 1 4 5)" "no" "node 4 voter column after rebind"

NL_POST=$(client 1 --json node list)
N4_POST_OBJ=$(printf '%s\n' "$NL_POST" | tr '{}' '\n' | grep '"node_id":4,' || true)
[ -n "$N4_POST_OBJ" ] || fail "node 4 missing from node list --json after rebind: $NL_POST"
printf '%s\n' "$N4_POST_OBJ" | grep -q "\"replica_id\":${NEW_REP4}" \
    || fail "node 4 json missing new replica_id $NEW_REP4: $N4_POST_OBJ"
printf '%s\n' "$N4_POST_OBJ" | grep -q "\"previous_replica\":${OLD_REP4}" \
    || fail "node 4 json missing previous_replica $OLD_REP4: $N4_POST_OBJ"
N1_POST_OBJ=$(printf '%s\n' "$NL_POST" | tr '{}' '\n' | grep '"node_id":1,' || true)
if printf '%s\n' "$N1_POST_OBJ" | grep -q '"previous_replica"'; then
    fail "non-rebound node 1 json unexpectedly included previous_replica: $N1_POST_OBJ"
fi

# 8c(3). Boot node 4 once more, then verify the saved first rebind operation
#        cannot take effect any more (both while node 4 runs and while it is
#        stopped) and node 4 keeps replica $NEW_REP4.
BOOT4_FIRST=$(node_col 1 4 9)
case "$BOOT4_FIRST" in
    '' | *[!0-9]*) fail "could not read node 4 boot slot after first post-rebind start" ;;
esac
stop 4 TERM 0
start 4
nodes_up 1 4
nodes_up 4 4
shards_open 1
BOOT4_SECOND=$(node_col 1 4 9)
case "$BOOT4_SECOND" in
    '' | *[!0-9]*) fail "could not read node 4 boot slot after second post-rebind start" ;;
esac
[ "$BOOT4_SECOND" -gt "$BOOT4_FIRST" ] \
    || fail "node 4 boot slot did not advance on second start ($BOOT4_FIRST -> $BOOT4_SECOND)"

replay_live_code=0
env -u AUTOBUS_KEY "$BIN" local rebind-registry --data "$DIR/n4-rebind-op1" --seed "$(url 2)" \
    > "$DIR/rebind4-replay-live.out" 2> "$DIR/rebind4-replay-live.err" || replay_live_code=$?
expect "$replay_live_code" "1" "stale first rebind while node 4 runs exit code"
grep -q "runs elsewhere" "$DIR/rebind4-replay-live.err" \
    || fail "stale first rebind while running missing 'runs elsewhere': $(cat "$DIR/rebind4-replay-live.err")"
expect "$(node_col 1 4 2)" "$NEW_REP4" "node 4 replica_id unchanged after live stale replay"

stop 4 TERM 0
n4_down2=""
for _ in $(seq 1 200); do
    if [ "$(node_col 1 4 4)" = "no" ]; then
        n4_down2=yes
        break
    fi
    sleep 0.1
done
[ -n "$n4_down2" ] || fail "cluster still sees stopped node 4 as up before stale rebind replay"

for seed_n in 2 1; do
    replay_code=0
    env -u AUTOBUS_KEY "$BIN" local rebind-registry --data "$DIR/n4-rebind-op1" --seed "$(url "$seed_n")" \
        > "$DIR/rebind4-replay-${seed_n}.out" 2> "$DIR/rebind4-replay-${seed_n}.err" || replay_code=$?
    expect "$replay_code" "1" "stale first rebind replay via node $seed_n after later boots exit code"
    grep -q "knows another start of this node as the last" "$DIR/rebind4-replay-${seed_n}.err" \
        || fail "stale first rebind replay via node $seed_n missing other-boot refusal: $(cat "$DIR/rebind4-replay-${seed_n}.err")"
    expect "$(node_col 1 4 2)" "$NEW_REP4" "node 4 replica_id unchanged after stale replay via node $seed_n"
    expect "$(node_col 2 4 2)" "$NEW_REP4" "node 2 replica_id unchanged after stale replay via node $seed_n"
done
echo "   booted node 4 twice ($BOOT4_FIRST -> $BOOT4_SECOND) and confirmed first rebind operation is refused via nodes 2 and 1 while replica stayed $NEW_REP4"

start 4
nodes_up 1 4
nodes_up 4 4
shards_open 1
expect "$(node_col 1 4 2)" "$NEW_REP4" "node 4 replica_id after restart following stale replay checks"

stop 3 TERM 0
n3_down=""
for _ in $(seq 1 200); do
    if [ "$(node_col 1 3 4)" = "no" ]; then
        n3_down=yes
        break
    fi
    sleep 0.1
done
[ -n "$n3_down" ] || fail "cluster still sees stopped voter node 3 as up before rebind refusal check"

code=0
env -u AUTOBUS_KEY "$BIN" local rebind-registry --data "$DIR/n3" --seed "$(url 1)" \
    > "$DIR/rebind3.out" 2> "$DIR/rebind3.err" || code=$?
expect "$code" 1 "rebind-registry on voter node 3 exit code"
grep -q "demote it first" "$DIR/rebind3.err" \
    || fail "rebind-registry on voter node 3 did not say 'demote it first': $(cat "$DIR/rebind3.err")"

start 3
nodes_up 1 4
nodes_up 3 4
shards_open 1

# Rebalance so rebound node 4 takes open shards again before step 9 drains it.
REBAL3_OUT=$(client 1 shard rebalance)
REBAL3_SLOT=$(printf '%s\n' "$REBAL3_OUT" | sed -n 's/.*started_slot=\([0-9][0-9]*\).*/\1/p')
[ -n "$REBAL3_SLOT" ] || fail "post-rebind rebalance missing started_slot: $REBAL3_OUT"
wait_rebalance_finished 1 "$REBAL3_SLOT"
[ "$(open_shards_on_node 1 4)" -ge 1 ] \
    || fail "rebound node 4 did not receive any open shard after rebalance"
echo "   verified local rebind-registry on node 4 (replica $OLD_REP4 -> $NEW_REP4, previous_replica=$OLD_REP4) and voter refusal on node 3"

echo "== 9. drain node 4, check remove refusal with copy lifetime, shorten retention, remove node 4"
N4_BEFORE=$(open_shards_on_node 1 4)
[ "$N4_BEFORE" -ge 1 ] || fail "node 4 holds no open shards before step 7"
echo "   node 4 holds $N4_BEFORE open shard(s) before drain"

drain4_start=$(date +%s%N)
DRAIN4_OUT=$(client 1 node drain 4)
printf '%s\n' "$DRAIN4_OUT" | sed 's/^/   /'
seen_zero4=""
for _ in $(seq 1 600); do
    st=$(node_col 1 4 3)
    left=$(node_col 1 4 14)
    expect "$st" "draining" "node 4 state while draining"
    if [ "$left" = "0" ]; then
        seen_zero4=yes
        break
    fi
    sleep 0.05
done
drain4_ms=$((($(date +%s%N) - drain4_start) / 1000000))
[ -n "$seen_zero4" ] || fail "node 4 did not reach 0 shards to leave within ${drain4_ms}ms"
shards_open 1
expect "$(open_shards_on_node 1 4)" "0" "open shards on drained node 4"
echo "   node 4 drained to 0 shards in ${drain4_ms}ms"

# Without --force, node remove 4 must refuse and show how long it still holds copies.
code=0
"$BIN" --server "$(url 1)" node remove 4 \
    > "$DIR/rem4-early.out" 2> "$DIR/rem4-early.err" || code=$?
expect "$code" 1 "early node remove 4 exit code (stderr: $(cat "$DIR/rem4-early.err"))"
grep -q "retained copies" "$DIR/rem4-early.err" \
    || fail "early node remove 4 refusal missing retained copies explanation: $(cat "$DIR/rem4-early.err")"
grep -q "trimmed in about " "$DIR/rem4-early.err" \
    || fail "early node remove 4 refusal missing copy lifetime duration: $(cat "$DIR/rem4-early.err")"
sed 's/^/   /' "$DIR/rem4-early.err"

# Shorten retention just above the default 2-minute dedup window (122s > 120s).
RET_OUT=$(client 1 config set --retention 122s --force)
echo "   $RET_OUT"
CFG_RET=$(client 1 config get)
printf '%s\n' "$CFG_RET" | grep -qx "retention: 2m2s" \
    || fail "config get did not show retention: 2m2s: $CFG_RET"

# Wait for marks and retention trimming to clear node 4's retained copies.
trim_wait_start=$(date +%s)
copies_gone=""
for iter in $(seq 1 150); do
    dcode=0
    "$BIN" --server "$(url 1)" node remove 4 --dry-run \
        > "$DIR/rem4-dry.out" 2> "$DIR/rem4-dry.err" || dcode=$?
    if [ "$dcode" -eq 0 ]; then
        copies_gone=yes
        break
    fi
    if [ $((iter % 15)) -eq 1 ]; then
        elapsed=$(($(date +%s) - trim_wait_start))
        rem_line=$(grep "trimmed in about " "$DIR/rem4-dry.err" | head -n 1 || cat "$DIR/rem4-dry.err")
        echo "   waiting for node 4 copies to trim (${elapsed}s elapsed): $rem_line"
    fi
    sleep 2
done
trim_wait_s=$(($(date +%s) - trim_wait_start))
[ -n "$copies_gone" ] \
    || fail "node 4 copies did not trim within ${trim_wait_s}s; last refusal: $(cat "$DIR/rem4-dry.err")"
expect "$(head -n 1 "$DIR/rem4-dry.out")" "dry run: nothing was changed" "node remove 4 --dry-run first line"
expect "$(node_col 1 4 3)" "draining" "node 4 state stayed draining after remove --dry-run"
echo "   node 4 copies trimmed after ${trim_wait_s}s; removing node 4 without --force"

REM4_OUT=$(client 1 --timeout 30s node remove 4)
echo "   $REM4_OUT"
expect "$(node_col 1 4 3)" "removed" "node 4 state after remove"
expect "$(node_col 1 4 4)" "no" "node 4 up column after remove"

# Node 4's process must exit on its own (non-zero) and log why it stopped.
pid4=$(cat "$DIR/pid4")
exited4=""
for _ in $(seq 1 200); do
    if ! kill -0 "$pid4" 2>/dev/null; then
        exited4=yes
        break
    fi
    sleep 0.1
done
[ -n "$exited4" ] || fail "removed node 4 process (pid $pid4) did not exit within 20s"
code4=0
{ wait "$pid4" || code4=$?; } 2> /dev/null
rm -f "$DIR/pid4"
[ "$code4" -ne 0 ] || fail "removed node 4 exited with 0, expected non-zero"
grep -q "an operator removed this node from the cluster" "$DIR/run4.log" \
    || fail "removed node 4 log did not explain removal: $(tail -n 20 "$DIR/run4.log")"
echo "   node 4 exited on its own (code=$code4): $(grep 'an operator removed this node from the cluster' "$DIR/run4.log" | tail -n 1)"

# Starting removed node 4 again must exit on its own (non-zero) with the same reason.
"$BIN" run --data "$DIR/n4" >> "$DIR/run4-restart.log" 2>&1 &
pid4_restart=$!
PIDS="$PIDS $pid4_restart"
echo "$pid4_restart" > "$DIR/pid4"
exited4_restart=""
for _ in $(seq 1 200); do
    if ! kill -0 "$pid4_restart" 2>/dev/null; then
        exited4_restart=yes
        break
    fi
    sleep 0.1
done
[ -n "$exited4_restart" ] \
    || fail "restarted removed node 4 process (pid $pid4_restart) did not exit within 20s"
code4_restart=0
{ wait "$pid4_restart" || code4_restart=$?; } 2> /dev/null
rm -f "$DIR/pid4"
[ "$code4_restart" -ne 0 ] || fail "restarted removed node 4 exited with 0, expected non-zero"
grep -q "an operator removed this node from the cluster" "$DIR/run4-restart.log" \
    || fail "restarted removed node 4 log did not explain removal: $(tail -n 20 "$DIR/run4-restart.log")"
echo "   restarted node 4 exited on its own (code=$code4_restart): $(grep 'an operator removed this node from the cluster' "$DIR/run4-restart.log" | tail -n 1)"

nodes_up 1 3
shards_open 1

# Raise retention back above the check duration so nothing trims mid-check,
# confirm uncounted=0 immediately after node 4 removal on all 3 surviving nodes,
# then publish fresh acknowledged records to all 4 queues and verify queue info,
# queue info --after, and queue list at every surviving node (1, 2, 3).
client 1 config set --retention 10m > /dev/null
for n in 1 2 3; do
    "$BIN" --server "$(url "$n")" --json queue list \
        > "$DIR/vq.pre.list.json" 2> "$DIR/vq.pre.list.err" \
        || fail "post-remove queue list --json at node $n failed: $(cat "$DIR/vq.pre.list.err")"
    [ ! -s "$DIR/vq.pre.list.err" ] \
        || fail "post-remove queue list --json unexpected stderr at node $n: $(cat "$DIR/vq.pre.list.err")"
    grep -q '"uncounted":0' "$DIR/vq.pre.list.json" \
        || fail "post-remove queue list at node $n had non-zero uncounted: $(cat "$DIR/vq.pre.list.json")"
    for s in 0 1 2 3; do
        q=$(cat "$DIR/q.$s")
        "$BIN" --server "$(url "$n")" queue info "$q" \
            > "$DIR/vq.pre.info.out" 2> "$DIR/vq.pre.info.err" \
            || fail "post-remove queue info $q at node $n failed: $(cat "$DIR/vq.pre.info.err")"
        [ ! -s "$DIR/vq.pre.info.err" ] \
            || fail "post-remove queue info $q unexpected stderr at node $n: $(cat "$DIR/vq.pre.info.err")"
        expect "$(awk '$1 == "uncounted:" { print $2 }' "$DIR/vq.pre.info.out")" "0" \
            "post-remove pre-pub queue info uncounted ($q, n$n)"
    done
done
for s in 0 1 2 3; do
    q=$(cat "$DIR/q.$s")
    for k in 1 2 3 4 5 6; do
        pnode=$(( (s + k) % 3 + 1 ))
        payload="post-remove-s${s}-m${k}"
        client "$pnode" pub "$q" "$payload" --id "$payload" > /dev/null
    done
done
verify_queues "post_remove" "1 2 3" "live" 6
echo "   verified queue info, queue info --after, and queue list across nodes 1..3 after node 4 removal (uncounted=0)"

echo "== metrics"
echo "   total acknowledged records: $total_acked"
echo "   drain 1 (node $DRAIN_NODE) duration to 0 shards: ${drain1_ms} ms"
echo "   rebalance 1 (after undrain of node $DRAIN_NODE) duration: ${rebal1_ms} ms"
echo "   drain 2 (node $OTHER_NODE) duration to 0 shards: ${drain2_ms} ms"
echo "   roles off (node 4 storage removed) duration: ${roles_off_ms} ms"
echo "   rebalance 2 (node 4 storage restored, weight 20) duration: ${rebal2_ms} ms"
echo "   block (node 4, non-voter) duration to 4 shards open: ${block4_ms} ms (read refused after ${read4_refuse_ms} ms)"
echo "   block (node $BLOCK_NODE, voter) duration to 4 shards open: ${block_ms} ms (read refused after ${read_refuse_ms} ms)"
echo "   drain 4 (node 4) duration to 0 shards: ${drain4_ms} ms"
echo "   node 4 copy trim wait at 122s retention: ${trim_wait_s} s"
echo "   voter demote (node 1) duration: ${demote_ms} ms"
echo "   voter promote (node 1) duration: ${promote_ms} ms"
echo "   max publish ack wait during a move: ${MOVE_MS} ms (phase=${MOVE_PHASE} node=${MOVE_NODE} shard=${MOVE_SHARD})"
echo "   max publish ack wait during voter change: ${VOTER_MS} ms (phase=${VOTER_PHASE} node=${VOTER_NODE} shard=${VOTER_SHARD})"
echo "   max publish ack wait overall: ${ALL_MS} ms (phase=${ALL_PHASE} node=${ALL_NODE} shard=${ALL_SHARD})"
echo "   max publish ack wait by phase:"
awk '
{
    ph = $2
    ms = $1 + 0
    if (!(ph in seen)) {
        order[++n] = ph
        seen[ph] = 1
        max[ph] = -1
    }
    if (ms >= max[ph]) {
        max[ph] = ms
        node[ph] = $3
        shard[ph] = $4
        msg[ph] = $5
    }
}
END {
    for (i = 1; i <= n; i++) {
        ph = order[i]
        printf "      %-16s %5d ms (node=%s shard=%s msg=%s)\n", ph, max[ph], node[ph], shard[ph], msg[ph]
    }
}' "$DIR/lat.all"
for s in 0 1 2 3; do
    sline=$(awk -v s="$s" '$2 ~ /^move:/ && $4 == s { if ($1 + 0 >= max) { max = $1 + 0; line = $0 } } END { if (line == "") print "0 none - - -"; else print line }' "$DIR/lat.all")
    smax=$(printf '%s\n' "$sline" | awk '{ print $1 }')
    sphase=$(printf '%s\n' "$sline" | awk '{ print $2 }')
    echo "   shard $s max move ack wait: ${smax} ms (phase=${sphase})"
done

if [ "$MOVE_MS" -gt 1000 ] && [ "$MOVE_SHARD" != "-" ]; then
    echo "WARNING: publish ack wait during a move exceeded 1000 ms on shard $MOVE_SHARD:" >&2
    "$BIN" --server "$(url 1)" shard info "$MOVE_SHARD" >&2 || true
fi

echo "== 10. local inspect (running node refused; stopped node with and without --verify-crc)"
# While node 3 is still running, local inspect must refuse both with and without --verify-crc.
lcode=0
env -u AUTOBUS_KEY "$BIN" local inspect --data "$DIR/n3" \
    > "$DIR/inspect-run.out" 2> "$DIR/inspect-run.err" || lcode=$?
expect "$lcode" 1 "local inspect on running node 3 exit code (stderr: $(cat "$DIR/inspect-run.err"))"
echo "   running node 3 refused local inspect: $(cat "$DIR/inspect-run.err")"

lcode=0
env -u AUTOBUS_KEY "$BIN" local inspect --data "$DIR/n3" --verify-crc \
    > "$DIR/inspect-run-crc.out" 2> "$DIR/inspect-run-crc.err" || lcode=$?
expect "$lcode" 1 "local inspect --verify-crc on running node 3 exit code (stderr: $(cat "$DIR/inspect-run-crc.err"))"

# Stop node 3 cleanly and run local inspect without --verify-crc, with --verify-crc, and as JSON.
stop 3 TERM 0

env -u AUTOBUS_KEY "$BIN" local inspect --data "$DIR/n3" \
    > "$DIR/inspect-fast.out" 2> "$DIR/inspect-fast.err" \
    || fail "local inspect on stopped node 3 failed: $(cat "$DIR/inspect-fast.err")"
grep -qx "node: 3" "$DIR/inspect-fast.out" \
    || fail "local inspect output missing node: 3: $(cat "$DIR/inspect-fast.out")"
grep -qx "stopped_cleanly: true" "$DIR/inspect-fast.out" \
    || fail "local inspect output missing stopped_cleanly: true: $(cat "$DIR/inspect-fast.out")"
grep -q "^registry_applied: " "$DIR/inspect-fast.out" \
    || fail "local inspect output missing registry_applied: $(cat "$DIR/inspect-fast.out")"
grep -q "^records: not read\." "$DIR/inspect-fast.out" \
    || fail "local inspect without --verify-crc did not note records not read: $(cat "$DIR/inspect-fast.out")"

env -u AUTOBUS_KEY "$BIN" local inspect --data "$DIR/n3" --verify-crc \
    > "$DIR/inspect-crc.out" 2> "$DIR/inspect-crc.err" \
    || fail "local inspect --verify-crc on stopped node 3 failed: $(cat "$DIR/inspect-crc.err")"
grep -qx "node: 3" "$DIR/inspect-crc.out" \
    || fail "local inspect --verify-crc missing node: 3: $(cat "$DIR/inspect-crc.out")"
grep -qx "stopped_cleanly: true" "$DIR/inspect-crc.out" \
    || fail "local inspect --verify-crc missing stopped_cleanly: true: $(cat "$DIR/inspect-crc.out")"
grep -qx "journal_torn_bytes: 0" "$DIR/inspect-crc.out" \
    || fail "local inspect --verify-crc reported torn journal bytes: $(cat "$DIR/inspect-crc.out")"
grep -qx "missing_files: -" "$DIR/inspect-crc.out" \
    || fail "local inspect --verify-crc reported missing files: $(cat "$DIR/inspect-crc.out")"
grep -qx "unknown_files: -" "$DIR/inspect-crc.out" \
    || fail "local inspect --verify-crc reported unknown files: $(cat "$DIR/inspect-crc.out")"
grep -qx "records: read and checked" "$DIR/inspect-crc.out" \
    || fail "local inspect --verify-crc missing records checked: $(cat "$DIR/inspect-crc.out")"
grep -q "^found " "$DIR/inspect-crc.out" \
    || fail "local inspect --verify-crc found no epochs: $(cat "$DIR/inspect-crc.out")"
if grep -qE "^(registry_refused:|registry_torn:)" "$DIR/inspect-crc.out"; then
    fail "local inspect --verify-crc reported registry issue: $(cat "$DIR/inspect-crc.out")"
fi
if grep -E "^file " "$DIR/inspect-crc.out" | grep -q "trouble:"; then
    fail "local inspect --verify-crc reported data file trouble: $(cat "$DIR/inspect-crc.out")"
fi
if grep -E "^next_start: " "$DIR/inspect-crc.out" \
    | grep -qv "^next_start: give back the space behind the end of file "; then
    fail "cleanly stopped node 3 unexpectedly needed repairs: $(cat "$DIR/inspect-crc.out")"
fi
if grep -E "^found " "$DIR/inspect-crc.out" | grep -qv "damaged=-"; then
    fail "local inspect --verify-crc reported damaged records: $(cat "$DIR/inspect-crc.out")"
fi

env -u AUTOBUS_KEY "$BIN" --json local inspect --data "$DIR/n3" --verify-crc \
    > "$DIR/inspect-crc.json" 2> "$DIR/inspect-crc-json.err" \
    || fail "local inspect --json --verify-crc failed: $(cat "$DIR/inspect-crc-json.err")"
grep -q '"node":3' "$DIR/inspect-crc.json" \
    || fail "local inspect --json missing node:3: $(cat "$DIR/inspect-crc.json")"
grep -q '"stopped_cleanly":true' "$DIR/inspect-crc.json" \
    || fail "local inspect --json missing stopped_cleanly:true: $(cat "$DIR/inspect-crc.json")"
grep -q '"checked":{' "$DIR/inspect-crc.json" \
    || fail "local inspect --json missing checked block: $(cat "$DIR/inspect-crc.json")"
echo "   stopped node 3 passed local inspect (headers-only, --verify-crc, and --json)"

echo "== stop"
stop 2 TERM 0
stop 1 TERM 0
echo "e2e-operator: ok"
