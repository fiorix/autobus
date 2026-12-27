#!/bin/sh
# End-to-end check of restoring an old copy of a node's data directory against
# three real nodes at replication 3:
#   1. Start three voters (nodes 1, 2, 3) at replication 3 with one shard and
#      publish initial acknowledged records to one queue.
#   2. Rest 35 s with no publish to that shard so all three disks record that
#      the epoch is quiet.
#   3. Copy node 1's data directory (`cp -a`) while node 1 is running.
#   4. Publish more acknowledged records in the same epoch.
#   5. Kill node 1 with SIGKILL, replace its data directory with the copy, and
#      start node 1 again.
#   6. Wait until the shard is open again, then read the queue from all three
#      nodes and verify every acknowledged record is either present with its
#      exact payload or covered by an explicit loss gap (and all three nodes
#      agree).
#   7. Repeat with a copy older than the epoch: copy node 1 while running, move
#      the shard to a new epoch by restarting node 2, publish acknowledged
#      records in the new epoch, kill node 1 with SIGKILL, swap in the copy,
#      start node 1, and verify all three nodes.
#   8. Repeat with SIGKILL for all three nodes at the same moment and all three
#      restarted:
#      8a. quiet-epoch copy on node 1, waiting past the flush interval so nodes
#          2 and 3 hold the new records on disk (every record must be kept).
#      8b. older-than-epoch copy on node 1, waiting past the flush interval so
#          nodes 2 and 3 hold the new records on disk (every record must be
#          kept).
#      8c. older-than-epoch copy on node 1, killing immediately before flush so
#          records lost on all disks must be reported by an explicit loss gap.
#
# Data directories are created under target/ so the store accepts the
# filesystem.
set -eu

cd "$(dirname "$0")/.."
for tool in awk sed grep diff cp mktemp wc; do
    command -v "$tool" > /dev/null || {
        echo "e2e: skipped, nothing was checked: $tool is not installed"
        exit 0
    }
done

if [ -n "${AUTOBUS_BIN:-}" ]; then
    BIN=$AUTOBUS_BIN
else
    cargo build --locked -p autobus
    BIN=$PWD/target/debug/autobus
fi
DIR=$(mktemp -d "$PWD/target/e2ecopy.XXXXXX")
BASE=${AUTOBUS_E2E_PORT:-17650}
QUEUE="copy-q"
PIDS=""

remove_pid() {
    rp_drop=$1
    rp_next=""
    for rp_p in $PIDS; do
        [ "$rp_p" = "$rp_drop" ] && continue
        rp_next="$rp_next $rp_p"
    done
    PIDS=$rp_next
}

cleanup() {
    for pid in $PIDS; do
        kill -KILL "$pid" 2>/dev/null || true
    done
    for n in 1 2 3; do
        if [ -f "$DIR/pid$n" ]; then
            pid=$(cat "$DIR/pid$n" 2>/dev/null || true)
            [ -n "$pid" ] && kill -KILL "$pid" 2>/dev/null || true
        fi
    done
    wait 2>/dev/null || true
    if [ "${AUTOBUS_E2E_KEEP_LOGS:-0}" = "1" ]; then
        echo "e2e-copy: kept logs under $DIR" >&2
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

dump_state() {
    echo "--- shard 0 info (node 2) ---" >&2
    "$BIN" --server "$(url 2)" --timeout 2s shard info 0 >&2 || true
    echo "--- node list (node 2) ---" >&2
    "$BIN" --server "$(url 2)" --timeout 2s node list >&2 || true
    for n in 1 2 3; do
        [ -f "$DIR/run$n.old" ] && tail -n 20 "$DIR/run$n.old" | sed "s/^/node $n (old): /" >&2
        [ -f "$DIR/run$n.log" ] && tail -n 30 "$DIR/run$n.log" | sed "s/^/node $n: /" >&2
    done
}

fail() {
    echo "e2e-copy: FAILED: $1" >&2
    dump_state
    exit 1
}

client() {
    node=$1
    shift
    "$BIN" --server "$(url "$node")" "$@" 2> "$DIR/client.err" \
        || fail "autobus $* at node $node: exit $?: $(cat "$DIR/client.err")"
}

json_str() {
    printf '%s\n' "$1" | sed -n "s/.*\"$2\":\"\\([^\"]*\\)\".*/\\1/p"
}

launch() {
    ln_n=$1
    "$BIN" run --data "$DIR/n$ln_n" >> "$DIR/run$ln_n.log" 2>&1 &
    ln_pid=$!
    PIDS="$PIDS $ln_pid"
    echo "$ln_pid" > "$DIR/pid$ln_n"
}

wait_ready() {
    wr_n=$1
    wr_pid=$(cat "$DIR/pid$wr_n")
    for _ in $(seq 1 300); do
        if grep -q "listening on" "$DIR/run$wr_n.log" \
            && "$BIN" --server "$(url "$wr_n")" --timeout 2s info > /dev/null 2>&1; then
            return 0
        fi
        kill -0 "$wr_pid" 2>/dev/null || fail "node $wr_n exited while starting: $(cat "$DIR/run$wr_n.log")"
        sleep 0.1
    done
    fail "node $wr_n did not start serving"
}

start() {
    launch "$1"
    wait_ready "$1"
}

stop() {
    st_n=$1
    st_sig=$2
    st_want=$3
    st_pid=$(cat "$DIR/pid$st_n")
    kill "-$st_sig" "$st_pid"
    st_code=0
    { wait "$st_pid" || st_code=$?; } 2> /dev/null
    remove_pid "$st_pid"
    rm -f "$DIR/pid$st_n"
    if [ -f "$DIR/run$st_n.log" ]; then
        cat "$DIR/run$st_n.log" >> "$DIR/run$st_n.old"
        : > "$DIR/run$st_n.log"
    fi
    if [ -n "$st_want" ]; then
        [ "$st_code" = "$st_want" ] || fail "node $st_n ended with $st_code after SIG$st_sig, expected $st_want"
    fi
}

join() {
    jn_n=$1
    jn_seed=$2
    "$BIN" join --data "$DIR/n$jn_n" --seed "$(url "$jn_seed")" --advertise "$(url "$jn_n")" \
        --listen "127.0.0.1:$((BASE + jn_n))" --token-file "$DIR/token" \
        2> "$DIR/join$jn_n.log" || fail "join node $jn_n: $(cat "$DIR/join$jn_n.log")"
}

nodes_up() {
    for _ in $(seq 1 300); do
        up=$("$BIN" --server "$(url "$1")" --timeout 2s node list 2> /dev/null \
            | awk -F '\t' 'NR > 1 && $4 == "yes"' | wc -l | tr -d ' ')
        [ "$up" = "$2" ] && return 0
        sleep 0.1
    done
    fail "node $1 does not see $2 nodes up: $("$BIN" --server "$(url "$1")" node list 2>&1)"
}

wait_voters() {
    wv_node=$1
    wv_want=$2
    for _ in $(seq 1 300); do
        got=$("$BIN" --server "$(url "$wv_node")" --timeout 2s info 2> /dev/null \
            | awk '$1 == "voter_replicas:" { print $2 }')
        [ "$got" = "$wv_want" ] && return 0
        sleep 0.1
    done
    fail "voters at node $wv_node stayed '$got', expected '$wv_want'"
}

shards_open() {
    for _ in $(seq 1 300); do
        open=$("$BIN" --server "$(url "$1")" --timeout 2s shard list 2> /dev/null \
            | awk -F '\t' 'NR > 1 && $3 == "open" && $4 == "0"' | wc -l | tr -d ' ')
        [ "$open" = "1" ] && return 0
        sleep 0.1
    done
    fail "shard 0 did not open with 0 unresolved epochs: $("$BIN" --server "$(url "$1")" shard list 2>&1)"
}

open_epoch_num() {
    client "$1" --json shard info 0 \
        | awk '{ gsub(/\{"generation":"/, "\n{\"generation\":\""); print }' \
        | grep '"phase":"open"' \
        | sed -n 's/.*"epoch":\([0-9][0-9]*\).*/\1/p' \
        | tail -n 1
}

# Publishes $3 records via node $1 with prefix $2, optionally asserting epoch $4.
# Publishes without --id because after a loss gap a shard accepts no ID until
# the dedup window has passed.
publish_batch() {
    pb_node=$1
    pb_prefix=$2
    pb_count=$3
    pb_want_ep=${4:-}
    pb_i=0
    while [ "$pb_i" -lt "$pb_count" ]; do
        pb_i=$((pb_i + 1))
        pb_payload="${pb_prefix}-${pb_i}"
        pb_json=$(client "$pb_node" --json pub "$QUEUE" "$pb_payload")
        pb_cur=$(json_str "$pb_json" cursor)
        [ -n "$pb_cur" ] || fail "publish $pb_payload returned no cursor: $pb_json"
        if [ -n "$pb_want_ep" ]; then
            pb_ep=$(printf '%s\n' "$pb_cur" | cut -d: -f2)
            [ "$pb_ep" = "$pb_want_ep" ] \
                || fail "publish $pb_payload landed at epoch $pb_ep ($pb_cur), expected epoch $pb_want_ep"
        fi
        printf '%s\t%s\n' "$pb_cur" "$pb_payload" >> "$DIR/acked"
    done
}

# Reads $QUEUE at every node (1, 2, 3) and asserts that every acknowledged
# record in $DIR/acked is either present with exact payload or covered by an
# explicit loss gap, with no duplicates, out-of-order records, or node
# disagreements. When $2 is "all-kept", also demands gapped=0 so no
# acknowledged record may be lost in a gap. Prints a summary line per node.
verify_all_nodes() {
    va_tag=$1
    va_mode=${2:-allow-gap}
    va_req_kept=0
    [ "$va_mode" = "all-kept" ] && va_req_kept=1
    for n in 1 2 3; do
        "$BIN" --server "$(url "$n")" read "$QUEUE" --format jsonl \
            > "$DIR/read.${va_tag}.n${n}.jsonl" 2> "$DIR/read.${va_tag}.n${n}.err" \
            || fail "read $QUEUE at node $n ($va_tag) failed: $(cat "$DIR/read.${va_tag}.n${n}.err")"

        summary=$(awk -v ack_file="$DIR/acked" -v req_kept="$va_req_kept" '
        function parse_cursor(c, out,    parts) {
            split(c, parts, ":")
            out["gen"] = parts[1]
            out["ep"] = parts[2] + 0
            out["off"] = (parts[3] == "end" ? 999999999999 : parts[3] + 0)
        }
        function cmp_pos(ep1, off1, ep2, off2) {
            if (ep1 != ep2) return (ep1 < ep2 ? -1 : 1)
            if (off1 != off2) return (off1 < off2 ? -1 : 1)
            return 0
        }
        function extract_str(line, key,    pat, s, i) {
            pat = "\"" key "\":\""
            i = index(line, pat)
            if (i == 0) return ""
            s = substr(line, i + length(pat))
            i = index(s, "\"")
            if (i == 0) return ""
            return substr(s, 1, i - 1)
        }
        BEGIN {
            ack_n = 0
            while ((getline line < ack_file) > 0) {
                tab = index(line, "\t")
                if (tab == 0) continue
                ack_n++
                ack_cur[ack_n] = substr(line, 1, tab - 1)
                ack_data[ack_n] = substr(line, tab + 1)
                parse_cursor(ack_cur[ack_n], p)
                ack_ep[ack_n] = p["ep"]
                ack_off[ack_n] = p["off"]
            }
            close(ack_file)
            prev_ep = -1
            prev_off = -1
            gap_n = 0
        }
        {
            kind = extract_str($0, "type")
            if (kind == "record") {
                cur = extract_str($0, "cursor")
                data = extract_str($0, "data")
                parse_cursor(cur, p)
                if (cur in seen_cur) {
                    printf("duplicate cursor %s\n", cur) > "/dev/stderr"
                    exit 1
                }
                if (prev_ep >= 0 && cmp_pos(p["ep"], p["off"], prev_ep, prev_off) <= 0) {
                    printf("record %s out of order after %d:%d\n", cur, prev_ep, prev_off) > "/dev/stderr"
                    exit 1
                }
                seen_cur[cur] = data
                prev_ep = p["ep"]
                prev_off = p["off"]
            } else if (kind == "gap") {
                gkind = extract_str($0, "gap")
                na = extract_str($0, "next_after")
                if (gkind != "loss") {
                    printf("unexpected non-loss gap: %s\n", $0) > "/dev/stderr"
                    exit 1
                }
                parse_cursor(na, p)
                gap_n++
                gap_start_ep[gap_n] = prev_ep
                gap_start_off[gap_n] = prev_off
                gap_end_ep[gap_n] = p["ep"]
                gap_end_off[gap_n] = p["off"]
                prev_ep = p["ep"]
                prev_off = p["off"]
            }
        }
        END {
            present = 0
            gapped = 0
            missing_n = 0
            missing_list = ""
            for (i = 1; i <= ack_n; i++) {
                c = ack_cur[i]
                if (c in seen_cur) {
                    if (seen_cur[c] != ack_data[i]) {
                        printf("payload mismatch at %s: expected %s got %s\n", c, ack_data[i], seen_cur[c]) > "/dev/stderr"
                        exit 1
                    }
                    present++
                } else {
                    covered = 0
                    for (g = 1; g <= gap_n; g++) {
                        after_start = (gap_start_ep[g] < 0 || cmp_pos(ack_ep[i], ack_off[i], gap_start_ep[g], gap_start_off[g]) > 0)
                        before_end = (cmp_pos(ack_ep[i], ack_off[i], gap_end_ep[g], gap_end_off[g]) <= 0)
                        if (after_start && before_end) {
                            covered = 1
                            break
                        }
                    }
                    if (!covered) {
                        missing_n++
                        if (missing_n <= 6) {
                            missing_list = missing_list (missing_n > 1 ? ", " : "") c "(" ack_data[i] ")"
                        }
                    } else {
                        gapped++
                    }
                }
            }
            if (missing_n > 0) {
                printf("%d acknowledged record(s) missing without a loss gap (acked=%d present=%d gapped=%d gaps=%d): %s\n",
                    missing_n, ack_n, present, gapped, gap_n, missing_list) > "/dev/stderr"
                exit 1
            }
            if (req_kept && gapped > 0) {
                printf("%d acknowledged record(s) lost in a gap when all had to be kept (acked=%d present=%d gapped=%d gaps=%d)\n",
                    gapped, ack_n, present, gapped, gap_n) > "/dev/stderr"
                exit 1
            }
            if (gapped > 0) {
                outcome = "loss told by gap"
            } else if (gap_n > 0) {
                outcome = "all kept, trailing loss gap"
            } else {
                outcome = "all kept"
            }
            printf("acked=%d present=%d gapped=%d gaps=%d (%s)", ack_n, present, gapped, gap_n, outcome)
        }' "$DIR/read.${va_tag}.n${n}.jsonl") \
            || fail "verify ($va_tag) failed at node $n"
        echo "   node $n: $summary"
    done
    for n in 2 3; do
        diff -u "$DIR/read.${va_tag}.n1.jsonl" "$DIR/read.${va_tag}.n${n}.jsonl" \
            || fail "node 1 and node $n disagree on $QUEUE ($va_tag)"
    done
}

echo "== 1. setup: three voters (1, 2, 3), replication 3, one shard, initial records"
"$BIN" init --data "$DIR/n1" --advertise "$(url 1)" --admin-key-out "$DIR/admin.nk" \
    --listen "127.0.0.1:$((BASE + 1))" --shards 1 --replication 3 2> "$DIR/init.log" \
    || fail "init: $(cat "$DIR/init.log")"
export AUTOBUS_KEY="$DIR/admin.nk"
start 1
nodes_up 1 1

(umask 077 && : > "$DIR/token")
client 1 token create --ttl 10m --uses 2 > "$DIR/token"
join 2 1
start 2
join 3 1
start 3
nodes_up 1 3
client 1 node promote 2 3 > /dev/null
wait_voters 3 "1,2,3"
shards_open 1

: > "$DIR/acked"
EP1=$(open_epoch_num 1)
publish_batch 1 "quiet-pre" 4 "$EP1"
echo "   published 4 records in epoch $EP1"

echo "== 2. rest 35 s without publishes so disks record that epoch $EP1 is quiet"
sleep 35

echo "== 3. copy node 1 data directory while running"
cp -a "$DIR/n1" "$DIR/n1-copy-quiet"

echo "== 4. publish more acknowledged records in epoch $EP1"
publish_batch 1 "quiet-post" 4 "$EP1"
echo "   published 4 more records in epoch $EP1 (total acked: $(wc -l < "$DIR/acked" | tr -d ' '))"

echo "== 5. kill -9 node 1, swap in quiet-epoch copy, restart node 1"
stop 1 KILL 137
mv "$DIR/n1" "$DIR/n1-orig-quiet"
mv "$DIR/n1-copy-quiet" "$DIR/n1"
start 1
nodes_up 1 3
shards_open 1

echo "== 6. verify quiet-epoch copy across all three nodes"
verify_all_nodes "quiet-copy" "all-kept"

echo "== 7. copy older than the epoch: copy node 1, move to new epoch, publish, kill -9 node 1, swap copy"
cp -a "$DIR/n1" "$DIR/n1-copy-old-ep"
EP_BEFORE7=$(open_epoch_num 1)
stop 2 TERM 0
start 2
nodes_up 1 3
shards_open 1
EP7=$(open_epoch_num 1)
[ "$EP7" -gt "$EP_BEFORE7" ] || fail "shard 0 epoch did not advance after restarting node 2 ($EP_BEFORE7 -> $EP7)"
publish_batch 1 "old-ep-post" 4 "$EP7"
echo "   moved shard 0 to epoch $EP7 and published 4 records (total acked: $(wc -l < "$DIR/acked" | tr -d ' '))"

stop 1 KILL 137
mv "$DIR/n1" "$DIR/n1-orig-old-ep"
mv "$DIR/n1-copy-old-ep" "$DIR/n1"
start 1
nodes_up 1 3
shards_open 1
verify_all_nodes "old-epoch-copy" "all-kept"

kill_all_swap_and_restart() {
    ka_orig=$1
    ka_copy=$2
    ka_p1=$(cat "$DIR/pid1")
    ka_p2=$(cat "$DIR/pid2")
    ka_p3=$(cat "$DIR/pid3")
    kill -KILL "$ka_p1" "$ka_p2" "$ka_p3"
    for n in 1 2 3; do
        ka_pid=$(cat "$DIR/pid$n")
        { wait "$ka_pid" || true; } 2> /dev/null
        remove_pid "$ka_pid"
        rm -f "$DIR/pid$n"
        if [ -f "$DIR/run$n.log" ]; then
            cat "$DIR/run$n.log" >> "$DIR/run$n.old"
            : > "$DIR/run$n.log"
        fi
    done
    mv "$DIR/n1" "$DIR/$ka_orig"
    mv "$DIR/$ka_copy" "$DIR/n1"
    for n in 1 2 3; do
        launch "$n"
    done
    for n in 1 2 3; do
        wait_ready "$n"
    done
    nodes_up 1 3
    shards_open 1
}

echo "== 8a. kill -9 all three at once with a quiet-epoch copy on node 1 after flush, start all three back"
EP8A=$(open_epoch_num 1)
publish_batch 1 "all3-quiet-pre" 4 "$EP8A"
echo "   published 4 records in epoch $EP8A; resting 35 s so disks record that epoch $EP8A is quiet"
sleep 35
cp -a "$DIR/n1" "$DIR/n1-copy-all3-quiet"
publish_batch 1 "all3-quiet-post" 4 "$EP8A"
echo "   published 4 more records in epoch $EP8A (total acked: $(wc -l < "$DIR/acked" | tr -d ' '))"
# Storage flushes buffered writes every 1 s (flush_interval), and open-epoch
# disk flush progress is not exposed externally; wait 3 s so nodes 2 and 3 have
# the four records synced on disk while the epoch is still open (quiesce is 30 s).
sleep 3
kill_all_swap_and_restart "n1-orig-all3-quiet" "n1-copy-all3-quiet"
verify_all_nodes "all3-quiet-flushed-kill9" "all-kept"

echo "== 8b. kill -9 all three at once with an older-than-epoch copy on node 1 after flush, start all three back"
cp -a "$DIR/n1" "$DIR/n1-copy-all3-old-ep"
EP_BEFORE8B=$(open_epoch_num 1)
stop 2 TERM 0
start 2
nodes_up 1 3
shards_open 1
EP8B=$(open_epoch_num 1)
[ "$EP8B" -gt "$EP_BEFORE8B" ] || fail "shard 0 epoch did not advance for step 8b ($EP_BEFORE8B -> $EP8B)"
publish_batch 1 "all3-old-ep-post" 4 "$EP8B"
echo "   moved shard 0 to epoch $EP8B and published 4 records (total acked: $(wc -l < "$DIR/acked" | tr -d ' '))"
# Wait 3 s past flush_interval (1 s) so nodes 2 and 3 hold epoch $EP8B on disk
# before SIGKILL; no external command exposes open-epoch replica flush progress.
sleep 3
kill_all_swap_and_restart "n1-orig-all3-old-ep" "n1-copy-all3-old-ep"
verify_all_nodes "all3-old-ep-flushed-kill9" "all-kept"

echo "== 8c. kill -9 all three at once immediately with an older-than-epoch copy on node 1, start all three back"
cp -a "$DIR/n1" "$DIR/n1-copy-all3-immediate"
EP_BEFORE8C=$(open_epoch_num 1)
stop 2 TERM 0
start 2
nodes_up 1 3
shards_open 1
EP8C=$(open_epoch_num 1)
[ "$EP8C" -gt "$EP_BEFORE8C" ] || fail "shard 0 epoch did not advance for step 8c ($EP_BEFORE8C -> $EP8C)"
publish_batch 1 "all3-immediate-post" 4 "$EP8C"
echo "   moved shard 0 to epoch $EP8C and published 4 records (total acked: $(wc -l < "$DIR/acked" | tr -d ' '))"
kill_all_swap_and_restart "n1-orig-all3-immediate" "n1-copy-all3-immediate"
verify_all_nodes "all3-immediate-kill9" "allow-gap"

echo "e2e-copy: ok"
