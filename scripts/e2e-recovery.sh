#!/bin/sh
# End-to-end check of disaster recovery for voter majority loss with five real
# nodes at three replicas per epoch:
#   1. Five nodes (1, 2, 3 vote; 4, 5 do not) at replication 3. Voter 2
#      restarts once so its last boot in `node list` advances past its
#      earlier epoch incarnation. Publishers run on four queues (one per
#      shard), two with message IDs and two without, recording every
#      acknowledged cursor and payload. A client key is added, used and
#      revoked, and node 5 is drained so both states must carry over.
#   2. Nodes 1 and 2 are killed with SIGKILL while publishers run, and their
#      directories are removed (destroyed). Surviving nodes 3, 4 and 5 lose
#      quorum, turn clients away, and cannot decide anything.
#   3. Nodes 3, 4 and 5 are stopped cleanly. `local inspect --verify-crc` runs
#      on each, and `local snapshot-export` exports from the one with the
#      highest applied slot.
#   4. `local recover-cluster prepare` builds the new generation for voters
#      3,4,5 with 1,2 declared destroyed. Refusals are checked with reasons:
#      a bundle for a destroyed voter (both prepare and install), install on a
#      running node, install on a node of another cluster, a corrupted byte in
#      the bundle, and a second prepare in the same directory.
#   5. `local recover-cluster install` runs on 3, 4 and 5; one install is cut
#      off with SIGKILL at random moments several times and repeated until it
#      reports repeat=true.
#   6. Nodes 3, 4 and 5 start in the new generation. Revoked key and drained
#      state carry over; old acknowledged records are read back at their old
#      cursors in order and once, with any unrecoverable suffix inside an
#      explicit loss gap (never silent), followed by one cluster_recovery gap
#      at <new_gen>:0:0 per shard before new records. Publishes without message
#      IDs proceed immediately while publishes with message IDs wait for the
#      post-recovery dedup hold window.
#   7. A pre-install copy of node 4 starts on another port: it fails to peer
#      with the new cluster, logs recovery generation mismatch, and stays
#      unready.
#
# Three recovery policy points in step 6 are each isolated in a single function
# reflecting the current design (design.md), so each can be switched in one
# place if the policy changes:
#   - admit_clients_after_recovery       (whether clients wait for an admin)
#   - resolve_destroyed_nodes_for_shards (per-shard force-end vs once for all)
#   - verify_tail_records_policy         (commit prefix vs all-replica tail)
#
# The data directories must be on a filesystem the store accepts, so they are
# created under target/ and not under /tmp.
set -eu

cd "$(dirname "$0")/.."
if [ -n "${AUTOBUS_BIN:-}" ]; then
    BIN=$AUTOBUS_BIN
else
    cargo build --locked -p autobus
    BIN=$PWD/target/debug/autobus
fi
DIR=$(mktemp -d "$PWD/target/e2e-rec.XXXXXX")
BASE=${AUTOBUS_E2E_PORT:-17610}
WAIT_ID_HOLD=${AUTOBUS_E2E_WAIT_ID_HOLD:-1}
PIDS=""
PUB_PIDS=""
FEEDER_PIDS=""

cleanup() {
    : > "$DIR/stop_pubs" 2>/dev/null || true
    for pid in $FEEDER_PIDS $PUB_PIDS $PIDS; do
        kill -KILL "$pid" 2>/dev/null || true
    done
    for tag in 1 2 3 4 5 other old4; do
        if [ -f "$DIR/pid_$tag" ]; then
            pid=$(cat "$DIR/pid_$tag" 2>/dev/null || true)
            [ -n "$pid" ] && kill -KILL "$pid" 2>/dev/null || true
        fi
    done
    wait 2>/dev/null || true
    if [ "${AUTOBUS_E2E_KEEP_LOGS:-0}" = "1" ]; then
        echo "e2e-recovery: kept logs under $DIR" >&2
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

dump_logs() {
    for n in 1 2 3 4 5; do
        [ -f "$DIR/run$n.old" ] && tail -n 30 "$DIR/run$n.old" | sed "s/^/node $n (old): /" >&2
        [ -f "$DIR/run$n.log" ] && tail -n 40 "$DIR/run$n.log" | sed "s/^/node $n: /" >&2
    done
    [ -f "$DIR/run_old4.log" ] && tail -n 30 "$DIR/run_old4.log" | sed "s/^/node 4 (old-gen copy): /" >&2
    for s in 0 1 2 3; do
        [ -f "$DIR/pub$s.err" ] && [ -s "$DIR/pub$s.err" ] && tail -n 20 "$DIR/pub$s.err" | sed "s/^/pub shard $s: /" >&2
    done
}

fail() {
    echo "e2e-recovery: FAILED: $1" >&2
    dump_logs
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
#   3=STATE 4=UP 5=VOTER 6=ROLES 7=WEIGHT 9=BOOT 13=FULL 14=TO_LEAVE
node_col() {
    "$BIN" --server "$(url "$1")" node list 2> /dev/null \
        | awk -F '\t' -v n="$2" -v col="$3" 'NR > 1 && $1 == n { print $col }'
}

# Starts node $1 and waits until it serves `info`.
start_node() {
    sn_n=$1
    "$BIN" run --data "$DIR/n$sn_n" >> "$DIR/run$sn_n.log" 2>&1 &
    sn_pid=$!
    PIDS="$PIDS $sn_pid"
    echo "$sn_pid" > "$DIR/pid_$sn_n"
    for _ in $(seq 1 300); do
        if grep -q "listening on" "$DIR/run$sn_n.log" \
            && "$BIN" --server "$(url "$sn_n")" --timeout 2s info > /dev/null 2>&1; then
            return 0
        fi
        kill -0 "$sn_pid" 2>/dev/null || fail "node $sn_n exited while starting"
        sleep 0.1
    done
    fail "node $sn_n did not start serving"
}

# Starts node $1 in the background without waiting for client readiness (used
# when starting a new generation before a majority of its voters are up).
launch_node() {
    ln_n=$1
    "$BIN" run --data "$DIR/n$ln_n" >> "$DIR/run$ln_n.log" 2>&1 &
    ln_pid=$!
    PIDS="$PIDS $ln_pid"
    echo "$ln_pid" > "$DIR/pid_$ln_n"
}

wait_node_ready() {
    wn_n=$1
    wn_pid=$(cat "$DIR/pid_$wn_n")
    for _ in $(seq 1 400); do
        if grep -q "listening on" "$DIR/run$wn_n.log" \
            && "$BIN" --server "$(url "$wn_n")" --timeout 2s info > /dev/null 2>&1; then
            return 0
        fi
        kill -0 "$wn_pid" 2>/dev/null || fail "node $wn_n exited before becoming ready"
        sleep 0.1
    done
    fail "node $wn_n did not become ready"
}

stop_node() {
    st_n=$1
    st_sig=$2
    st_want=$3
    st_pid=$(cat "$DIR/pid_$st_n")
    kill "-$st_sig" "$st_pid"
    st_code=0
    { wait "$st_pid" || st_code=$?; } 2> /dev/null
    rm -f "$DIR/pid_$st_n"
    if [ -f "$DIR/run$st_n.log" ]; then
        cat "$DIR/run$st_n.log" >> "$DIR/run$st_n.old"
        : > "$DIR/run$st_n.log"
    fi
    if [ -n "$st_want" ]; then
        [ "$st_code" = "$st_want" ] || fail "node $st_n ended with $st_code after SIG$st_sig, expected $st_want"
    fi
}

join_node() {
    jn_n=$1
    jn_seed=$2
    shift 2
    "$BIN" join --data "$DIR/n$jn_n" --seed "$(url "$jn_seed")" --advertise "$(url "$jn_n")" \
        --listen "127.0.0.1:$((BASE + jn_n))" --token-file "$DIR/token" "$@" \
        2> "$DIR/join$jn_n.log" || fail "join node $jn_n: $(cat "$DIR/join$jn_n.log")"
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

wait_voters() {
    wv_node=$1
    wv_want=$2
    for _ in $(seq 1 400); do
        got=$("$BIN" --server "$(url "$wv_node")" info 2> /dev/null | awk '$1 == "voters:" { print $2 }')
        [ "$got" = "$wv_want" ] && return 0
        sleep 0.1
    done
    fail "voters at node $wv_node stayed '$got', expected '$wv_want': $("$BIN" --server "$(url "$wv_node")" info 2>&1)"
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

# Copies $1 to $2 with byte at 0-based offset $3 replaced by a different byte.
flip_byte() {
    fb_src=$1
    fb_dst=$2
    fb_off=$3
    fb_cur=$(dd if="$fb_src" bs=1 skip="$fb_off" count=1 2>/dev/null | od -An -tu1 | tr -d ' \n')
    [ -n "$fb_cur" ] || fail "could not read byte $fb_off of $fb_src"
    if [ "$fb_cur" -eq 65 ]; then
        fb_new='\102'
    else
        fb_new='\101'
    fi
    dd if="$fb_src" of="$fb_dst" bs=1 count="$fb_off" 2>/dev/null
    # shellcheck disable=SC2059
    printf "$fb_new" >> "$fb_dst"
    dd if="$fb_src" bs=1 skip="$((fb_off + 1))" 2>/dev/null >> "$fb_dst"
}

# Extracts JSON string field $2 from single-line JSON $1.
json_str() {
    printf '%s\n' "$1" | sed -n "s/.*\"$2\":\"\\([^\"]*\\)\".*/\\1/p"
}

# Extracts JSON numeric field $2 from single-line JSON $1.
json_num() {
    printf '%s\n' "$1" | sed -n "s/.*\"$2\":\\([0-9][0-9]*\\).*/\\1/p"
}

# Starts a streaming publisher WITH message IDs (`pub --lines --json`) on node
# $1 for queue $2 (shard $3). Every acknowledged line appends `<cursor>\t<data>`
# to `$DIR/acked.$3`.
start_pub_with_id() {
    sp_node=$1
    sp_queue=$2
    sp_shard=$3
    mkfifo "$DIR/in.$sp_shard" "$DIR/out.$sp_shard"
    "$BIN" --server "$(url "$sp_node")" pub "$sp_queue" --lines --json --retry-timeout 4s \
        < "$DIR/in.$sp_shard" > "$DIR/out.$sp_shard" 2> "$DIR/pub$sp_shard.err" &
    sp_pid=$!
    PUB_PIDS="$PUB_PIDS $sp_pid"
    echo "$sp_pid" > "$DIR/pubpid.$sp_shard"

    (
        exec 3> "$DIR/in.$sp_shard"
        exec 4< "$DIR/out.$sp_shard"
        seq_no=0
        while [ ! -f "$DIR/stop_pubs" ]; do
            seq_no=$((seq_no + 1))
            payload="rec-id-s${sp_shard}-m${seq_no}"
            printf '%s\n' "$payload" >&3 || break
            if ! IFS= read -r ack <&4; then
                break
            fi
            cur=$(printf '%s\n' "$ack" | sed -n 's/.*"cursor":"\([^"]*\)".*/\1/p')
            if [ -n "$cur" ]; then
                printf '%s\t%s\n' "$cur" "$payload" >> "$DIR/acked.$sp_shard"
            fi
            sleep 0.02
        done
        exec 3>&-
        exec 4<&-
    ) &
    sp_fpid=$!
    FEEDER_PIDS="$FEEDER_PIDS $sp_fpid"
    echo "$sp_fpid" > "$DIR/feederpid.$sp_shard"
}

# Starts a single-record publisher WITHOUT message IDs on node $1 for queue $2
# (shard $3). Every acknowledged publish appends `<cursor>\t<data>` to
# `$DIR/acked.$3`.
start_pub_no_id() {
    sn_node=$1
    sn_queue=$2
    sn_shard=$3
    (
        seq_no=0
        while [ ! -f "$DIR/stop_pubs" ]; do
            seq_no=$((seq_no + 1))
            payload="rec-noid-s${sn_shard}-m${seq_no}"
            if ack=$("$BIN" --server "$(url "$sn_node")" --json --timeout 2s \
                pub "$sn_queue" "$payload" --retry-timeout 2s 2>> "$DIR/pub$sn_shard.err"); then
                cur=$(printf '%s\n' "$ack" | sed -n 's/.*"cursor":"\([^"]*\)".*/\1/p')
                if [ -n "$cur" ]; then
                    printf '%s\t%s\n' "$cur" "$payload" >> "$DIR/acked.$sn_shard"
                fi
            fi
            sleep 0.02
        done
    ) &
    sn_fpid=$!
    FEEDER_PIDS="$FEEDER_PIDS $sn_fpid"
    echo "$sn_fpid" > "$DIR/feederpid.$sn_shard"
}

stop_publishers_after_disaster() {
    : > "$DIR/stop_pubs"
    for s in 0 1 2 3; do
        if [ -f "$DIR/pubpid.$s" ]; then
            ppid=$(cat "$DIR/pubpid.$s")
            kill -TERM "$ppid" 2>/dev/null || true
        fi
    done
    for s in 0 1 2 3; do
        if [ -f "$DIR/feederpid.$s" ]; then
            fpid=$(cat "$DIR/feederpid.$s")
            kill -TERM "$fpid" 2>/dev/null || true
        fi
    done
    sleep 0.2
    for s in 0 1 2 3; do
        for pf in "$DIR/pubpid.$s" "$DIR/feederpid.$s"; do
            if [ -f "$pf" ]; then
                pid=$(cat "$pf")
                kill -KILL "$pid" 2>/dev/null || true
                wait "$pid" 2>/dev/null || true
            fi
        done
    done
}

# ---------------------------------------------------------------------------
# Whether clients wait for an administrator after a recovery. The design has
# them wait for nothing beyond voter majority; the administrator checks the
# carried-over revoked key and drained node while clients are admitted. If
# clients wait for an explicit unlock command, check here that non-admin
# clients receive 503 until that command runs.
# ---------------------------------------------------------------------------
admit_clients_after_recovery() {
    # Verify revoked key stayed revoked on all three surviving nodes.
    if client 3 key list | grep -q "$REVOKED_PUBKEY"; then
        fail "active key list still contained revoked key $REVOKED_PUBKEY after recovery"
    fi
    client 3 key list --all \
        | awk -F '\t' -v k="$REVOKED_PUBKEY" 'NR > 1 && $1 == k && $2 == "revoked" { ok = 1 } END { exit(ok ? 0 : 1) }' \
        || fail "key list --all missing revoked key $REVOKED_PUBKEY after recovery"
    for n in 3 4 5; do
        rk_code=0
        "$BIN" --server "$(url "$n")" --key "$DIR/revoked.nk" --timeout 2s info \
            > /dev/null 2> "$DIR/post-rev-info-$n.err" || rk_code=$?
        expect "$rk_code" 4 "revoked key info at recovered node $n (stderr: $(cat "$DIR/post-rev-info-$n.err"))"

        rk_code=0
        "$BIN" --server "$(url "$n")" --key "$DIR/revoked.nk" --timeout 2s read "$Q0" --limit 1 \
            > /dev/null 2> "$DIR/post-rev-read-$n.err" || rk_code=$?
        expect "$rk_code" 4 "revoked key read at recovered node $n (stderr: $(cat "$DIR/post-rev-read-$n.err"))"
    done
    echo "   revoked key $REVOKED_PUBKEY stayed revoked on nodes 3, 4 and 5"

    # Verify drained node 5 carried over as draining.
    expect "$(node_col 3 5 3)" "draining" "node 5 state immediately after recovery"
    echo "   node 5 stayed draining after recovery; undraining so 3 survivors can open R=3 epochs"
    UNDRAIN_OUT=$(client 3 node undrain 5)
    echo "   $UNDRAIN_OUT"
    expect "$(node_col 3 5 3)" "active" "node 5 state after undrain"
}

# ---------------------------------------------------------------------------
# Whether a destroyed node counts as gone for every shard at once. The design
# has old epochs missing destroyed replicas finish through explicit
# `shard force-end` (and `shard confirm-stop` if a destroyed sequencer still
# lacks stop evidence for a loss). When two voters (1 and 2) are destroyed at
# R=3, epochs on [1,2,3] or [1,2,4] miss two members, so single-shard
# `shard force-end --gone <inc1,inc2>` handles both 1- and 2-missing-member
# epochs. Replace the body below with `shards_open 3` asserting zero manual
# force-end interventions if a destroyed node counts as gone for every shard.
# ---------------------------------------------------------------------------
resolve_destroyed_nodes_for_shards() {
    # Wait for surviving replicas to fence old epochs (or finish automatically).
    for _ in $(seq 1 200); do
        open=$("$BIN" --server "$(url 3)" shard list 2> /dev/null \
            | awk -F '\t' 'NR > 1 && $3 == "open" && $4 == "0"' | wc -l)
        if [ "$open" = 4 ]; then
            echo "   all 4 shards recovered old epochs and opened $NEW_GEN without manual force-end"
            return 0
        fi
        closing=0
        for s in 0 1 2 3; do
            if "$BIN" --server "$(url 3)" --json shard info "$s" 2> /dev/null | grep -q '"phase":"closing"'; then
                closing=$((closing + 1))
            fi
        done
        [ "$closing" -eq 0 ] && break
        sleep 0.1
    done

    # Look up the last boot incarnation of each destroyed node from `node list`.
    # `shard force-end --gone` takes each node's last boot, not an earlier boot
    # that an epoch's `replicas` list may still name after a restart.
    boot1=$(node_col 3 1 9)
    boot2=$(node_col 3 2 9)
    case "$boot1" in
        '' | *[!0-9]*) fail "could not read last boot slot of node 1 from node list: $(client 3 node list)" ;;
    esac
    case "$boot2" in
        '' | *[!0-9]*) fail "could not read last boot slot of node 2 from node list: $(client 3 node list)" ;;
    esac
    last_boot_1="${OLD_GEN}:1:${boot1}"
    last_boot_2="${OLD_GEN}:2:${boot2}"

    # Force-end any old epoch still stuck in fenced because nodes 1 and/or 2 are destroyed.
    for s in 0 1 2 3; do
        sjson=$(client 3 --json shard info "$s")
        printf '%s\n' "$sjson" \
            | awk '{ gsub(/\{"generation":"/, "\n{\"generation\":\""); print }' \
            | grep '"phase":"fenced"' > "$DIR/fenced.$s" || true
        while IFS= read -r ep_line; do
            [ -n "$ep_line" ] || continue
            ep_gen=$(json_str "$ep_line" generation)
            ep_num=$(json_num "$ep_line" epoch)
            reps=$(printf '%s\n' "$ep_line" | sed -n 's/.*"replicas":\[\([^]]*\)\].*/\1/p')
            gone_list=""
            if printf '%s\n' "$reps" | grep -qE '"[0-9a-f]{32}:1:[0-9]+"'; then
                gone_list="$last_boot_1"
            fi
            if printf '%s\n' "$reps" | grep -qE '"[0-9a-f]{32}:2:[0-9]+"'; then
                if [ -n "$gone_list" ]; then
                    gone_list="${gone_list},${last_boot_2}"
                else
                    gone_list="$last_boot_2"
                fi
            fi
            [ -n "$ep_gen" ] && [ -n "$ep_num" ] && [ -n "$gone_list" ] || continue
            rev_out=$(client 3 shard force-end "$s" \
                --generation "$ep_gen" \
                --epoch "$ep_num" \
                --expected-state fenced \
                --gone "$gone_list" \
                --accept-loss \
                --reason "disaster recovery: destroyed voters 1,2")
            tok=$(printf '%s\n' "$rev_out" \
                | sed -n 's/.*--confirm-force-end \([^ ]*\).*/\1/p' \
                | tail -n 1)
            [ -n "$tok" ] || fail "shard $s epoch $ep_num force-end preflight printed no token: $rev_out"
            echo "   applying force-end on shard $s epoch $ep_num (gone=$gone_list)"
            client 3 shard force-end "$s" \
                --generation "$ep_gen" \
                --epoch "$ep_num" \
                --expected-state fenced \
                --gone "$gone_list" \
                --accept-loss \
                --reason "disaster recovery: destroyed voters 1,2" \
                --confirm-force-end "$tok" > /dev/null
        done < "$DIR/fenced.$s"
    done

    # Confirm stop for any decided epoch with loss whose destroyed sequencer still lacks stop evidence.
    for s in 0 1 2 3; do
        sjson=$(client 3 --json shard info "$s")
        printf '%s\n' "$sjson" \
            | awk '{ gsub(/\{"generation":"/, "\n{\"generation\":\""); print }' \
            | grep '"phase":"decided"' > "$DIR/decided.$s" || true
        while IFS= read -r ep_line; do
            [ -n "$ep_line" ] || continue
            printf '%s\n' "$ep_line" | grep -q '"stopped":false' || continue
            if printf '%s\n' "$ep_line" | grep -q '"losses":\[\]'; then
                continue
            fi
            ep_gen=$(json_str "$ep_line" generation)
            ep_num=$(json_num "$ep_line" epoch)
            seq_inc=$(json_str "$ep_line" sequencer)
            case "$seq_inc" in
                *:1:* | *:2:*)
                    echo "   confirming stop of destroyed sequencer $seq_inc on shard $s epoch $ep_num"
                    client 3 shard confirm-stop "$s" \
                        --generation "$ep_gen" \
                        --epoch "$ep_num" \
                        --sequencer "$seq_inc" \
                        --confirm-fenced \
                        --reason "disaster recovery: destroyed voter sequencer" > /dev/null
                    ;;
            esac
        done < "$DIR/decided.$s"
    done

    shards_open 3
    echo "   all 4 shards recovered old epochs and opened in $NEW_GEN"
}

# ---------------------------------------------------------------------------
# Whether the last records of an epoch are kept when all its replicas answer.
# The design preserves only the prefix justified by surviving commit or
# decision evidence; an acknowledged tail past surviving commit evidence may
# become an explicit loss gap (never silent omission), even if all three
# replicas survived. Set REQUIRE_ALL_REPLICA_ZERO_LOSS=1 below if all-replica
# tails are kept without loss.
# ---------------------------------------------------------------------------
verify_tail_records_policy() {
    vt_node=$1
    vt_shard=$2
    vt_queue=$3
    vt_new_expected=$4
    REQUIRE_ALL_REPLICA_ZERO_LOSS=0

    "$BIN" --server "$(url "$vt_node")" read "$vt_queue" --format jsonl \
        > "$DIR/read.s${vt_shard}.n${vt_node}.jsonl" 2> "$DIR/read.s${vt_shard}.n${vt_node}.err" \
        || fail "read $vt_queue at node $vt_node failed: $(cat "$DIR/read.s${vt_shard}.n${vt_node}.err")"

    awk -v old_gen="$OLD_GEN" \
        -v new_gen="$NEW_GEN" \
        -v ack_file="$DIR/acked.$vt_shard" \
        -v new_file="$vt_new_expected" \
        -v strict_all_rep="$REQUIRE_ALL_REPLICA_ZERO_LOSS" \
        -v all_rep_epochs="$(cat "$DIR/allrep_epochs.$vt_shard" 2>/dev/null || true)" '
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

        new_n = 0
        if (new_file != "") {
            while ((getline line < new_file) > 0) {
                tab = index(line, "\t")
                if (tab == 0) continue
                new_n++
                new_cur[new_n] = substr(line, 1, tab - 1)
                new_data[new_n] = substr(line, tab + 1)
            }
            close(new_file)
        }

        split(all_rep_epochs, are_arr, " ")
        for (k in are_arr) {
            if (are_arr[k] != "") all_rep[are_arr[k] + 0] = 1
        }

        saw_recovery_gap = 0
        in_new = 0
        prev_old_ep = -1
        prev_old_off = -1
        prev_new_ep = -1
        prev_new_off = -1
        gap_n = 0
        new_seen = 0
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
            seen_cur[cur] = data
            if (p["gen"] == old_gen) {
                if (in_new) {
                    printf("old-generation record %s appeared after cluster_recovery gap\n", cur) > "/dev/stderr"
                    exit 1
                }
                if (prev_old_ep >= 0 && cmp_pos(p["ep"], p["off"], prev_old_ep, prev_old_off) <= 0) {
                    printf("old-generation record %s out of order after %d:%d\n", cur, prev_old_ep, prev_old_off) > "/dev/stderr"
                    exit 1
                }
                prev_old_ep = p["ep"]
                prev_old_off = p["off"]
            } else if (p["gen"] == new_gen) {
                if (!in_new) {
                    printf("new-generation record %s appeared before cluster_recovery gap\n", cur) > "/dev/stderr"
                    exit 1
                }
                if (prev_new_ep >= 0 && cmp_pos(p["ep"], p["off"], prev_new_ep, prev_new_off) <= 0) {
                    printf("new-generation record %s out of order after %d:%d\n", cur, prev_new_ep, prev_new_off) > "/dev/stderr"
                    exit 1
                }
                prev_new_ep = p["ep"]
                prev_new_off = p["off"]
                new_seen++
                got_new_cur[new_seen] = cur
                got_new_data[new_seen] = data
            } else {
                printf("unexpected generation in cursor %s\n", cur) > "/dev/stderr"
                exit 1
            }
        } else if (kind == "gap") {
            gkind = extract_str($0, "gap")
            na = extract_str($0, "next_after")
            reason = extract_str($0, "reason")
            if (reason == "cluster_recovery") {
                saw_recovery_gap++
                if (gkind != "loss" || na != new_gen ":0:0") {
                    printf("bad cluster_recovery gap: gap=%s next_after=%s\n", gkind, na) > "/dev/stderr"
                    exit 1
                }
                in_new = 1
            } else {
                if (in_new) {
                    printf("unexpected gap after cluster_recovery: %s\n", $0) > "/dev/stderr"
                    exit 1
                }
                if (gkind != "loss") {
                    printf("unexpected non-loss gap before cluster_recovery: %s\n", $0) > "/dev/stderr"
                    exit 1
                }
                parse_cursor(na, p)
                if (p["gen"] != old_gen) {
                    printf("pre-recovery gap has unexpected generation %s\n", na) > "/dev/stderr"
                    exit 1
                }
                gap_n++
                gap_start_ep[gap_n] = prev_old_ep
                gap_start_off[gap_n] = prev_old_off
                gap_end_ep[gap_n] = p["ep"]
                gap_end_off[gap_n] = p["off"]
                prev_old_ep = p["ep"]
                prev_old_off = p["off"]
            }
        }
    }
    END {
        if (saw_recovery_gap != 1) {
            printf("expected exactly 1 cluster_recovery gap, got %d\n", saw_recovery_gap) > "/dev/stderr"
            exit 1
        }
        present = 0
        gapped = 0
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
                    printf("acknowledged record %s (%s) missing in silence (no covering loss gap)\n", c, ack_data[i]) > "/dev/stderr"
                    exit 1
                }
                if (strict_all_rep == 1 && (ack_ep[i] in all_rep)) {
                    printf("all-replica epoch %d lost record %s\n", ack_ep[i], c) > "/dev/stderr"
                    exit 1
                }
                gapped++
            }
        }
        if (new_n > 0) {
            if (new_seen != new_n) {
                printf("new-generation record count mismatch: expected %d got %d\n", new_n, new_seen) > "/dev/stderr"
                exit 1
            }
            for (i = 1; i <= new_n; i++) {
                if (got_new_cur[i] != new_cur[i] || got_new_data[i] != new_data[i]) {
                    printf("new-generation record %d mismatch: expected %s/%s got %s/%s\n",
                        i, new_cur[i], new_data[i], got_new_cur[i], got_new_data[i]) > "/dev/stderr"
                    exit 1
                }
            }
        }
        printf("present=%d gapped=%d new=%d\n", present, gapped, new_seen)
    }' "$DIR/read.s${vt_shard}.n${vt_node}.jsonl" \
        || fail "verify_tail_records_policy failed on shard $vt_shard queue $vt_queue at node $vt_node"
}

echo "== 1. setup: five nodes (voters 1,2,3; non-voters 4,5), R=3, revoked key, drained node, publishers"
"$BIN" init --data "$DIR/n1" --advertise "$(url 1)" --admin-key-out "$DIR/admin.nk" \
    --listen "127.0.0.1:$((BASE + 1))" --shards 4 --replication 3 2> "$DIR/init.log" \
    || fail "init: $(cat "$DIR/init.log")"
export AUTOBUS_KEY="$DIR/admin.nk"
start_node 1
nodes_up 1 1

(umask 077 && : > "$DIR/token")
client 1 token create --ttl 10m --uses 4 > "$DIR/token"
join_node 2 1
start_node 2
join_node 3 1
start_node 3
nodes_up 1 3

client 1 node promote 2 3 > /dev/null
wait_voters 3 "1,2,3"
shards_open 1

# Restart voter 2 once cleanly so its last boot in `node list` advances past
# the boot named in epoch 1's replicas while all 4 shards reopen on [1, 2, 3].
BOOT2_BEFORE=$(node_col 1 2 9)
case "$BOOT2_BEFORE" in
    '' | *[!0-9]*) fail "could not read node 2 boot slot before restart: $(client 1 node list)" ;;
esac
stop_node 2 TERM 0
start_node 2
nodes_up 1 3
shards_open 1
BOOT2_AFTER=$(node_col 1 2 9)
case "$BOOT2_AFTER" in
    '' | *[!0-9]*) fail "could not read node 2 boot slot after restart: $(client 1 node list)" ;;
esac
[ "$BOOT2_AFTER" -gt "$BOOT2_BEFORE" ] \
    || fail "node 2 boot slot did not advance on restart: before=$BOOT2_BEFORE after=$BOOT2_AFTER"
echo "   restarted voter 2 once in step 1 (boot slot $BOOT2_BEFORE -> $BOOT2_AFTER)"

join_node 4 1 --roles storage,sequencer
start_node 4
join_node 5 1 --roles storage,sequencer
start_node 5
nodes_up 1 5
nodes_up 5 5
wait_voters 5 "1,2,3"

# Add, exercise, and revoke a client key so revocation must carry over.
"$BIN" key gen --out "$DIR/revoked.nk" > "$DIR/keygen.out" 2> "$DIR/keygen.err" \
    || fail "key gen: $(cat "$DIR/keygen.err")"
REVOKED_PUBKEY=$(awk '$1 == "public_key:" { print $2 }' "$DIR/keygen.out")
[ -n "$REVOKED_PUBKEY" ] || fail "key gen did not print public_key: $(cat "$DIR/keygen.out")"
client 1 key add "$REVOKED_PUBKEY" --perms publish,read --name rec-revoked > /dev/null
# Sync non-voter node 4 via a read barrier before authenticating the newly added key there.
client 4 info > /dev/null
"$BIN" --server "$(url 4)" --key "$DIR/revoked.nk" pub rec-key-check "before-revoke" --id "before-revoke" \
    > /dev/null 2> "$DIR/rev-pre.err" \
    || fail "app key failed before revoke: $(cat "$DIR/rev-pre.err")"
client 1 key revoke "$REVOKED_PUBKEY" > /dev/null
for n in 3 4 5; do
    client "$n" info > /dev/null
    code=0
    "$BIN" --server "$(url "$n")" --key "$DIR/revoked.nk" --timeout 2s info \
        > /dev/null 2> "$DIR/rev-check-$n.err" || code=$?
    expect "$code" 4 "revoked key before disaster at node $n (stderr: $(cat "$DIR/rev-check-$n.err"))"
done
echo "   created, used and revoked client key $REVOKED_PUBKEY"

# Map four queues Q0..Q3 (one per shard 0..3) and record seed acks.
for s in 0 1 2 3; do
    rm -f "$DIR/q.$s" "$DIR/acked.$s" "$DIR/allrep_epochs.$s"
done
cand=0
found=0
while [ "$found" -lt 4 ]; do
    cand=$((cand + 1))
    qname="rec-q-$cand"
    seed_payload="seed-$qname"
    pub_json=$(client 1 --json pub "$qname" "$seed_payload" --id "$seed_payload")
    sh=$(printf '%s\n' "$pub_json" | sed -n 's/.*"stream":"shard-\([0-9][0-9]*\)-[^"]*".*/\1/p')
    cur=$(json_str "$pub_json" cursor)
    case "$sh" in
        0 | 1 | 2 | 3)
            if [ ! -f "$DIR/q.$sh" ]; then
                printf '%s\n' "$qname" > "$DIR/q.$sh"
                printf '%s\t%s\n' "$cur" "$seed_payload" > "$DIR/acked.$sh"
                found=$((found + 1))
            fi
            ;;
    esac
done
Q0=$(cat "$DIR/q.0")
Q1=$(cat "$DIR/q.1")
Q2=$(cat "$DIR/q.2")
Q3=$(cat "$DIR/q.3")
echo "   mapped shards 0..3 to queues: $Q0, $Q1, $Q2, $Q3"

# Drain node 5 so draining state must carry over across the disaster.
client 1 node drain 5 > /dev/null
drained=""
for _ in $(seq 1 600); do
    st=$(node_col 1 5 3)
    left=$(node_col 1 5 14)
    if [ "$st" = "draining" ] && [ "$left" = "0" ]; then
        drained=yes
        break
    fi
    sleep 0.05
done
[ -n "$drained" ] || fail "node 5 did not finish draining"
shards_open 1
echo "   node 5 drained (state=draining, TO_LEAVE=0)"

OLD_GEN=$(client 1 --json info | sed -n 's/.*"active_generation":"\([^"]*\)".*/\1/p')
[ -n "$OLD_GEN" ] || fail "could not read active_generation from node 1"
echo "   old generation: $OLD_GEN"

# Start four continuous publishers: shards 0,1 WITH message IDs; shards 2,3 WITHOUT.
start_pub_with_id 3 "$Q0" 0
start_pub_with_id 4 "$Q1" 1
start_pub_no_id 3 "$Q2" 2
start_pub_no_id 5 "$Q3" 3

# Wait until every queue has at least 20 acknowledged records.
for s in 0 1 2 3; do
    ready=""
    for _ in $(seq 1 300); do
        cnt=$(wc -l < "$DIR/acked.$s")
        if [ "$cnt" -ge 20 ]; then
            ready=yes
            break
        fi
        sleep 0.1
    done
    [ -n "$ready" ] || fail "shard $s did not reach 20 acked records before disaster"
done

# Note any pre-disaster epoch whose 3 replicas are all among {3, 4, 5}.
for s in 0 1 2 3; do
    raw=$(client 3 --json shard info "$s")
    printf '%s\n' "$raw" \
        | awk '{ gsub(/\{"generation":"/, "\n{\"generation\":\""); print }' \
        | grep '"epoch":' \
        | while IFS= read -r ep_line; do
            ep_num=$(printf '%s\n' "$ep_line" | sed -n 's/.*"epoch":\([0-9][0-9]*\).*/\1/p')
            reps=$(printf '%s\n' "$ep_line" | sed -n 's/.*"replicas":\[\([^]]*\)\].*/\1/p')
            if [ -n "$ep_num" ] && [ -n "$reps" ]; then
                if ! printf '%s\n' "$reps" | grep -qE ':(1|2):'; then
                    printf '%s ' "$ep_num" >> "$DIR/allrep_epochs.$s"
                fi
            fi
        done
done

echo "== 2. kill voters 1 and 2 with SIGKILL while publishers run; remove their directories"
stop_node 1 KILL 137
stop_node 2 KILL 137
rm -rf "$DIR/n1" "$DIR/n2"
[ ! -e "$DIR/n1" ] && [ ! -e "$DIR/n2" ] || fail "destroyed node directories still exist"

# Wait for surviving nodes 3, 4 and 5 to lose readiness and say so.
for n in 3 4 5; do
    unready=""
    for _ in $(seq 1 200); do
        if grep -q "autobus: not ready: clients are turned away" "$DIR/run$n.log"; then
            unready=yes
            break
        fi
        sleep 0.1
    done
    [ -n "$unready" ] || fail "node $n did not report 'not ready: clients are turned away' after losing majority"
done
echo "   nodes 3, 4 and 5 logged 'not ready: clients are turned away'"

# Confirm surviving nodes refuse client reads/info and cannot decide a mutation.
for n in 3 4 5; do
    code=0
    "$BIN" --server "$(url "$n")" --timeout 2s info \
        > "$DIR/noquorum-info-$n.out" 2> "$DIR/noquorum-info-$n.err" || code=$?
    expect "$code" 3 "node $n info without majority (stderr: $(cat "$DIR/noquorum-info-$n.err"))"
done
code=0
"$BIN" --server "$(url 3)" --timeout 2s node undrain 5 \
    > "$DIR/noquorum-undrain.out" 2> "$DIR/noquorum-undrain.err" || code=$?
[ "$code" -ne 0 ] || fail "node undrain 5 unexpectedly succeeded without voter majority"
echo "   surviving nodes refuse info (exit 3) and cannot decide node undrain 5 (exit $code): $(tail -n 1 "$DIR/noquorum-undrain.err")"

stop_publishers_after_disaster
for s in 0 1 2 3; do
    echo "   shard $s ($(cat "$DIR/q.$s")): $(wc -l < "$DIR/acked.$s") acknowledged record(s) saved"
done

echo "== 3. stop nodes 3, 4 and 5; local inspect each; snapshot-export from highest applied slot"
for n in 3 4 5; do
    stop_node "$n" TERM 0
done

# Preserve a pre-install copy of node 4 for step 7, and throwaway copies for step 4 refusals.
cp -a "$DIR/n4" "$DIR/n4-old"
cp -a "$DIR/n3" "$DIR/n3-refusal"
cp -a "$DIR/n4" "$DIR/n4-refusal"

SNAP_NODE=""
SNAP_SLOT=-1
for n in 3 4 5; do
    "$BIN" local inspect --data "$DIR/n$n" --verify-crc \
        > "$DIR/inspect.$n.txt" 2> "$DIR/inspect.$n.err" \
        || fail "local inspect on node $n failed: $(cat "$DIR/inspect.$n.err")"
    "$BIN" --json local inspect --data "$DIR/n$n" --verify-crc \
        > "$DIR/inspect.$n.json" 2> "$DIR/inspect.$n.json.err" \
        || fail "local inspect --json on node $n failed: $(cat "$DIR/inspect.$n.json.err")"
    applied=$(awk '$1 == "registry_applied:" { print $2 }' "$DIR/inspect.$n.txt")
    case "$applied" in
        '' | *[!0-9]*) fail "could not read registry_applied from inspect.$n.txt: $(cat "$DIR/inspect.$n.txt")" ;;
    esac
    if grep -q '^registry_refused:' "$DIR/inspect.$n.txt"; then
        fail "node $n registry reported a refusal: $(cat "$DIR/inspect.$n.txt")"
    fi
    echo "   node $n: registry_applied=$applied (clean inspect with --verify-crc)"
    if [ "$applied" -gt "$SNAP_SLOT" ]; then
        SNAP_SLOT=$applied
        SNAP_NODE=$n
    fi
done
[ -n "$SNAP_NODE" ] || fail "could not choose a snapshot node"

EXPORT_JSON=$("$BIN" --json local snapshot-export --data "$DIR/n$SNAP_NODE" --out "$DIR/snapshot.bin" \
    2> "$DIR/export.err") || fail "local snapshot-export on node $SNAP_NODE failed: $(cat "$DIR/export.err")"
EXP_SLOT=$(json_num "$EXPORT_JSON" slot)
EXP_GEN=$(json_str "$EXPORT_JSON" generation)
expect "$EXP_SLOT" "$SNAP_SLOT" "exported snapshot slot"
expect "$EXP_GEN" "$OLD_GEN" "exported snapshot generation"
printf '%s\n' "$EXPORT_JSON" | grep -q '"whole":true' \
    || fail "exported snapshot is not whole: $EXPORT_JSON"
echo "   exported snapshot from node $SNAP_NODE at slot $EXP_SLOT (generation $EXP_GEN, whole=true)"

echo "== 4. prepare new generation (voters 3,4,5; destroyed 1,2) and check refusals"
prep_code=0
"$BIN" --json local recover-cluster prepare \
    --data "$DIR/n$SNAP_NODE" \
    --snapshot "$DIR/snapshot.bin" \
    --out "$DIR/recovery.bundle" \
    --voters 3,4,5 \
    --confirm-destroyed-voters 1,2 \
    > "$DIR/prepare.out" 2> "$DIR/prepare.err" || prep_code=$?

if [ "$prep_code" -ne 0 ] && grep -q "not built yet" "$DIR/prepare.err"; then
    echo "   prepare stopped because the registry rewrite is not built yet:"
    echo "   $(cat "$DIR/prepare.err")"
    echo "e2e-recovery: STOPPED at step 4 (steps 1-3 passed; registry rewrite not built yet)" >&2
    exit 2
fi
[ "$prep_code" -eq 0 ] \
    || fail "local recover-cluster prepare failed (exit $prep_code): $(cat "$DIR/prepare.err")"

PREP_JSON=$(cat "$DIR/prepare.out")
NEW_GEN=$(json_str "$PREP_JSON" generation)
PREP_SRC_GEN=$(json_str "$PREP_JSON" source_generation)
PREP_SLOT=$(json_num "$PREP_JSON" slot)
[ -n "$NEW_GEN" ] && [ "$NEW_GEN" != "$OLD_GEN" ] \
    || fail "prepare did not produce a fresh generation: $PREP_JSON"
expect "$PREP_SRC_GEN" "$OLD_GEN" "prepare source_generation"
expect "$PREP_SLOT" "$SNAP_SLOT" "prepare slot"
printf '%s\n' "$PREP_JSON" | grep -q '"whole":true' \
    || fail "prepare whole is not true: $PREP_JSON"
printf '%s\n' "$PREP_JSON" | grep -q '"old_voters":\[\]' \
    || fail "prepare old_voters not empty when 1,2 destroyed and 3 votes: $PREP_JSON"
printf '%s\n' "$PREP_JSON" | grep -q '"others":\[\]' \
    || fail "prepare others not empty when 3,4,5 all vote: $PREP_JSON"
[ -f "$DIR/n$SNAP_NODE/recovery.json" ] \
    || fail "prepare did not write recovery.json in $DIR/n$SNAP_NODE"
echo "   prepared new generation $NEW_GEN from slot $PREP_SLOT (mark: n$SNAP_NODE/recovery.json)"

# Refusal 4a(i): prepare naming a destroyed voter in --voters.
code=0
"$BIN" local recover-cluster prepare \
    --data "$DIR/n4-refusal" \
    --snapshot "$DIR/snapshot.bin" \
    --out "$DIR/bad-voter.bundle" \
    --voters 1,3,4 \
    --confirm-destroyed-voters 1,2 \
    > "$DIR/ref-dest-prep.out" 2> "$DIR/ref-dest-prep.err" || code=$?
[ "$code" -ne 0 ] || fail "prepare with destroyed node 1 in --voters unexpectedly succeeded"
[ ! -e "$DIR/bad-voter.bundle" ] || fail "refused prepare wrote bad-voter.bundle"
grep -qiE 'destroy|voter|cannot|removed|part' "$DIR/ref-dest-prep.err" \
    || fail "refused prepare missing clear reason: $(cat "$DIR/ref-dest-prep.err")"
echo "   refused prepare naming destroyed voter 1: $(cat "$DIR/ref-dest-prep.err")"

# Refusal 4a(ii): install a bundle on a voter that the bundle declared destroyed.
"$BIN" local recover-cluster prepare \
    --data "$DIR/n4-refusal" \
    --snapshot "$DIR/snapshot.bin" \
    --out "$DIR/drop3.bundle" \
    --voters 4,5 \
    --confirm-destroyed-voters 1,2,3 \
    > "$DIR/drop3-prep.out" 2> "$DIR/drop3-prep.err" \
    || fail "throwaway prepare dropping voter 3 failed: $(cat "$DIR/drop3-prep.err")"
code=0
"$BIN" local recover-cluster install \
    --data "$DIR/n3-refusal" \
    --bundle "$DIR/drop3.bundle" \
    > "$DIR/ref-dest-inst.out" 2> "$DIR/ref-dest-inst.err" || code=$?
[ "$code" -ne 0 ] || fail "install on destroyed voter 3 copy unexpectedly succeeded"
grep -q "blocked or destroyed" "$DIR/ref-dest-inst.err" \
    || fail "install on destroyed voter 3 missing reason: $(cat "$DIR/ref-dest-inst.err")"
echo "   refused install on destroyed voter 3 copy: $(cat "$DIR/ref-dest-inst.err")"

# Refusal 4b & 4c: install on a running node, then (after stopping it) on a node of another cluster.
"$BIN" init --data "$DIR/other-n1" --advertise "$(url 7)" --admin-key-out "$DIR/other-admin.nk" \
    --listen "127.0.0.1:$((BASE + 7))" --shards 1 --replication 1 2> "$DIR/other-init.log" \
    || fail "init other cluster: $(cat "$DIR/other-init.log")"
"$BIN" run --data "$DIR/other-n1" >> "$DIR/run_other.log" 2>&1 &
other_pid=$!
PIDS="$PIDS $other_pid"
echo "$other_pid" > "$DIR/pid_other"
for _ in $(seq 1 300); do
    if grep -q "listening on" "$DIR/run_other.log" \
        && "$BIN" --server "$(url 7)" --key "$DIR/other-admin.nk" --timeout 2s info > /dev/null 2>&1; then
        break
    fi
    kill -0 "$other_pid" 2>/dev/null || fail "other-n1 exited while starting"
    sleep 0.1
done

code=0
"$BIN" local recover-cluster install \
    --data "$DIR/other-n1" \
    --bundle "$DIR/recovery.bundle" \
    > "$DIR/ref-running.out" 2> "$DIR/ref-running.err" || code=$?
[ "$code" -ne 0 ] || fail "install on a running node unexpectedly succeeded"
grep -qiE 'lock|in use|busy|unavailable|already|runs|running' "$DIR/ref-running.err" \
    || fail "install on running node missing lock reason: $(cat "$DIR/ref-running.err")"
echo "   refused install on running node: $(cat "$DIR/ref-running.err")"

kill -TERM "$other_pid"
other_code=0
{ wait "$other_pid" || other_code=$?; } 2>/dev/null
rm -f "$DIR/pid_other"
expect "$other_code" 0 "other-n1 clean stop exit code"

code=0
"$BIN" local recover-cluster install \
    --data "$DIR/other-n1" \
    --bundle "$DIR/recovery.bundle" \
    > "$DIR/ref-other-cluster.out" 2> "$DIR/ref-other-cluster.err" || code=$?
[ "$code" -ne 0 ] || fail "install on a node of another cluster unexpectedly succeeded"
grep -q "another cluster than the snapshot" "$DIR/ref-other-cluster.err" \
    || fail "install on another cluster missing reason: $(cat "$DIR/ref-other-cluster.err")"
echo "   refused install on node of another cluster: $(cat "$DIR/ref-other-cluster.err")"

# Refusal 4d: a changed byte in the bundle.
flip_byte "$DIR/recovery.bundle" "$DIR/corrupt.bundle" 32
code=0
"$BIN" local recover-cluster install \
    --data "$DIR/n4-refusal" \
    --bundle "$DIR/corrupt.bundle" \
    > "$DIR/ref-corrupt.out" 2> "$DIR/ref-corrupt.err" || code=$?
[ "$code" -ne 0 ] || fail "install with a flipped byte in bundle unexpectedly succeeded"
grep -q "checksum does not match" "$DIR/ref-corrupt.err" \
    || fail "corrupt bundle refusal missing checksum reason: $(cat "$DIR/ref-corrupt.err")"
echo "   refused install with flipped byte in bundle: $(cat "$DIR/ref-corrupt.err")"

# Refusal 4e: a second prepare in the same place without --force.
code=0
"$BIN" local recover-cluster prepare \
    --data "$DIR/n$SNAP_NODE" \
    --snapshot "$DIR/snapshot.bin" \
    --out "$DIR/second.bundle" \
    --voters 3,4,5 \
    --confirm-destroyed-voters 1,2 \
    > "$DIR/ref-dup-prep.out" 2> "$DIR/ref-dup-prep.err" || code=$?
[ "$code" -ne 0 ] || fail "second prepare in the same directory unexpectedly succeeded"
[ ! -e "$DIR/second.bundle" ] || fail "refused second prepare wrote second.bundle"
grep -q "was made here from the same one" "$DIR/ref-dup-prep.err" \
    || fail "second prepare refusal missing mark reason: $(cat "$DIR/ref-dup-prep.err")"
echo "   refused second prepare in n$SNAP_NODE: $(cat "$DIR/ref-dup-prep.err")"

# Refusal 4f: install a competing bundle where recovery.json already names another one.
code=0
"$BIN" local recover-cluster install \
    --data "$DIR/n4-refusal" \
    --bundle "$DIR/recovery.bundle" \
    > "$DIR/ref-other-bundle.out" 2> "$DIR/ref-other-bundle.err" || code=$?
[ "$code" -ne 0 ] || fail "install of competing bundle against n4-refusal mark unexpectedly succeeded"
grep -q "two are two clusters" "$DIR/ref-other-bundle.err" \
    || fail "competing bundle refusal missing two-clusters reason: $(cat "$DIR/ref-other-bundle.err")"
echo "   refused competing bundle on n4-refusal mark: $(cat "$DIR/ref-other-bundle.err")"

echo "== 5. install on 3, 4 and 5 (SIGKILL node 5 install at random moments, then repeat)"
for n in 3 4; do
    INST_JSON=$("$BIN" --json local recover-cluster install \
        --data "$DIR/n$n" --bundle "$DIR/recovery.bundle" 2> "$DIR/install$n.err") \
        || fail "install on node $n failed: $(cat "$DIR/install$n.err")"
    expect "$(json_num "$INST_JSON" node)" "$n" "install node $n id"
    expect "$(json_str "$INST_JSON" generation)" "$NEW_GEN" "install node $n generation"
    printf '%s\n' "$INST_JSON" | grep -q '"repeat":false' \
        || fail "first install on node $n did not report repeat=false: $INST_JSON"
    echo "   installed on node $n (replica=$(json_num "$INST_JSON" replica), repeat=false)"
done

# Cut off node 5's install with SIGKILL at several short random delays.
kills=0
for attempt in 1 2 3 4 5; do
    rand_ms=$(od -An -tu1 -N1 /dev/urandom 2>/dev/null | awk '{ print ($1 % 60) + 5 }')
    delay=$(awk -v ms="$rand_ms" 'BEGIN { printf "0.%03d", ms }')
    "$BIN" --json local recover-cluster install \
        --data "$DIR/n5" --bundle "$DIR/recovery.bundle" \
        > "$DIR/install5.try$attempt.out" 2> "$DIR/install5.try$attempt.err" &
    ipid=$!
    sleep "$delay"
    if kill -KILL "$ipid" 2>/dev/null; then
        kills=$((kills + 1))
    fi
    wait "$ipid" 2>/dev/null || true
done
echo "   interrupted node 5 install $kills/5 time(s) with SIGKILL"

# Finish node 5 install cleanly and repeat until repeat=true.
INST5_DONE=$("$BIN" --json local recover-cluster install \
    --data "$DIR/n5" --bundle "$DIR/recovery.bundle" 2> "$DIR/install5.done.err") \
    || fail "finishing install on node 5 failed: $(cat "$DIR/install5.done.err")"
expect "$(json_num "$INST5_DONE" node)" 5 "install node 5 id"
expect "$(json_str "$INST5_DONE" generation)" "$NEW_GEN" "install node 5 generation"

INST5_REP=$("$BIN" --json local recover-cluster install \
    --data "$DIR/n5" --bundle "$DIR/recovery.bundle" 2> "$DIR/install5.rep.err") \
    || fail "repeat install on node 5 failed: $(cat "$DIR/install5.rep.err")"
expect "$(json_num "$INST5_REP" node)" 5 "repeat install node 5 id"
expect "$(json_str "$INST5_REP" generation)" "$NEW_GEN" "repeat install node 5 generation"
printf '%s\n' "$INST5_REP" | grep -q '"repeat":true' \
    || fail "repeat install on node 5 did not report repeat=true: $INST5_REP"
echo "   node 5 install finished and repeated cleanly (repeat=true)"

echo "== 6. start 3, 4 and 5; verify state carryover, old records, cluster_recovery gap, new publishes and ID hold"
for n in 3 4 5; do
    launch_node "$n"
done
for n in 3 4 5; do
    wait_node_ready "$n"
done
nodes_up 3 3
wait_voters 3 "3,4,5"
wait_voters 4 "3,4,5"
wait_voters 5 "3,4,5"
expect "$(client 3 --json info | sed -n 's/.*"active_generation":"\([^"]*\)".*/\1/p')" \
    "$NEW_GEN" "active_generation after restart"
echo "   nodes 3, 4 and 5 are up in generation $NEW_GEN with voters 3,4,5"

admit_clients_after_recovery
resolve_destroyed_nodes_for_shards

# Immediately after old recovery finishes, publishes WITHOUT message IDs must
# succeed while publishes WITH message IDs must wait for the dedup hold window.
for s in 0 1 2 3; do
    rm -f "$DIR/new_acked.$s"
    q=$(cat "$DIR/q.$s")
    npayload="post-noid-s${s}"
    npub=$(client 3 --json pub "$q" "$npayload")
    ncur=$(json_str "$npub" cursor)
    case "$ncur" in
        "${NEW_GEN}:"*) ;;
        *) fail "post-recovery no-ID publish on $q returned unexpected cursor: $npub" ;;
    esac
    printf '%s\t%s\n' "$ncur" "$npayload" >> "$DIR/new_acked.$s"
done
echo "   publishes without message IDs succeeded immediately in $NEW_GEN on all 4 shards"

# Confirm shard 0 reports an active id_hold and refuses a message-ID publish.
SH0_INFO=$(client 3 shard info 0)
printf '%s\n' "$SH0_INFO" | grep -q "id_hold:" \
    || fail "shard 0 did not show id_hold after disaster recovery: $SH0_INFO"
code=0
"$BIN" --server "$(url 3)" pub "$Q0" "post-id-while-held" --id "rec-held-id-1" --retry-timeout 2s \
    > "$DIR/held-pub.out" 2> "$DIR/held-pub.err" || code=$?
expect "$code" 3 "ID-bearing publish during post-recovery id_hold (stderr: $(cat "$DIR/held-pub.err"))"
echo "   ID-bearing publish waited/refused (exit 3) while id_hold active: $(tail -n 1 "$DIR/held-pub.err")"

if [ "$WAIT_ID_HOLD" = "1" ]; then
    echo "   waiting for shard 0 id_hold (max_dedup_window) to clear..."
    cleared=""
    for _ in $(seq 1 1600); do
        if ! "$BIN" --server "$(url 3)" shard info 0 2>/dev/null | grep -q "id_hold:"; then
            cleared=yes
            break
        fi
        sleep 0.1
    done
    [ -n "$cleared" ] || fail "shard 0 id_hold did not clear within 160s"
    idpub=$(client 3 --json pub "$Q0" "post-id-after-hold" --id "rec-after-hold-1")
    idcur=$(json_str "$idpub" cursor)
    case "$idcur" in
        "${NEW_GEN}:"*) ;;
        *) fail "post-hold ID publish returned unexpected cursor: $idpub" ;;
    esac
    printf '%s\t%s\n' "$idcur" "post-id-after-hold" >> "$DIR/new_acked.0"
    echo "   id_hold cleared; ID-bearing publish succeeded at $idcur"
fi

# Read back every queue from every surviving node (3, 4, 5) and verify old
# records, gaps, single cluster_recovery gap at <NEW_GEN>:0:0, and new records.
for s in 0 1 2 3; do
    q=$(cat "$DIR/q.$s")
    for n in 3 4 5; do
        summary=$(verify_tail_records_policy "$n" "$s" "$q" "$DIR/new_acked.$s")
        echo "   verified shard $s ($q) at node $n: $summary"
    done
    diff -u "$DIR/read.s${s}.n3.jsonl" "$DIR/read.s${s}.n4.jsonl" \
        || fail "node 3 and node 4 disagree on read stream of $q"
    diff -u "$DIR/read.s${s}.n3.jsonl" "$DIR/read.s${s}.n5.jsonl" \
        || fail "node 3 and node 5 disagree on read stream of $q"
done

echo "== 7. start pre-install copy of node 4; verify it cannot join new cluster and says why"
"$BIN" run --data "$DIR/n4-old" --listen "127.0.0.1:$((BASE + 9))" \
    >> "$DIR/run_old4.log" 2>&1 &
old4_pid=$!
PIDS="$PIDS $old4_pid"
echo "$old4_pid" > "$DIR/pid_old4"

mismatch=""
for _ in $(seq 1 200); do
    if grep -q "listening on" "$DIR/run_old4.log" \
        && grep -q "recovery generation mismatch" "$DIR/run_old4.log"; then
        mismatch=yes
        break
    fi
    kill -0 "$old4_pid" 2>/dev/null || fail "old node 4 copy exited unexpectedly"
    sleep 0.1
done
[ -n "$mismatch" ] || fail "old node 4 copy did not log 'recovery generation mismatch': $(cat "$DIR/run_old4.log")"
if grep -q "autobus: ready: clients are admitted" "$DIR/run_old4.log"; then
    fail "old node 4 copy unexpectedly became ready"
fi
code=0
"$BIN" --server "$(url 9)" --timeout 1s info > "$DIR/old4-info.out" 2> "$DIR/old4-info.err" || code=$?
expect "$code" 3 "old node 4 copy info exit code (stderr: $(cat "$DIR/old4-info.err"))"
echo "   old node 4 copy stayed unready (exit 3) and logged:"
grep "recovery generation mismatch" "$DIR/run_old4.log" | head -n 3 | sed 's/^/   /'

# Surviving new-generation cluster stays healthy throughout.
nodes_up 3 3
wait_voters 3 "3,4,5"

kill -TERM "$old4_pid"
wait "$old4_pid" 2>/dev/null || true
rm -f "$DIR/pid_old4"

echo "e2e-recovery: ok"
