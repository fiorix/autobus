#!/bin/sh
# End-to-end check of disaster recovery for voter majority loss with eight real
# nodes at three replicas per epoch, including a single hidden epoch behind an
# observer's snapshot and an ahead offline survivor:
#   1. Eight nodes (1, 2, 3 vote; 4, 5, 6, 7, 8 do not) at replication 3. Voter
#      2 restarts once so its last boot in `node list` advances past its earlier
#      epoch incarnation. An active non-admin key, a revoked key, and an unspent
#      join token are created. Node 6 is drained so draining state must carry
#      over. Publishers run on four queues (one per shard), two with message IDs
#      and two without, while node 7 holds copies before node 7 is blocked (not
#      destroyed), at least one shard sits solely on [3, 4, 5], and at least one
#      shard sits on [1, 2, X] with X in {3, 4, 5}. Node 8 joins as an active
#      storage+sequencer node holding no seats yet. Nodes 3, 4, 5 and 7 are
#      paused with SIGSTOP, observer node 6 catches up past them and is paused
#      with SIGSTOP before any epoch changes, and voters 1 and 2 with node 8
#      open exactly one hidden epoch on [1, 2, 8] and acknowledge records in it.
#   2. Nodes 1 and 2 are killed with SIGKILL while a publisher runs on the
#      hidden epoch, and their directories are removed (destroyed). Ahead
#      survivor node 8 is stopped cleanly and stays off during prepare and
#      install. Nodes 3, 4, 5, 6 and 7 resume with SIGCONT; surviving unblocked
#      nodes 3, 4, 5 and 6 lose quorum, turn clients away, and cannot decide
#      anything.
#   3. Nodes 3, 5, 6 and 7 are stopped cleanly with SIGTERM while node 4 (one
#      of the three members of the [3, 4, 5] shards) is killed with SIGKILL to
#      simulate a crash. `local inspect --verify-crc` runs on nodes 3..8
#      (confirming node 4 did not stop cleanly, observer 6 is at least as far as
#      3, 4, 5 and 7, and offline survivor 8 is strictly ahead of observer 6).
#      `local snapshot-export` exports from observer node 6.
#   4. `local recover-cluster prepare` builds the new generation for voters
#      3,4,5 with 1,2 declared destroyed from observer 6's snapshot. Both JSON
#      and plain-text output are checked (`shards_losing`, `shards_doubtful`,
#      `keys`, `revoked`, no `admin_keys`, and stderr warning for blocked
#      non-destroyed node 7). Refusals are checked with reasons: a bundle
#      naming a destroyed voter, install on a destroyed voter ("it was
#      destroyed or removed"), install on a running node, install on a node of
#      another cluster, a corrupted byte in the bundle, a second prepare in the
#      same directory, a competing bundle against an existing recovery mark,
#      and install on ahead survivor node 8 ("knows of slot ... and the
#      snapshot ends at").
#   5. `local recover-cluster install` runs on 3, 4, 5, 6 and blocked node 7
#      while ahead survivor node 8 stays off; node 5's install is cut off with
#      SIGKILL at random moments several times and repeated until repeat=true.
#   6. Nodes 3, 4, 5, 6 and 7 start in the new generation, and untouched ahead
#      survivor node 8 is started against the new cluster to verify it stays
#      quarantined (logs "recovery generation mismatch" on stderr, stays
#      unready, stays UP=no, and the cluster takes nothing from it). Before
#      `cluster admit-clients`, `cluster info` and `info` report admins-only,
#      admin keys work at 3, 4 and 5 while non-admin keys do not, and
#      `cluster admit-clients` without `--yes` exits 2 with a review. After
#      `cluster admit-clients --yes` (and idempotent repeat), non-admin keys
#      work, the revoked key stays revoked, the pre-disaster join token is
#      refused, destroyed nodes 1 and 2 show `blocked(destroyed)` and refuse
#      unblock, drained node 6 undrains, and blocked node 7 stays blocked until
#      `node unblock 7` brings it back. All four shards recover automatically
#      with no manual `shard force-end`; all-survivor epochs on 3, 4 and 5 keep
#      every acknowledged record with zero loss; every shard with a pre-recovery
#      loss gap is named in `shards_losing` or `shards_doubtful`; every queue
#      shows one `cluster_recovery` gap at <new_gen>:0:0 before new records;
#      hidden-epoch records never leak into the new cluster and are reported as
#      a `cluster_recovery` gap both to readers starting over and to readers
#      resuming from old cursors (inside and before the hidden epoch); no-ID
#      publishes proceed immediately while ID publishes wait for the dedup hold
#      window.
#   7. An old copy of node 4 ends with "runs elsewhere" while the new node 4
#      runs (leaving no `starts` file in the copy), and once node 4 stops the
#      post-install copy ends with "has started as this node" while a
#      pre-install copy logs "recovery generation mismatch" and stays unready.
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
    : > "$DIR/stop_pubs" 2>/dev/null || true
    for pid in $FEEDER_PIDS $PUB_PIDS $PIDS; do
        kill -CONT "$pid" 2>/dev/null || true
        kill -KILL "$pid" 2>/dev/null || true
    done
    for tag in 1 2 3 4 5 6 7 8 other old4 q8; do
        if [ -f "$DIR/pid_$tag" ]; then
            pid=$(cat "$DIR/pid_$tag" 2>/dev/null || true)
            if [ -n "$pid" ]; then
                kill -CONT "$pid" 2>/dev/null || true
                kill -KILL "$pid" 2>/dev/null || true
            fi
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

ready_code() {
    curl -s -o /dev/null -w '%{http_code}' "http://127.0.0.1:$((BASE + $1))/_autobus/ready" || true
}

dump_logs() {
    for n in 1 2 3 4 5 6 7 8; do
        [ -f "$DIR/run$n.old" ] && tail -n 25 "$DIR/run$n.old" | sed "s/^/node $n (old): /" >&2
        [ -f "$DIR/run$n.log" ] && tail -n 35 "$DIR/run$n.log" | sed "s/^/node $n: /" >&2
    done
    [ -f "$DIR/run8_quarantine.log" ] && tail -n 30 "$DIR/run8_quarantine.log" | sed "s/^/node 8 (quarantined): /" >&2
    [ -f "$DIR/run_old4.log" ] && tail -n 30 "$DIR/run_old4.log" | sed "s/^/node 4 (old copy): /" >&2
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

# Starts node $1 in the background without waiting for client readiness.
launch_node() {
    ln_n=$1
    "$BIN" run --data "$DIR/n$ln_n" >> "$DIR/run$ln_n.log" 2>&1 &
    ln_pid=$!
    PIDS="$PIDS $ln_pid"
    echo "$ln_pid" > "$DIR/pid_$ln_n"
}

wait_node_listening() {
    wl_n=$1
    wl_pid=$(cat "$DIR/pid_$wl_n")
    for _ in $(seq 1 300); do
        if grep -q "listening on" "$DIR/run$wl_n.log"; then
            return 0
        fi
        kill -0 "$wl_pid" 2>/dev/null || fail "node $wl_n exited before listening"
        sleep 0.1
    done
    fail "node $wl_n did not start listening"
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
    remove_pid "$st_pid"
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
            | awk -F '\t' 'NR > 1 && $4 == "yes"' | wc -l | tr -d ' ')
        [ "$up" = "$2" ] && return 0
        sleep 0.1
    done
    fail "node $1 does not see $2 nodes up: $("$BIN" --server "$(url "$1")" node list 2>&1)"
}

wait_voters() {
    wv_node=$1
    wv_want=$2
    for _ in $(seq 1 400); do
        got=$("$BIN" --server "$(url "$wv_node")" info 2> /dev/null | awk '$1 == "voter_replicas:" { print $2 }')
        [ "$got" = "$wv_want" ] && return 0
        sleep 0.1
    done
    fail "voters at node $wv_node stayed '$got', expected '$wv_want': $("$BIN" --server "$(url "$wv_node")" info 2>&1)"
}

shards_open() {
    for _ in $(seq 1 600); do
        open=$("$BIN" --server "$(url "$1")" shard list 2> /dev/null \
            | awk -F '\t' 'NR > 1 && $3 == "open" && $4 == "0"' | wc -l | tr -d ' ')
        [ "$open" = 4 ] && return 0
        sleep 0.1
    done
    fail "shards did not open: $("$BIN" --server "$(url "$1")" shard list 2>&1)"
}

# Runs command in background with output to $2 and waits up to $1 * 0.1 s for it
# to exit on its own. Prints exit code to stdout; fails if it does not exit.
run_expect_exit() {
    re_limit=$1
    re_log=$2
    shift 2
    "$@" > "$re_log" 2>&1 &
    re_pid=$!
    PIDS="$PIDS $re_pid"
    for _ in $(seq 1 "$re_limit"); do
        if ! kill -0 "$re_pid" 2>/dev/null; then
            re_code=0
            { wait "$re_pid" || re_code=$?; } 2>/dev/null
            remove_pid "$re_pid"
            echo "$re_code"
            return 0
        fi
        sleep 0.1
    done
    kill -KILL "$re_pid" 2>/dev/null || true
    wait "$re_pid" 2>/dev/null || true
    remove_pid "$re_pid"
    fail "command did not exit within $((re_limit / 10))s: $* (log: $(cat "$re_log"))"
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

# Extracts comma-separated integer list of JSON array field $2 from single-line JSON $1.
json_int_array() {
    printf '%s\n' "$1" | sed -n "s/.*\"$2\":\\[\\([0-9, ]*\\)\\].*/\\1/p" | tr -d ' '
}

# Returns 0 if integer $1 is in comma-separated list $2.
in_csv() {
    case ",$2," in
        *",$1,"*) return 0 ;;
        *) return 1 ;;
    esac
}

# Counts how many open epochs currently hold node $2 as a member.
open_shards_with_node() {
    os_q=$1
    os_n=$2
    os_c=0
    for os_s in 0 1 2 3; do
        if client "$os_q" shard info "$os_s" | grep -q "phase=open .*[0-9a-f]:${os_n}:[0-9]"; then
            os_c=$((os_c + 1))
        fi
    done
    echo "$os_c"
}

# Counts how many open epochs currently have all 3 members in {3, 4, 5}.
open_shards_on_345() {
    os3_q=$1
    os3_c=0
    for os3_s in 0 1 2 3; do
        line=$(client "$os3_q" shard info "$os3_s" | grep 'phase=open ' || true)
        if [ -n "$line" ] && ! printf '%s\n' "$line" | grep -qE '[0-9a-f]:(1|2|6|7|8):[0-9]'; then
            os3_c=$((os3_c + 1))
        fi
    done
    echo "$os3_c"
}

# Prints the first shard index whose open epoch holds both voters 1 and 2 plus
# one member in {3, 4, 5} (and none of 6, 7, 8), or empty if none.
find_shard_on_12_and_345() {
    fs_q=$1
    for fs_s in 0 1 2 3; do
        line=$(client "$fs_q" shard info "$fs_s" | grep 'phase=open ' || true)
        if [ -n "$line" ] \
            && printf '%s\n' "$line" | grep -qE '[0-9a-f]:1:[0-9]' \
            && printf '%s\n' "$line" | grep -qE '[0-9a-f]:2:[0-9]' \
            && printf '%s\n' "$line" | grep -qE '[0-9a-f]:(3|4|5):[0-9]' \
            && ! printf '%s\n' "$line" | grep -qE '[0-9a-f]:(6|7|8):[0-9]'; then
            echo "$fs_s"
            return 0
        fi
    done
}

# Prints the open epoch number of shard $2 as seen by node $1, or empty.
open_epoch_num() {
    client "$1" --json shard info "$2" \
        | awk '{ gsub(/\{"generation":"/, "\n{\"generation\":\""); print }' \
        | grep '"phase":"open"' \
        | sed -n 's/.*"epoch":\([0-9][0-9]*\).*/\1/p' \
        | tail -n 1
}

# Waits until any active operator rebalance finishes and all 4 shards are open.
wait_rebalance_done() {
    wr_q=$1
    for _ in $(seq 1 400); do
        if ! client "$wr_q" --json info | grep -q '"rebalance":{[^}]*"running":true'; then
            break
        fi
        sleep 0.1
    done
    shards_open "$wr_q"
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

# Starts a single-record publisher WITHOUT message IDs on node $1 for queue $2
# appending `<cursor>\t<data>` to file $3 with payload prefix $4.
start_pub_hidden_live() {
    shl_node=$1
    shl_queue=$2
    shl_out=$3
    shl_prefix=$4
    (
        seq_no=0
        while [ ! -f "$DIR/stop_hidden_pub" ]; do
            seq_no=$((seq_no + 1))
            payload="${shl_prefix}${seq_no}"
            if ack=$("$BIN" --server "$(url "$shl_node")" --json --timeout 2s \
                pub "$shl_queue" "$payload" --retry-timeout 2s 2>> "$DIR/pub_hidden.err"); then
                cur=$(printf '%s\n' "$ack" | sed -n 's/.*"cursor":"\([^"]*\)".*/\1/p')
                if [ -n "$cur" ]; then
                    printf '%s\t%s\n' "$cur" "$payload" >> "$shl_out"
                fi
            fi
            sleep 0.02
        done
    ) &
    shl_fpid=$!
    FEEDER_PIDS="$FEEDER_PIDS $shl_fpid"
    echo "$shl_fpid" > "$DIR/feederpid.hidden"
}

stop_hidden_publisher() {
    : > "$DIR/stop_hidden_pub"
    if [ -f "$DIR/feederpid.hidden" ]; then
        hpid=$(cat "$DIR/feederpid.hidden")
        kill -TERM "$hpid" 2>/dev/null || true
        sleep 0.1
        kill -KILL "$hpid" 2>/dev/null || true
        wait "$hpid" 2>/dev/null || true
        rm -f "$DIR/feederpid.hidden"
    fi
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
                rm -f "$pf"
            fi
        done
    done
}

# ---------------------------------------------------------------------------
# Post-recovery client admission: before `cluster admit-clients`, only admin
# keys are served while non-admin clients receive retryable NotReady (exit 3),
# `cluster info` and `info` report admins-only, and `cluster admit-clients`
# without `--yes` exits 2 with a review on stderr. After `cluster admit-clients
# --yes` (idempotent on repeat), non-admin clients are served, the revoked key
# stays revoked, the pre-disaster join token is refused, destroyed nodes show
# `blocked(destroyed)` and refuse unblock, drained node 6 undrains, and blocked
# non-destroyed node 7 stays blocked until `node unblock 7` brings it back.
# ---------------------------------------------------------------------------
admit_clients_after_recovery() {
    # 1. `cluster info` and `info` both show admins_only before admit-clients.
    ci_txt=$(client 3 cluster info)
    printf '%s\n' "$ci_txt" | grep -q "clients: admins only" \
        || fail "cluster info text missing admins only before admit-clients: $ci_txt"
    ci_json=$(client 3 --json cluster info)
    printf '%s\n' "$ci_json" | grep -q '"admins_only":true' \
        || fail "cluster info --json missing admins_only=true: $ci_json"
    info_txt=$(client 3 info)
    printf '%s\n' "$info_txt" | grep -q "clients: admins only" \
        || fail "info text missing admins only before admit-clients: $info_txt"
    info_json=$(client 3 --json info)
    printf '%s\n' "$info_json" | grep -q '"admins_only":true' \
        || fail "info --json missing admins_only=true: $info_json"

    # 2. Destroyed nodes 1 and 2 show `blocked(destroyed)`; node 6 is `draining`;
    #    blocked non-destroyed node 7 shows `blocked` (not destroyed) and stays down/503.
    expect "$(node_col 3 1 3)" "blocked(destroyed)" "node 1 state after recovery"
    expect "$(node_col 3 2 3)" "blocked(destroyed)" "node 2 state after recovery"
    expect "$(node_col 3 6 3)" "draining" "node 6 state immediately after recovery"
    expect "$(node_col 3 7 3)" "blocked" "node 7 state immediately after recovery"
    expect "$(node_col 3 7 4)" "no" "blocked node 7 up column before unblock"
    if command -v curl > /dev/null 2>&1; then
        expect "$(ready_code 7)" "503" "blocked node 7 readiness before unblock"
    fi

    # Destroying a node makes unblock permanently refused with a clear destroyed reason.
    ub1_code=0
    "$BIN" --server "$(url 3)" node unblock 1 \
        > "$DIR/unblock1.out" 2> "$DIR/unblock1.err" || ub1_code=$?
    [ "$ub1_code" -ne 0 ] || fail "node unblock 1 unexpectedly succeeded on destroyed node"
    grep -qi "destroyed" "$DIR/unblock1.err" \
        || fail "node unblock 1 on destroyed node missing destroyed reason: $(cat "$DIR/unblock1.err")"
    echo "   destroyed nodes 1,2 show blocked(destroyed) and refuse unblock (exit $ub1_code): $(tail -n 1 "$DIR/unblock1.err")"

    # 3. Before admit-clients: admin IS served at 3, 4 and 5; non-admin is NOT served (exit 3).
    for n in 3 4 5; do
        client "$n" info > /dev/null
        na_code=0
        "$BIN" --server "$(url "$n")" --key "$DIR/app.nk" --timeout 2s info \
            > /dev/null 2> "$DIR/pre-admit-app-info-$n.err" || na_code=$?
        expect "$na_code" 3 "non-admin info before admit-clients at node $n (stderr: $(cat "$DIR/pre-admit-app-info-$n.err"))"

        na_code=0
        "$BIN" --server "$(url "$n")" --key "$DIR/app.nk" --timeout 2s read "$Q0" --limit 1 \
            > /dev/null 2> "$DIR/pre-admit-app-read-$n.err" || na_code=$?
        expect "$na_code" 3 "non-admin read before admit-clients at node $n (stderr: $(cat "$DIR/pre-admit-app-read-$n.err"))"
    done
    echo "   before admit-clients: admin served and non-admin turned away (exit 3) at nodes 3, 4 and 5"

    # 4. `cluster admit-clients` without `--yes` prints the review and exits 2 without changing state.
    rev_code=0
    "$BIN" --server "$(url 3)" cluster admit-clients \
        > "$DIR/admit-rev.out" 2> "$DIR/admit-rev.err" || rev_code=$?
    expect "$rev_code" 2 "cluster admit-clients without --yes exit code"
    grep -q "generation: $NEW_GEN" "$DIR/admit-rev.err" \
        || fail "admit-clients review missing generation: $(cat "$DIR/admit-rev.err")"
    grep -q "$APP_PUBKEY" "$DIR/admit-rev.err" \
        || fail "admit-clients review missing active app key: $(cat "$DIR/admit-rev.err")"
    grep -q "node 1 (destroyed)" "$DIR/admit-rev.err" \
        || fail "admit-clients review missing destroyed node 1: $(cat "$DIR/admit-rev.err")"
    grep -q "node 7 (blocked)" "$DIR/admit-rev.err" \
        || fail "admit-clients review missing blocked node 7: $(cat "$DIR/admit-rev.err")"
    grep -qi "revoked" "$DIR/admit-rev.err" \
        || fail "admit-clients review missing revoked-key warning: $(cat "$DIR/admit-rev.err")"
    client 3 --json cluster info | grep -q '"admins_only":true' \
        || fail "admins_only cleared without --yes"

    # 5. Admit clients (`--yes`), verify idempotency and cleared flag.
    ADMIT_OUT=$(client 3 cluster admit-clients --yes)
    echo "   $ADMIT_OUT"
    client 3 cluster admit-clients --yes > /dev/null
    ci_after=$(client 3 --json cluster info)
    printf '%s\n' "$ci_after" | grep -q '"admins_only":false' \
        || fail "cluster info --json still admins_only=true after admit-clients: $ci_after"
    if client 3 cluster info | grep -q "clients: admins only"; then
        fail "cluster info text still mentions admins only after admit-clients"
    fi

    # 6. After admit-clients: both admin and non-admin are served at nodes 3, 4 and 5.
    for n in 3 4 5; do
        client "$n" info > /dev/null
        "$BIN" --server "$(url "$n")" --key "$DIR/app.nk" --timeout 5s info \
            > /dev/null 2> "$DIR/post-admit-app-info-$n.err" \
            || fail "non-admin info failed after admit-clients at node $n: $(cat "$DIR/post-admit-app-info-$n.err")"
    done
    echo "   after admit-clients: both admin and non-admin served at nodes 3, 4 and 5"

    # 7. Verify revoked key stayed revoked on nodes 3, 4 and 5.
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

    # 8. Verify join token from before the disaster is refused.
    tok_code=0
    "$BIN" join --data "$DIR/late-joiner" --seed "$(url 3)" --advertise "$(url 10)" \
        --listen "127.0.0.1:$((BASE + 10))" --token-file "$DIR/pre_token" \
        > "$DIR/pretok-join.out" 2> "$DIR/pretok-join.err" || tok_code=$?
    [ "$tok_code" -ne 0 ] || fail "join with pre-disaster token unexpectedly succeeded"
    rm -rf "$DIR/late-joiner"
    echo "   pre-disaster join token refused (exit $tok_code): $(tail -n 1 "$DIR/pretok-join.err")"

    # 9. Undrain node 6 and unblock node 7 so all five installed surviving nodes are active and up
    #    (while untouched ahead survivor node 8 remains quarantined and down).
    UNDRAIN_OUT=$(client 3 node undrain 6)
    echo "   $UNDRAIN_OUT"
    expect "$(node_col 3 6 3)" "active" "node 6 state after undrain"

    expect "$(node_col 3 7 3)" "blocked" "node 7 still blocked before unblock"
    UNBLOCK_OUT=$(client 3 node unblock 7)
    echo "   $UNBLOCK_OUT"
    expect "$(node_col 3 7 3)" "active" "node 7 state after unblock"
    wait_node_ready 7
    nodes_up 3 5
    expect "$(node_col 3 8 4)" "no" "quarantined ahead node 8 must stay UP=no"
    client 3 config set --max-planned-moves 8 > /dev/null
    echo "   blocked node 7 unblocked, booted in $NEW_GEN, and all 5 installed survivors (3..7) are up (node 8 stays UP=no)"
}

# ---------------------------------------------------------------------------
# Destroyed nodes named in `prepare` count as gone for every shard: all four
# shards recover old epochs and open in the new generation automatically with
# no manual `shard force-end` or `shard confirm-stop`.
# ---------------------------------------------------------------------------
resolve_destroyed_nodes_for_shards() {
    shards_open 3
    echo "   all 4 shards recovered old epochs and opened in $NEW_GEN without manual force-end"
}

# ---------------------------------------------------------------------------
# All-replica epochs whose three members are all among surviving nodes 3, 4 and
# 5 (including node 4 killed with SIGKILL, which counts as intact) must keep
# every acknowledged record with zero loss (`REQUIRE_ALL_REPLICA_ZERO_LOSS=1`). Any loss on epochs missing
# destroyed nodes must be reported in an explicit loss gap (never silent) and
# must match `prepare`'s `shards_losing` / `shards_doubtful`.
# ---------------------------------------------------------------------------
verify_tail_records_policy() {
    vt_node=$1
    vt_shard=$2
    vt_queue=$3
    vt_new_expected=$4
    REQUIRE_ALL_REPLICA_ZERO_LOSS=1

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
        printf("present=%d gapped=%d pre_gaps=%d new=%d\n", present, gapped, gap_n, new_seen)
    }' "$DIR/read.s${vt_shard}.n${vt_node}.jsonl" \
        || fail "verify_tail_records_policy failed on shard $vt_shard queue $vt_queue at node $vt_node"
}

# Verifies that reading $2 at node $1 starting `--after $3` (a cursor inside
# the forgotten hidden epoch) emits `cluster_recovery` at <NEW_GEN>:0:0 as its
# first item, leaks zero old-generation or hidden-epoch records, and delivers
# the exact post-recovery records in $4.
verify_hidden_cursor_read() {
    vh_node=$1
    vh_queue=$2
    vh_after=$3
    vh_new_file=$4
    vh_tag=$5

    "$BIN" --server "$(url "$vh_node")" read "$vh_queue" --after "$vh_after" --format jsonl \
        > "$DIR/read.hidden.${vh_tag}.n${vh_node}.jsonl" \
        2> "$DIR/read.hidden.${vh_tag}.n${vh_node}.err" \
        || fail "read $vh_queue --after $vh_after at node $vh_node failed: $(cat "$DIR/read.hidden.${vh_tag}.n${vh_node}.err")"

    awk -v new_gen="$NEW_GEN" -v new_file="$vh_new_file" '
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
        new_n = 0
        while ((getline line < new_file) > 0) {
            tab = index(line, "\t")
            if (tab == 0) continue
            new_n++
            new_cur[new_n] = substr(line, 1, tab - 1)
            new_data[new_n] = substr(line, tab + 1)
        }
        close(new_file)
        item = 0
        new_seen = 0
    }
    {
        item++
        kind = extract_str($0, "type")
        if (item == 1) {
            if (kind != "gap" || extract_str($0, "gap") != "loss" \
                || extract_str($0, "reason") != "cluster_recovery" \
                || extract_str($0, "next_after") != new_gen ":0:0") {
                printf("expected cluster_recovery gap first, got: %s\n", $0) > "/dev/stderr"
                exit 1
            }
            next
        }
        if (kind != "record") {
            printf("unexpected non-record after cluster_recovery gap: %s\n", $0) > "/dev/stderr"
            exit 1
        }
        cur = extract_str($0, "cursor")
        data = extract_str($0, "data")
        new_seen++
        if (new_seen > new_n || cur != new_cur[new_seen] || data != new_data[new_seen]) {
            printf("record %d mismatch after hidden cursor: got %s/%s expected %s/%s\n",
                new_seen, cur, data, new_cur[new_seen], new_data[new_seen]) > "/dev/stderr"
            exit 1
        }
    }
    END {
        if (item < 1) {
            printf("empty stream for hidden cursor (expected cluster_recovery gap)\n") > "/dev/stderr"
            exit 1
        }
        if (new_seen != new_n) {
            printf("expected %d new-generation records after hidden cursor, got %d\n", new_n, new_seen) > "/dev/stderr"
            exit 1
        }
    }' "$DIR/read.hidden.${vh_tag}.n${vh_node}.jsonl" \
        || fail "verify_hidden_cursor_read ($vh_tag: --after $vh_after) failed at node $vh_node"
}

echo "== 1. setup: eight nodes (voters 1,2,3; non-voters 4..8), R=3, keys, token, drain 6, block 7, hidden epoch on [1,2,8]"
"$BIN" init --data "$DIR/n1" --advertise "$(url 1)" --admin-key-out "$DIR/admin.nk" \
    --listen "127.0.0.1:$((BASE + 1))" --shards 4 --replication 3 2> "$DIR/init.log" \
    || fail "init: $(cat "$DIR/init.log")"
export AUTOBUS_KEY="$DIR/admin.nk"
start_node 1
nodes_up 1 1

(umask 077 && : > "$DIR/token")
client 1 token create --ttl 10m --uses 7 > "$DIR/token"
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

for n in 4 5 6 7; do
    join_node "$n" 1 --roles storage,sequencer
    start_node "$n"
done
nodes_up 1 7
nodes_up 7 7
wait_voters 7 "1,2,3"

# Add an active non-admin client key so post-recovery admins-only gating is checked.
"$BIN" key gen --out "$DIR/app.nk" > "$DIR/app-keygen.out" 2> "$DIR/app-keygen.err" \
    || fail "app key gen: $(cat "$DIR/app-keygen.err")"
APP_PUBKEY=$(awk '$1 == "public_key:" { print $2 }' "$DIR/app-keygen.out")
[ -n "$APP_PUBKEY" ] || fail "app key gen did not print public_key: $(cat "$DIR/app-keygen.out")"
client 1 key add "$APP_PUBKEY" --perms publish,read --name rec-app > /dev/null
client 4 info > /dev/null
"$BIN" --server "$(url 4)" --key "$DIR/app.nk" pub rec-app-check "app-ok" --id "app-ok" \
    > /dev/null 2> "$DIR/app-pre.err" \
    || fail "active non-admin key failed before disaster: $(cat "$DIR/app-pre.err")"
echo "   created and exercised active non-admin key $APP_PUBKEY (rec-app)"

# Add, exercise, and revoke a client key so revocation must carry over.
"$BIN" key gen --out "$DIR/revoked.nk" > "$DIR/keygen.out" 2> "$DIR/keygen.err" \
    || fail "key gen: $(cat "$DIR/keygen.err")"
REVOKED_PUBKEY=$(awk '$1 == "public_key:" { print $2 }' "$DIR/keygen.out")
[ -n "$REVOKED_PUBKEY" ] || fail "key gen did not print public_key: $(cat "$DIR/keygen.out")"
client 1 key add "$REVOKED_PUBKEY" --perms publish,read --name rec-revoked > /dev/null
client 4 info > /dev/null
"$BIN" --server "$(url 4)" --key "$DIR/revoked.nk" pub rec-key-check "before-revoke" --id "before-revoke" \
    > /dev/null 2> "$DIR/rev-pre.err" \
    || fail "revoked key failed before revoke: $(cat "$DIR/rev-pre.err")"
client 1 key revoke "$REVOKED_PUBKEY" > /dev/null
for n in 3 4 5; do
    client "$n" info > /dev/null
    code=0
    "$BIN" --server "$(url "$n")" --key "$DIR/revoked.nk" --timeout 2s info \
        > /dev/null 2> "$DIR/rev-check-$n.err" || code=$?
    expect "$code" 4 "revoked key before disaster at node $n (stderr: $(cat "$DIR/rev-check-$n.err"))"
done
echo "   created, used and revoked client key $REVOKED_PUBKEY (rec-revoked)"

# Create an unspent pre-disaster join token; recovery must clear all tokens.
(umask 077 && : > "$DIR/pre_token")
client 1 token create --ttl 30m --uses 2 > "$DIR/pre_token"
echo "   created unspent pre-disaster join token"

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

# Drain node 6 so draining state carries over across the disaster.
client 1 node drain 6 > /dev/null
drained=""
for _ in $(seq 1 600); do
    st=$(node_col 1 6 3)
    left=$(node_col 1 6 14)
    if [ "$st" = "draining" ] && [ "$left" = "0" ]; then
        drained=yes
        break
    fi
    sleep 0.05
done
[ -n "$drained" ] || fail "node 6 did not finish draining"
shards_open 1
echo "   node 6 drained (state=draining, TO_LEAVE=0)"

# Rebalance so node 7 holds shard copies before it is blocked, then start
# publishers so node 7 stores records before being blocked.
if [ "$(open_shards_with_node 1 7)" -eq 0 ]; then
    client 1 shard rebalance > /dev/null
    for _ in $(seq 1 300); do
        [ "$(open_shards_with_node 1 7)" -ge 1 ] && break
        sleep 0.1
    done
    shards_open 1
fi
echo "   node 7 holds seats on $(open_shards_with_node 1 7)/4 shards before block"

OLD_GEN=$(client 1 --json info | sed -n 's/.*"active_generation":"\([^"]*\)".*/\1/p')
[ -n "$OLD_GEN" ] || fail "could not read active_generation from node 1"
echo "   old generation: $OLD_GEN"

# Start four continuous publishers: shards 0,1 WITH message IDs; shards 2,3 WITHOUT.
start_pub_with_id 3 "$Q0" 0
start_pub_with_id 4 "$Q1" 1
start_pub_no_id 3 "$Q2" 2
start_pub_no_id 5 "$Q3" 3

# Let every shard accumulate >= 10 records while node 7 is still active.
for s in 0 1 2 3; do
    ready=""
    for _ in $(seq 1 300); do
        cnt=$(wc -l < "$DIR/acked.$s")
        if [ "$cnt" -ge 10 ]; then
            ready=yes
            break
        fi
        sleep 0.1
    done
    [ -n "$ready" ] || fail "shard $s did not reach 10 acked records before blocking node 7"
done

# Block node 7 (NOT named as destroyed later) so it carries over as blocked,
# accepts `install`, stays blocked until `node unblock 7`, and leaves shards whole.
client 1 node block 7 > /dev/null
blocked7=""
for _ in $(seq 1 300); do
    st=$(node_col 3 7 3)
    up=$(node_col 3 7 4)
    if [ "$st" = "blocked" ] && [ "$up" = "no" ]; then
        blocked7=yes
        break
    fi
    sleep 0.05
done
[ -n "$blocked7" ] || fail "node 7 did not settle to state=blocked up=no"
shards_open 1
echo "   node 7 blocked before disaster (state=blocked, up=no)"

# Ensure at least one open shard sits solely on surviving nodes [3, 4, 5] (for
# the all-survivors zero-loss tail rule) AND at least one open shard sits on
# [1, 2, X] with X in {3, 4, 5} (so pausing 3..7 lets {1, 2, 8} decide that
# epoch and open a single hidden epoch on [1, 2, 8]).
HIDDEN_SHARD=$(find_shard_on_12_and_345 1 || true)
if [ "$(open_shards_on_345 1)" -eq 0 ] || [ -z "$HIDDEN_SHARD" ]; then
    for pair in "1:2" "2:3" "1:3" "2:2" "3:4"; do
        w12=${pair%:*}
        w345=${pair#*:}
        for n in 1 2; do
            client 1 node update "$n" --weight "$w12" > /dev/null
        done
        for n in 3 4 5; do
            client 1 node update "$n" --weight "$w345" > /dev/null
        done
        client 1 shard rebalance > /dev/null
        wait_rebalance_done 1
        HIDDEN_SHARD=$(find_shard_on_12_and_345 1 || true)
        if [ "$(open_shards_on_345 1)" -ge 1 ] && [ -n "$HIDDEN_SHARD" ]; then
            break
        fi
    done
fi
ALL345_COUNT=$(open_shards_on_345 1)
[ "$ALL345_COUNT" -ge 1 ] || fail "expected at least one open shard on [3, 4, 5] before disaster"
[ -n "$HIDDEN_SHARD" ] || fail "expected at least one open shard on [1, 2, X] (X in {3,4,5}) before disaster"
HIDDEN_QUEUE=$(cat "$DIR/q.$HIDDEN_SHARD")
HIDDEN_BEFORE_EPOCH=$(open_epoch_num 1 "$HIDDEN_SHARD")
[ -n "$HIDDEN_BEFORE_EPOCH" ] || fail "could not read open epoch of hidden candidate shard $HIDDEN_SHARD"
echo "   $ALL345_COUNT/4 open shard(s) solely on [3, 4, 5]; shard $HIDDEN_SHARD ($HIDDEN_QUEUE, epoch $HIDDEN_BEFORE_EPOCH) sits on [1, 2, {3|4|5}]"

# Wait until every queue has at least 20 more acknowledged records in the current layout.
for s in 0 1 2 3; do
    base=$(wc -l < "$DIR/acked.$s")
    target=$((base + 20))
    ready=""
    for _ in $(seq 1 400); do
        cnt=$(wc -l < "$DIR/acked.$s")
        if [ "$cnt" -ge "$target" ]; then
            ready=yes
            break
        fi
        sleep 0.1
    done
    [ -n "$ready" ] || fail "shard $s did not reach $target acked records before disaster"
done

# Note every pre-disaster epoch whose 3 replicas are all among {3, 4, 5}.
ALLREP_EPOCHS_TOTAL=0
for s in 0 1 2 3; do
    raw=$(client 3 --json shard info "$s")
    printf '%s\n' "$raw" \
        | awk '{ gsub(/\{"generation":"/, "\n{\"generation\":\""); print }' \
        | grep '"epoch":' \
        | while IFS= read -r ep_line; do
            ep_num=$(printf '%s\n' "$ep_line" | sed -n 's/.*"epoch":\([0-9][0-9]*\).*/\1/p')
            reps=$(printf '%s\n' "$ep_line" | sed -n 's/.*"replicas":\[\([^]]*\)\].*/\1/p')
            if [ -n "$ep_num" ] && [ -n "$reps" ]; then
                if ! printf '%s\n' "$reps" | grep -qE ':(1|2|6|7|8):'; then
                    printf '%s ' "$ep_num" >> "$DIR/allrep_epochs.$s"
                fi
            fi
        done
    if [ -s "$DIR/allrep_epochs.$s" ]; then
        ALLREP_EPOCHS_TOTAL=$((ALLREP_EPOCHS_TOTAL + 1))
    fi
done
[ "$ALLREP_EPOCHS_TOTAL" -ge 1 ] || fail "recorded zero all-survivors epochs on [3, 4, 5]"

# Stop the four step-1 publishers cleanly before pausing observers/survivors,
# pause planned moves so newly joined node 8 takes zero seats before the
# snapshot, and join ahead survivor node 8.
stop_publishers_after_disaster
BEFORE_EARLY_CUR=$(awk -F '\t' 'NR == 1 { print $1 }' "$DIR/acked.$HIDDEN_SHARD")
BEFORE_LAST_CUR=$(awk -F '\t' 'END { print $1 }' "$DIR/acked.$HIDDEN_SHARD")
[ -n "$BEFORE_EARLY_CUR" ] || fail "missing early pre-hidden cursor on shard $HIDDEN_SHARD"
[ -n "$BEFORE_LAST_CUR" ] || fail "missing last pre-hidden cursor on shard $HIDDEN_SHARD"

client 1 config set --max-planned-moves 0 > /dev/null
join_node 8 1 --roles storage,sequencer
start_node 8
nodes_up 1 7
expect "$(open_shards_with_node 1 8)" "0" "node 8 open shard seats before observer pause"
echo "   joined active non-voter node 8 (0 seats at snapshot; max_planned_moves=0 holds trickle)"

# Pause surviving installers (3, 4, 5, 7) with SIGSTOP first, wait for observer
# node 6 to catch up past the committed slot frozen at SIGSTOP, confirm no
# epoch has changed yet on observer 6, then pause observer 6 with SIGSTOP.
for n in 3 4 5 7; do
    kill -STOP "$(cat "$DIR/pid_$n")"
done
SLOT_FLOOR=$(json_num "$(client 1 --json info)" applied_slot)
case "$SLOT_FLOOR" in
    '' | *[!0-9]*) fail "could not read applied_slot from node 1 after pausing 3,4,5,7" ;;
esac
caught_up=""
for _ in $(seq 1 80); do
    slot6=$(json_num "$(client 6 --json info)" applied_slot)
    if [ -n "$slot6" ] && [ "$slot6" -ge "$SLOT_FLOOR" ]; then
        caught_up=yes
        break
    fi
    sleep 0.05
done
[ -n "$caught_up" ] || fail "observer node 6 did not catch up to slot $SLOT_FLOOR before pause"
expect "$(open_epoch_num 6 "$HIDDEN_SHARD")" "$HIDDEN_BEFORE_EPOCH" \
    "observer node 6 open epoch on shard $HIDDEN_SHARD before pause"
expect "$(node_col 6 3 4)" "yes" "observer node 6 still sees node 3 up before pause"
kill -STOP "$(cat "$DIR/pid_6")"
echo "   paused 3,4,5,7 then caught up observer 6 to slot $slot6 (>= $SLOT_FLOOR) and paused observer 6 before hidden epoch"

# With 3,4,5,6,7 paused, voters 1 and 2 with node 8 mark them down, decide the
# previous epoch on shard $HIDDEN_SHARD, and open exactly one hidden epoch on
# [1, 2, 8]. Publish records into that hidden epoch so only 1, 2 and 8 hold it.
HIDDEN_EPOCH=""
for _ in $(seq 1 250); do
    cur_ep=$(open_epoch_num 1 "$HIDDEN_SHARD")
    line=$(client 1 shard info "$HIDDEN_SHARD" | grep 'phase=open ' || true)
    if [ -n "$cur_ep" ] && [ "$cur_ep" -gt "$HIDDEN_BEFORE_EPOCH" ] \
        && printf '%s\n' "$line" | grep -qE '[0-9a-f]:1:[0-9]' \
        && printf '%s\n' "$line" | grep -qE '[0-9a-f]:2:[0-9]' \
        && printf '%s\n' "$line" | grep -qE '[0-9a-f]:8:[0-9]'; then
        HIDDEN_EPOCH=$cur_ep
        break
    fi
    sleep 0.1
done
[ -n "$HIDDEN_EPOCH" ] || fail "voters 1,2 and node 8 did not open a hidden epoch on shard $HIDDEN_SHARD: $(client 1 shard info "$HIDDEN_SHARD")"
expect "$HIDDEN_EPOCH" "$((HIDDEN_BEFORE_EPOCH + 1))" "exactly one hidden epoch opened on shard $HIDDEN_SHARD"

: > "$DIR/hidden_acked"
for i in 1 2 3 4 5; do
    hnode=1
    [ "$i" -ge 4 ] && hnode=8
    hpayload="hidden-s${HIDDEN_SHARD}-m${i}"
    hpub=$("$BIN" --server "$(url "$hnode")" --json pub "$HIDDEN_QUEUE" "$hpayload" \
        --retry-timeout 15s 2> "$DIR/hidden_pub.err") \
        || fail "publish hidden record $i via node $hnode failed: $(cat "$DIR/hidden_pub.err")"
    hcur=$(json_str "$hpub" cursor)
    case "$hcur" in
        "${OLD_GEN}:${HIDDEN_EPOCH}:"*) ;;
        *) fail "hidden record $i landed at unexpected cursor $hcur (expected ${OLD_GEN}:${HIDDEN_EPOCH}:*)" ;;
    esac
    printf '%s\t%s\n' "$hcur" "$hpayload" >> "$DIR/hidden_acked"
done
HIDDEN_FIRST_CUR=$(awk -F '\t' 'NR == 1 { print $1 }' "$DIR/hidden_acked")
HIDDEN_LAST_CUR=$(awk -F '\t' 'NR == 5 { print $1 }' "$DIR/hidden_acked")
hread8=$(client 8 read "$HIDDEN_QUEUE" --after "$BEFORE_LAST_CUR")
for i in 1 2 3 4 5; do
    printf '%s\n' "$hread8" | grep -q "hidden-s${HIDDEN_SHARD}-m${i}" \
        || fail "ahead survivor node 8 did not serve hidden record $i"
done
echo "   opened hidden epoch $HIDDEN_EPOCH on shard $HIDDEN_SHARD ([1, 2, 8]) and committed 5 records ($HIDDEN_FIRST_CUR..$HIDDEN_LAST_CUR)"

# Run a live publisher on the hidden epoch right as voters 1 and 2 are killed.
start_pub_hidden_live 1 "$HIDDEN_QUEUE" "$DIR/hidden_acked" "hidden-s${HIDDEN_SHARD}-live-"
sleep 0.3

echo "== 2. kill voters 1 and 2 with SIGKILL while publisher runs; stop ahead node 8; resume 3..7"
stop_node 1 KILL 137
stop_node 2 KILL 137
rm -rf "$DIR/n1" "$DIR/n2"
[ ! -e "$DIR/n1" ] && [ ! -e "$DIR/n2" ] || fail "destroyed node directories still exist"
stop_hidden_publisher

# Stop ahead survivor node 8 cleanly BEFORE resuming 3..7 so it stays offline
# through prepare/install and cannot replicate post-snapshot slots to 3..7.
stop_node 8 TERM 0
echo "   stopped ahead survivor node 8 cleanly before resuming 3..7"

for n in 3 4 5 6 7; do
    kill -CONT "$(cat "$DIR/pid_$n")"
done

# Wait for surviving unblocked nodes 3, 4, 5 and 6 to lose readiness and say so.
for n in 3 4 5 6; do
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
echo "   nodes 3, 4, 5 and 6 logged 'not ready: clients are turned away'"

# Confirm surviving nodes refuse client reads/info and cannot decide a mutation.
for n in 3 4 5 6; do
    code=0
    "$BIN" --server "$(url "$n")" --timeout 2s info \
        > "$DIR/noquorum-info-$n.out" 2> "$DIR/noquorum-info-$n.err" || code=$?
    expect "$code" 3 "node $n info without majority (stderr: $(cat "$DIR/noquorum-info-$n.err"))"
done
code=0
"$BIN" --server "$(url 3)" --timeout 2s node undrain 6 \
    > "$DIR/noquorum-undrain.out" 2> "$DIR/noquorum-undrain.err" || code=$?
[ "$code" -ne 0 ] || fail "node undrain 6 unexpectedly succeeded without voter majority"
echo "   surviving nodes refuse info (exit 3) and cannot decide node undrain 6 (exit $code): $(tail -n 1 "$DIR/noquorum-undrain.err")"

for s in 0 1 2 3; do
    echo "   shard $s ($(cat "$DIR/q.$s")): $(wc -l < "$DIR/acked.$s") pre-pause acked record(s) saved"
done
echo "   shard $HIDDEN_SHARD ($HIDDEN_QUEUE): $(wc -l < "$DIR/hidden_acked") hidden-epoch record(s) saved (epoch $HIDDEN_EPOCH)"

echo "== 3. stop nodes 3,5,6,7 (TERM) and crash node 4 (KILL); inspect 3..8; export from observer 6"
for n in 3 5 6 7; do
    stop_node "$n" TERM 0
done
stop_node 4 KILL 137

# Preserve a pre-install copy of node 4 for step 7, and throwaway copies for step 4 checks.
cp -a "$DIR/n4" "$DIR/n4-old"
cp -a "$DIR/n3" "$DIR/n3-refusal"
cp -a "$DIR/n4" "$DIR/n4-refusal"
cp -a "$DIR/n4" "$DIR/n4-textprep"

for n in 3 4 5 6 7 8; do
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
    echo "$applied" > "$DIR/applied.$n"
    if [ "$n" = 4 ]; then
        grep -q '"stopped_cleanly":false' "$DIR/inspect.4.json" \
            || fail "crashed node 4 inspect did not report stopped_cleanly=false: $(cat "$DIR/inspect.4.json")"
        echo "   node 4: registry_applied=$applied (crashed via SIGKILL, stopped_cleanly=false, clean --verify-crc)"
    else
        echo "   node $n: registry_applied=$applied (clean inspect with --verify-crc)"
    fi
done

SNAP_NODE=6
SNAP_SLOT=$(cat "$DIR/applied.6")
NODE8_SLOT=$(cat "$DIR/applied.8")
for n in 3 4 5 7; do
    ap_n=$(cat "$DIR/applied.$n")
    [ "$SNAP_SLOT" -ge "$ap_n" ] \
        || fail "observer node 6 (slot $SNAP_SLOT) fell behind node $n (slot $ap_n)"
done
[ "$NODE8_SLOT" -gt "$SNAP_SLOT" ] \
    || fail "ahead survivor node 8 (slot $NODE8_SLOT) is not ahead of observer node 6 (slot $SNAP_SLOT)"

EXPORT_JSON=$("$BIN" --json local snapshot-export --data "$DIR/n$SNAP_NODE" --out "$DIR/snapshot.bin" \
    2> "$DIR/export.err") || fail "local snapshot-export on observer node $SNAP_NODE failed: $(cat "$DIR/export.err")"
EXP_SLOT=$(json_num "$EXPORT_JSON" slot)
EXP_GEN=$(json_str "$EXPORT_JSON" generation)
expect "$EXP_SLOT" "$SNAP_SLOT" "exported snapshot slot"
expect "$EXP_GEN" "$OLD_GEN" "exported snapshot generation"
printf '%s\n' "$EXPORT_JSON" | grep -q '"whole":true' \
    || fail "exported snapshot is not whole: $EXPORT_JSON"
echo "   exported snapshot from observer node $SNAP_NODE at slot $EXP_SLOT (generation $EXP_GEN, whole=true; offline node 8 is ahead at slot $NODE8_SLOT)"

echo "== 4. prepare new generation (voters 3,4,5; destroyed 1,2) and check outputs & refusals"
"$BIN" --json local recover-cluster prepare \
    --data "$DIR/n$SNAP_NODE" \
    --snapshot "$DIR/snapshot.bin" \
    --out "$DIR/recovery.bundle" \
    --voters 3,4,5 \
    --confirm-destroyed-voters 1,2 \
    > "$DIR/prepare.out" 2> "$DIR/prepare.err" \
    || fail "local recover-cluster prepare failed: $(cat "$DIR/prepare.err")"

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
printf '%s\n' "$PREP_JSON" | grep -q '"others":\[6,7,8\]' \
    || fail "prepare others expected [6,7,8]: $PREP_JSON"
printf '%s\n' "$PREP_JSON" | grep -q '"blocked":\[1,2,7\]' \
    || fail "prepare blocked expected [1,2,7]: $PREP_JSON"
printf '%s\n' "$PREP_JSON" | grep -q '"shards_losing":\[' \
    || fail "prepare JSON missing shards_losing: $PREP_JSON"
printf '%s\n' "$PREP_JSON" | grep -q '"shards_doubtful":\[' \
    || fail "prepare JSON missing shards_doubtful: $PREP_JSON"
printf '%s\n' "$PREP_JSON" | grep -q '"keys":\[' \
    || fail "prepare JSON missing keys: $PREP_JSON"
if printf '%s\n' "$PREP_JSON" | grep -q '"admin_keys"'; then
    fail "prepare JSON still contains removed admin_keys field: $PREP_JSON"
fi
[ -f "$DIR/n$SNAP_NODE/recovery.json" ] \
    || fail "prepare did not write recovery.json in $DIR/n$SNAP_NODE"

# Check stderr warnings from prepare (including blocked non-destroyed node 7).
grep -q "node 7 is blocked, and not named as destroyed: with this installed it waits until it is unblocked, and epochs can wait for what it holds" "$DIR/prepare.err" \
    || fail "prepare stderr missing blocked-node warning for node 7: $(cat "$DIR/prepare.err")"
grep -q "autobus cluster admit-clients" "$DIR/prepare.err" \
    || fail "prepare stderr missing admit-clients reminder: $(cat "$DIR/prepare.err")"

PREP_LOSING=$(json_int_array "$PREP_JSON" shards_losing)
PREP_DOUBTFUL=$(json_int_array "$PREP_JSON" shards_doubtful)
echo "   prepared new generation $NEW_GEN from slot $PREP_SLOT (shards_losing=[$PREP_LOSING] shards_doubtful=[$PREP_DOUBTFUL])"

# Also check plain-text prepare output format on a throwaway copy.
"$BIN" local recover-cluster prepare \
    --data "$DIR/n4-textprep" \
    --snapshot "$DIR/snapshot.bin" \
    --out "$DIR/textprep.bundle" \
    --voters 3,4,5 \
    --confirm-destroyed-voters 1,2 \
    > "$DIR/prepare.txt" 2> "$DIR/prepare-txt.err" \
    || fail "plain-text prepare failed: $(cat "$DIR/prepare-txt.err")"
grep -q '^shards_losing:' "$DIR/prepare.txt" \
    || fail "plain-text prepare missing shards_losing: $(cat "$DIR/prepare.txt")"
grep -q '^shards_doubtful:' "$DIR/prepare.txt" \
    || fail "plain-text prepare missing shards_doubtful: $(cat "$DIR/prepare.txt")"
if grep -q '^admin_keys:' "$DIR/prepare.txt"; then
    fail "plain-text prepare still prints admin_keys: $(cat "$DIR/prepare.txt")"
fi
grep -q "^key: $APP_PUBKEY publish,read rec-app$" "$DIR/prepare.txt" \
    || fail "plain-text prepare missing active app key line: $(cat "$DIR/prepare.txt")"
grep -q "^key: $REVOKED_PUBKEY revoked rec-revoked$" "$DIR/prepare.txt" \
    || fail "plain-text prepare missing revoked key line: $(cat "$DIR/prepare.txt")"
grep -q '^key: U[^ ]* publish,read,admin -$' "$DIR/prepare.txt" \
    || fail "plain-text prepare missing root admin key line: $(cat "$DIR/prepare.txt")"
echo "   verified plain-text prepare output (shards_losing, shards_doubtful, keys with revoked, no admin_keys)"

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
grep -q "it was destroyed or removed" "$DIR/ref-dest-inst.err" \
    || fail "install on destroyed voter 3 missing reason: $(cat "$DIR/ref-dest-inst.err")"
echo "   refused install on destroyed voter 3 copy: $(cat "$DIR/ref-dest-inst.err")"

# Refusal 4b & 4c: install on a running node, then (after stopping it) on a node of another cluster.
"$BIN" init --data "$DIR/other-n1" --advertise "$(url 10)" --admin-key-out "$DIR/other-admin.nk" \
    --listen "127.0.0.1:$((BASE + 10))" --shards 1 --replication 1 2> "$DIR/other-init.log" \
    || fail "init other cluster: $(cat "$DIR/other-init.log")"
"$BIN" run --data "$DIR/other-n1" >> "$DIR/run_other.log" 2>&1 &
other_pid=$!
PIDS="$PIDS $other_pid"
echo "$other_pid" > "$DIR/pid_other"
for _ in $(seq 1 300); do
    if grep -q "listening on" "$DIR/run_other.log" \
        && "$BIN" --server "$(url 10)" --key "$DIR/other-admin.nk" --timeout 2s info > /dev/null 2>&1; then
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
remove_pid "$other_pid"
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

# Refusal 4g: install on offline ahead survivor node 8 must be refused because
# node 8 knows more than observer node 6's snapshot.
code=0
"$BIN" local recover-cluster install \
    --data "$DIR/n8" \
    --bundle "$DIR/recovery.bundle" \
    > "$DIR/ref-ahead8.out" 2> "$DIR/ref-ahead8.err" || code=$?
[ "$code" -ne 0 ] || fail "install on ahead survivor node 8 unexpectedly succeeded"
grep -q "knows of slot" "$DIR/ref-ahead8.err" \
    || fail "install on ahead survivor node 8 missing 'knows of slot': $(cat "$DIR/ref-ahead8.err")"
grep -q "and the snapshot ends at $SNAP_SLOT" "$DIR/ref-ahead8.err" \
    || fail "install on ahead survivor node 8 missing snapshot end slot $SNAP_SLOT: $(cat "$DIR/ref-ahead8.err")"
echo "   refused install on ahead survivor node 8 (slot $NODE8_SLOT > $SNAP_SLOT): $(cat "$DIR/ref-ahead8.err")"

echo "== 5. install on 3, 4, 5, 6 and blocked node 7 (SIGKILL node 5 install, then repeat)"
for n in 3 4 6 7; do
    INST_JSON=$("$BIN" --json local recover-cluster install \
        --data "$DIR/n$n" --bundle "$DIR/recovery.bundle" 2> "$DIR/install$n.err") \
        || fail "install on node $n failed: $(cat "$DIR/install$n.err")"
    expect "$(json_num "$INST_JSON" node)" "$n" "install node $n id"
    expect "$(json_str "$INST_JSON" generation)" "$NEW_GEN" "install node $n generation"
    printf '%s\n' "$INST_JSON" | grep -q '"repeat":false' \
        || fail "first install on node $n did not report repeat=false: $INST_JSON"
    echo "   installed on node $n (replica=$(json_num "$INST_JSON" replica), repeat=false)"
done

# Preserve a post-install (pre-first-boot in NEW_GEN) copy of node 4 for step 7.
cp -a "$DIR/n4" "$DIR/n4-post-install"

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

echo "== 6. start 3..7 and quarantined ahead node 8; verify admins-only, unblock 7, auto recovery, hidden gaps, ID hold"
for n in 3 4 5 6 7; do
    launch_node "$n"
done
for n in 3 4 5 6; do
    wait_node_ready "$n"
done
wait_node_listening 7
nodes_up 3 4
wait_voters 3 "3,4,5"
wait_voters 4 "3,4,5"
wait_voters 5 "3,4,5"
expect "$(client 3 --json info | sed -n 's/.*"active_generation":"\([^"]*\)".*/\1/p')" \
    "$NEW_GEN" "active_generation after restart"
echo "   nodes 3, 4, 5 and 6 are up in generation $NEW_GEN with voters 3,4,5; blocked node 7 listens unready"

# Start ahead survivor node 8 untouched against the recovered cluster. It must
# stay quarantined (log "recovery generation mismatch" on stderr, stay unready
# and UP=no) while the recovered cluster runs and takes nothing from it.
"$BIN" run --data "$DIR/n8" > "$DIR/run8_quarantine.log" 2>&1 &
q8_pid=$!
PIDS="$PIDS $q8_pid"
echo "$q8_pid" > "$DIR/pid_q8"
q8_mismatch=""
for _ in $(seq 1 200); do
    if grep -q "listening on" "$DIR/run8_quarantine.log" \
        && grep -q "recovery generation mismatch" "$DIR/run8_quarantine.log"; then
        q8_mismatch=yes
        break
    fi
    kill -0 "$q8_pid" 2>/dev/null || fail "quarantined ahead node 8 exited unexpectedly: $(cat "$DIR/run8_quarantine.log")"
    sleep 0.1
done
[ -n "$q8_mismatch" ] \
    || fail "quarantined ahead node 8 did not log 'recovery generation mismatch': $(cat "$DIR/run8_quarantine.log")"
if grep -q "autobus: ready: clients are admitted" "$DIR/run8_quarantine.log"; then
    fail "quarantined ahead node 8 unexpectedly became ready"
fi
code=0
"$BIN" --server "$(url 8)" --timeout 1s info > "$DIR/q8-info.out" 2> "$DIR/q8-info.err" || code=$?
expect "$code" 3 "quarantined ahead node 8 info exit code (stderr: $(cat "$DIR/q8-info.err"))"
if command -v curl > /dev/null 2>&1; then
    expect "$(ready_code 8)" "503" "quarantined ahead node 8 readiness"
fi
expect "$(node_col 3 8 4)" "no" "quarantined ahead node 8 UP column on node 3"
echo "   untouched ahead survivor node 8 started against $NEW_GEN: logged 'recovery generation mismatch', stayed unready (exit 3) and UP=no"

admit_clients_after_recovery
resolve_destroyed_nodes_for_shards

# Confirm the recovered cluster took no epoch, copy or seat from ahead node 8,
# and node 8 never booted in the new generation.
expect "$(node_col 3 8 4)" "no" "quarantined ahead node 8 UP column after shards open"
q8_boot=$(node_col 3 8 9)
case "$q8_boot" in
    '' | *[!0-9]*) fail "could not read node 8 boot column after recovery: $(client 3 node list)" ;;
esac
[ "$q8_boot" -le "$SNAP_SLOT" ] \
    || fail "quarantined ahead node 8 unexpectedly booted in $NEW_GEN at slot $q8_boot (> $SNAP_SLOT)"
expect "$(open_shards_with_node 3 8)" "0" "quarantined ahead node 8 open shard seats after recovery"
if client 3 --json shard info "$HIDDEN_SHARD" \
    | awk '{ gsub(/\{"generation":"/, "\n{\"generation\":\""); print }' \
    | grep "\"generation\":\"$OLD_GEN\"" \
    | grep -q "\"epoch\":$HIDDEN_EPOCH,"; then
    fail "recovered shard $HIDDEN_SHARD unexpectedly contains hidden epoch $HIDDEN_EPOCH from $OLD_GEN"
fi
if client 3 shard info "$HIDDEN_SHARD" | grep -qE '[0-9a-f]:8:[0-9]'; then
    fail "recovered shard $HIDDEN_SHARD unexpectedly references quarantined ahead node 8"
fi
echo "   recovered cluster took no seat, epoch or copy from quarantined ahead node 8"

# Confirm non-admin key also reads cleanly on nodes 3, 4 and 5 once shards are open.
for n in 3 4 5; do
    "$BIN" --server "$(url "$n")" --key "$DIR/app.nk" --timeout 5s read "$Q0" --limit 1 \
        > /dev/null 2> "$DIR/post-open-app-read-$n.err" \
        || fail "non-admin read failed after shards opened at node $n: $(cat "$DIR/post-open-app-read-$n.err")"
done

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
    for _ in $(seq 1 360); do
        sinfo=$("$BIN" --server "$(url 3)" shard info 0 2>/dev/null || true)
        if printf '%s\n' "$sinfo" | grep -q '^id_ready: true$' \
            && ! printf '%s\n' "$sinfo" | grep -q '^id_hold:'; then
            cleared=yes
            break
        fi
        sleep 0.5
    done
    [ -n "$cleared" ] || fail "shard 0 id_hold did not clear within 180s"
    idpub=$(client 3 --json pub "$Q0" "post-id-after-hold" --id "rec-after-hold-1")
    idcur=$(json_str "$idpub" cursor)
    case "$idcur" in
        "${NEW_GEN}:"*) ;;
        *) fail "post-hold ID publish returned unexpected cursor: $idpub" ;;
    esac
    printf '%s\t%s\n' "$idcur" "post-id-after-hold" >> "$DIR/new_acked.0"
    echo "   id_hold cleared; ID-bearing publish succeeded at $idcur"
fi

# Read back every queue from every surviving node (3..7), verify old records,
# all-survivor zero-loss, loss-shard reporting against `prepare`, single
# cluster_recovery gap at <NEW_GEN>:0:0, and new records.
for s in 0 1 2 3; do
    q=$(cat "$DIR/q.$s")
    for n in 3 4 5 6 7; do
        summary=$(verify_tail_records_policy "$n" "$s" "$q" "$DIR/new_acked.$s")
        echo "   verified shard $s ($q) at node $n: $summary"
        if [ "$n" = 3 ]; then
            pre_gaps=$(printf '%s\n' "$summary" | sed -n 's/.*pre_gaps=\([0-9][0-9]*\).*/\1/p')
            if [ "${pre_gaps:-0}" -gt 0 ]; then
                if ! in_csv "$s" "$PREP_LOSING" && ! in_csv "$s" "$PREP_DOUBTFUL"; then
                    fail "shard $s reported pre-recovery loss gap ($summary) but was absent from prepare shards_losing=[$PREP_LOSING] and shards_doubtful=[$PREP_DOUBTFUL]"
                fi
            fi
        fi
    done
    for n in 4 5 6 7; do
        diff -u "$DIR/read.s${s}.n3.jsonl" "$DIR/read.s${s}.n${n}.jsonl" \
            || fail "node 3 and node $n disagree on read stream of $q"
    done
done

# Verify hidden-epoch handling on shard $HIDDEN_SHARD ($HIDDEN_QUEUE):
# (a) Readers starting over see zero hidden-epoch payloads (the cluster took
#     nothing from live quarantined node 8) and already saw the single
#     cluster_recovery gap covering the hidden epoch above.
for n in 3 4 5 6 7; do
    if grep -q "hidden-s${HIDDEN_SHARD}-" "$DIR/read.s${HIDDEN_SHARD}.n${n}.jsonl"; then
        fail "node $n leaked a hidden-epoch record into start-over read of $HIDDEN_QUEUE"
    fi
done
# (b) Readers resuming from old cursors inside the hidden epoch (first and last)
#     receive the cluster_recovery gap first, zero hidden payloads, then the
#     exact new-generation records.
for n in 3 4 5 6 7; do
    verify_hidden_cursor_read "$n" "$HIDDEN_QUEUE" "$HIDDEN_FIRST_CUR" "$DIR/new_acked.$HIDDEN_SHARD" "first"
    verify_hidden_cursor_read "$n" "$HIDDEN_QUEUE" "$HIDDEN_LAST_CUR" "$DIR/new_acked.$HIDDEN_SHARD" "last"
done
# (c) Readers resuming from old-generation cursors before the hidden epoch
#     (both early and last pre-hidden) still get the cluster_recovery gap and
#     new records with zero hidden payloads leaked.
for pre_cur in "$BEFORE_EARLY_CUR" "$BEFORE_LAST_CUR"; do
    "$BIN" --server "$(url 3)" read "$HIDDEN_QUEUE" --after "$pre_cur" --format jsonl \
        > "$DIR/read.before_hidden.jsonl" 2> "$DIR/read.before_hidden.err" \
        || fail "read $HIDDEN_QUEUE --after $pre_cur failed: $(cat "$DIR/read.before_hidden.err")"
    grep -q "\"reason\":\"cluster_recovery\"" "$DIR/read.before_hidden.jsonl" \
        || fail "read --after $pre_cur missing cluster_recovery reason: $(cat "$DIR/read.before_hidden.jsonl")"
    grep -q "\"next_after\":\"${NEW_GEN}:0:0\"" "$DIR/read.before_hidden.jsonl" \
        || fail "read --after $pre_cur missing next_after ${NEW_GEN}:0:0: $(cat "$DIR/read.before_hidden.jsonl")"
    if grep -q "hidden-s${HIDDEN_SHARD}-" "$DIR/read.before_hidden.jsonl"; then
        fail "read --after $pre_cur leaked a hidden-epoch record"
    fi
    grep -q "post-noid-s${HIDDEN_SHARD}" "$DIR/read.before_hidden.jsonl" \
        || fail "read --after $pre_cur missing post-recovery record"
done
echo "   verified hidden epoch $HIDDEN_EPOCH on $HIDDEN_QUEUE across nodes 3..7: zero leaked payloads; cluster_recovery gap shown to start-over and old-cursor readers ($HIDDEN_FIRST_CUR, $HIDDEN_LAST_CUR, $BEFORE_EARLY_CUR, $BEFORE_LAST_CUR)"

# Confirm quarantined ahead node 8 stayed alive, unready, and excluded through
# all of step 6, then stop it cleanly before step 7.
kill -0 "$q8_pid" 2>/dev/null \
    || fail "quarantined ahead node 8 exited during step 6: $(cat "$DIR/run8_quarantine.log")"
if grep -q "autobus: ready: clients are admitted" "$DIR/run8_quarantine.log"; then
    fail "quarantined ahead node 8 became ready during step 6"
fi
code=0
"$BIN" --server "$(url 8)" --timeout 1s info > "$DIR/q8-info-end.out" 2> "$DIR/q8-info-end.err" || code=$?
expect "$code" 3 "quarantined ahead node 8 info at end of step 6"
expect "$(node_col 3 8 4)" "no" "quarantined ahead node 8 UP column at end of step 6"
nodes_up 3 5
kill -TERM "$q8_pid"
wait "$q8_pid" 2>/dev/null || true
remove_pid "$q8_pid"
rm -f "$DIR/pid_q8"
echo "   quarantined ahead node 8 stayed out through all of step 6 and stopped cleanly"

echo "== 7. old copies of node 4: 'runs elsewhere' while live (no starts file), 'has started as this node' once stopped"
# 7a. While real node 4 runs, both the post-install and pre-install copies exit
#     with "runs elsewhere" and leave no `starts` file behind.
code=$(run_expect_exit 200 "$DIR/run_old4_live.log" \
    "$BIN" run --data "$DIR/n4-post-install" --listen "127.0.0.1:$((BASE + 9))")
[ "$code" -ne 0 ] || fail "post-install copy of node 4 unexpectedly exited 0 while node 4 runs"
grep -q "runs elsewhere" "$DIR/run_old4_live.log" \
    || fail "post-install copy missing 'runs elsewhere': $(cat "$DIR/run_old4_live.log")"
[ ! -e "$DIR/n4-post-install/starts" ] && [ ! -e "$DIR/n4-post-install/meta/starts" ] \
    || fail "post-install copy left a starts file after 'runs elsewhere' refusal"
echo "   while node 4 runs, post-install copy exited ($code) with 'runs elsewhere' and left no starts file"

code=$(run_expect_exit 200 "$DIR/run_pre4_live.log" \
    "$BIN" run --data "$DIR/n4-old" --listen "127.0.0.1:$((BASE + 9))")
[ "$code" -ne 0 ] || fail "pre-install copy of node 4 unexpectedly exited 0 while node 4 runs"
grep -q "runs elsewhere" "$DIR/run_pre4_live.log" \
    || fail "pre-install copy missing 'runs elsewhere': $(cat "$DIR/run_pre4_live.log")"
[ ! -e "$DIR/n4-old/starts" ] && [ ! -e "$DIR/n4-old/meta/starts" ] \
    || fail "pre-install copy left a starts file after 'runs elsewhere' refusal"
echo "   while node 4 runs, pre-install copy exited ($code) with 'runs elsewhere' and left no starts file"

# 7b. Stop real node 4 so it no longer answers (voters 3 and 5 still hold majority).
#     Running the post-install copy on node 4's address must now exit with
#     "has started as this node", and the pre-install copy must fail to peer
#     with "recovery generation mismatch".
stop_node 4 TERM 0

code=$(run_expect_exit 200 "$DIR/run_old4.log" \
    "$BIN" run --data "$DIR/n4-post-install")
[ "$code" -ne 0 ] || fail "post-install copy of node 4 unexpectedly exited 0 after node 4 stopped"
grep -q "has started as this node" "$DIR/run_old4.log" \
    || fail "post-install copy missing 'has started as this node': $(cat "$DIR/run_old4.log")"
echo "   once node 4 stopped, post-install copy exited ($code) with 'has started as this node'"

"$BIN" run --data "$DIR/n4-old" --listen "127.0.0.1:$((BASE + 9))" \
    > "$DIR/run_pre4_stopped.log" 2>&1 &
old4_pid=$!
PIDS="$PIDS $old4_pid"
echo "$old4_pid" > "$DIR/pid_old4"
mismatch=""
for _ in $(seq 1 200); do
    if grep -q "listening on" "$DIR/run_pre4_stopped.log" \
        && grep -q "recovery generation mismatch" "$DIR/run_pre4_stopped.log"; then
        mismatch=yes
        break
    fi
    kill -0 "$old4_pid" 2>/dev/null || fail "pre-install node 4 copy exited unexpectedly: $(cat "$DIR/run_pre4_stopped.log")"
    sleep 0.1
done
[ -n "$mismatch" ] || fail "pre-install node 4 copy did not log 'recovery generation mismatch': $(cat "$DIR/run_pre4_stopped.log")"
if grep -q "autobus: ready: clients are admitted" "$DIR/run_pre4_stopped.log"; then
    fail "pre-install node 4 copy unexpectedly became ready"
fi
code=0
"$BIN" --server "$(url 9)" --timeout 1s info > "$DIR/old4-info.out" 2> "$DIR/old4-info.err" || code=$?
expect "$code" 3 "pre-install node 4 copy info exit code (stderr: $(cat "$DIR/old4-info.err"))"
kill -TERM "$old4_pid"
wait "$old4_pid" 2>/dev/null || true
remove_pid "$old4_pid"
rm -f "$DIR/pid_old4"
echo "   pre-install copy stayed unready (exit 3) and logged 'recovery generation mismatch'"

# Restart real node 4 and confirm the recovered cluster stays healthy.
start_node 4
nodes_up 3 5
wait_voters 3 "3,4,5"
shards_open 3

echo "e2e-recovery: ok"
