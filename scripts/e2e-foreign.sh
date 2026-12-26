#!/bin/sh
# End-to-end check of foreign NATS clients against a real cluster of three
# nodes (--shards 4 --replication 3). Each part is independent and checks the
# foreign client's output against `autobus read` from the same cluster:
#   1. A node goes away: connected to node 1 only, publishing with Nats-Msg-Id
#      and following the queue across SIGTERM of node 1 and SIGKILL of another
#      node. Verifies INFO.connect_urls failover, zero gaps, zero duplicates,
#      and exact match with `autobus read` on all three nodes.
#   2. Reading in pieces and going on after a break, discarding an incomplete
#      batch that loses its 204 EOB without advancing the cursor, and reading
#      a real trimmed gap after retention expires.
#
# Usage: scripts/e2e-foreign.sh [part...]
#   AUTOBUS_BIN           path to prebuilt autobus binary (otherwise cargo builds it)
#   AUTOBUS_FOREIGN_LANG  client implementation to run (default: js)
#   AUTOBUS_E2E_PORT      base TCP port (default: 17690)
#
# Data directories are created under target/ so the store accepts the
# filesystem.
set -eu

cd "$(dirname "$0")/.."
LANG_NAME=${AUTOBUS_FOREIGN_LANG:-js}
JS_DIR=$PWD/crates/autobus-nats/tests/js

if [ "$#" -eq 0 ]; then
    PARTS="1 2"
else
    PARTS="$*"
fi

has_part() {
    for hp_p in $PARTS; do
        [ "$hp_p" = "$1" ] && return 0
    done
    return 1
}

for p in $PARTS; do
    case "$p" in
        1|2) ;;
        *)
            echo "e2e-foreign: unknown part '$p' (supported: 1 2)" >&2
            exit 2
            ;;
    esac
done

case "$LANG_NAME" in
    js)
        command -v node > /dev/null || {
            echo "e2e-foreign: skipped, nothing was checked: node is not installed"
            exit 0
        }
        if [ ! -d "$JS_DIR/node_modules/@nats-io/nats-core" ] \
            || [ ! -d "$JS_DIR/node_modules/@nats-io/jetstream" ]; then
            echo "e2e-foreign: skipped, nothing was checked: @nats-io/nats-core or @nats-io/jetstream is missing in crates/autobus-nats/tests/js/node_modules"
            exit 0
        fi
        ;;
    *)
        echo "e2e-foreign: unsupported AUTOBUS_FOREIGN_LANG '$LANG_NAME'" >&2
        exit 2
        ;;
esac

if has_part 2; then
    command -v python3 > /dev/null || {
        echo "e2e-foreign: skipped, nothing was checked: python3 is not installed"
        exit 0
    }
fi

if [ -n "${AUTOBUS_BIN:-}" ]; then
    BIN=$AUTOBUS_BIN
else
    cargo build --locked -p autobus
    BIN=$PWD/target/debug/autobus
fi

DIR=$(mktemp -d "$PWD/target/e2e-foreign.XXXXXX")
BASE=${AUTOBUS_E2E_PORT:-17690}
PIDS=""
PLAIN_STARTED=0

cleanup() {
    : > "$DIR/p1.stop" 2>/dev/null || true
    for pid in $PIDS; do
        kill -KILL "$pid" 2>/dev/null || true
    done
    for name in 1 2 3 eob_proxy client1; do
        if [ -f "$DIR/pid_$name" ]; then
            pid=$(cat "$DIR/pid_$name" 2>/dev/null || true)
            [ -n "$pid" ] && kill -KILL "$pid" 2>/dev/null || true
        fi
    done
    wait 2>/dev/null || true
    if [ "${AUTOBUS_E2E_KEEP_LOGS:-0}" = "1" ]; then
        echo "e2e-foreign: kept logs under $DIR" >&2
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
    echo "--- node list (node 1) ---" >&2
    "$BIN" --server "$(url 1)" --timeout 2s node list >&2 || true
    echo "--- shard list (node 1) ---" >&2
    "$BIN" --server "$(url 1)" --timeout 2s shard list >&2 || true
    for n in 1 2 3; do
        [ -f "$DIR/run$n.old" ] && tail -n 20 "$DIR/run$n.old" | sed "s/^/node $n (old): /" >&2
        [ -f "$DIR/run$n.log" ] && tail -n 30 "$DIR/run$n.log" | sed "s/^/node $n: /" >&2
    done
    [ -f "$DIR/client.err" ] && [ -s "$DIR/client.err" ] && sed "s/^/client err: /" "$DIR/client.err" >&2
    [ -f "$DIR/foreign.err" ] && [ -s "$DIR/foreign.err" ] && sed "s/^/foreign err: /" "$DIR/foreign.err" >&2
    [ -f "$DIR/eob-proxy.log" ] && sed "s/^/eob-proxy: /" "$DIR/eob-proxy.log" >&2
}

fail() {
    echo "e2e-foreign: FAILED: $1" >&2
    dump_state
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

# Dispatches a foreign client part. Adding another language only adds a branch here.
run_foreign() {
    rf_part=$1
    case "$LANG_NAME" in
        js) node "$JS_DIR/cluster.mjs" "$rf_part" ;;
    esac
}

start_node() {
    sn=$1
    "$BIN" run --data "$DIR/n$sn" --partition-size 64MiB --partition-span 5s \
        >> "$DIR/run$sn.log" 2>&1 &
    pid=$!
    PIDS="$PIDS $pid"
    echo "$pid" > "$DIR/pid_$sn"
    for _ in $(seq 1 300); do
        if grep -q "listening on" "$DIR/run$sn.log" \
            && "$BIN" --server "$(url "$sn")" info > /dev/null 2>&1; then
            return 0
        fi
        kill -0 "$pid" 2>/dev/null || fail "node $sn exited"
        sleep 0.1
    done
    fail "node $sn did not start serving"
}

stop_node() {
    st_n=$1
    st_sig=$2
    st_want=$3
    pid=$(cat "$DIR/pid_$st_n")
    kill "-$st_sig" "$pid"
    code=0
    { wait "$pid" || code=$?; } 2>/dev/null
    rm -f "$DIR/pid_$st_n"
    if [ -f "$DIR/run$st_n.log" ]; then
        cat "$DIR/run$st_n.log" >> "$DIR/run$st_n.old"
        : > "$DIR/run$st_n.log"
    fi
    [ "$code" = "$st_want" ] || fail "node $st_n ended with $code after SIG$st_sig, expected $st_want"
}

nodes_up() {
    for _ in $(seq 1 300); do
        up=$("$BIN" --server "$(url "$1")" node list 2>/dev/null \
            | awk -F '\t' 'NR > 1 && $4 == "yes"' | wc -l)
        [ "$up" = "$2" ] && return 0
        sleep 0.1
    done
    fail "node $1 does not see $2 nodes up"
}

shards_open() {
    for _ in $(seq 1 600); do
        open=$("$BIN" --server "$(url "$1")" shard list 2>/dev/null \
            | awk -F '\t' 'NR > 1 && $3 == "open" && $4 == "0"' | wc -l)
        [ "$open" = 4 ] && return 0
        sleep 0.1
    done
    fail "shards did not open at node $1"
}

wait_voters() {
    for _ in $(seq 1 600); do
        if "$BIN" --server "$(url "$1")" info 2>/dev/null | grep -Eq "^voters: +$2$"; then
            return 0
        fi
        sleep 0.1
    done
    fail "voters did not become $2 at node $1"
}

ensure_plain_cluster() {
    [ "$PLAIN_STARTED" = 1 ] && return 0
    echo "== starting 3-node cluster (--shards 4 --replication 3)"
    "$BIN" init --data "$DIR/n1" --advertise "$(url 1)" --admin-key-out "$DIR/admin.nk" \
        --listen "127.0.0.1:$((BASE + 1))" --shards 4 --replication 3 \
        2> "$DIR/init.log" || fail "init: $(cat "$DIR/init.log")"
    export AUTOBUS_KEY="$DIR/admin.nk"
    start_node 1
    nodes_up 1 1

    (umask 077 && : > "$DIR/token")
    client 1 token create --ttl 10m --uses 2 > "$DIR/token"
    for n in 2 3; do
        "$BIN" join --data "$DIR/n$n" --seed "$(url 1)" --advertise "$(url "$n")" \
            --listen "127.0.0.1:$((BASE + n))" --token-file "$DIR/token" \
            2> "$DIR/join$n.log" || fail "join $n: $(cat "$DIR/join$n.log")"
        start_node "$n"
    done
    nodes_up 1 3
    client 1 node promote 2 3 > /dev/null
    wait_voters 3 "1,2,3"
    shards_open 1

    # Provision a dedicated publish+read client key for foreign clients.
    RW_GEN=$("$BIN" key gen --out "$DIR/rw.nk" --json 2> "$DIR/client.err") \
        || fail "key gen rw: $(cat "$DIR/client.err")"
    RW_PUB=$(printf '%s\n' "$RW_GEN" | sed -n 's/.*"public_key":"\([^"]*\)".*/\1/p')
    [ -n "$RW_PUB" ] || fail "missing public_key in $RW_GEN"
    client 1 key add "$RW_PUB" --perms publish,read --name foreign-rw > /dev/null
    RW_SEED=$(grep -E '^SU[A-Z2-7]+$' "$DIR/rw.nk" | head -n 1)
    [ -n "$RW_SEED" ] || fail "could not extract seed from rw.nk"

    # If Part 2 is scheduled, shorten retention and seed foreign-trim right now
    # so the 121s retention interval ages while Part 1 runs.
    if has_part 2; then
        client 1 config set --retention 121s --force > /dev/null
        TRIM_FIRST=$(client 1 --json pub "foreign-trim" "trim-old-1")
        TRIM_OLD_CURSOR=$(printf '%s\n' "$TRIM_FIRST" | sed -n 's/.*"cursor":"\([^"]*\)".*/\1/p')
        [ -n "$TRIM_OLD_CURSOR" ] || fail "missing cursor in $TRIM_FIRST"
        client 1 pub "foreign-trim" "trim-old-2" > /dev/null
        client 1 pub "foreign-trim" "trim-old-3" > /dev/null
    fi
    PLAIN_STARTED=1
}

wait_event() {
    we_file=$1
    we_pat=$2
    we_after=$3
    we_tries=$4
    for _ in $(seq 1 "$we_tries"); do
        if [ -f "$we_file" ] && tail -n "+$((we_after + 1))" "$we_file" | grep -q "$we_pat"; then
            return 0
        fi
        if [ -f "$DIR/pid_client1" ]; then
            cpid=$(cat "$DIR/pid_client1")
            kill -0 "$cpid" 2>/dev/null || fail "foreign client exited early while waiting for '$we_pat'"
        fi
        sleep 0.1
    done
    fail "timed out waiting for event '$we_pat' in $we_file: $(cat "$we_file" 2>/dev/null || true)"
}

wait_lines_at_least() {
    wl_file=$1
    wl_want=$2
    wl_tries=$3
    for _ in $(seq 1 "$wl_tries"); do
        wl_now=0
        [ -f "$wl_file" ] && wl_now=$(wc -l < "$wl_file" | tr -d ' ')
        if [ "$wl_now" -ge "$wl_want" ]; then
            return 0
        fi
        if [ -f "$DIR/pid_client1" ]; then
            cpid=$(cat "$DIR/pid_client1")
            kill -0 "$cpid" 2>/dev/null || fail "foreign client exited early at $wl_now/$wl_want lines"
        fi
        sleep 0.1
    done
    fail "timed out waiting for $wl_want lines in $wl_file (have ${wl_now:-0})"
}

# Converts `autobus read --format jsonl` to tab-separated lines matching client output.
jsonl_to_tsv() {
    node -e '
const fs = require("node:fs");
const mode = process.argv[1];
const text = fs.readFileSync(0, "utf8").trim();
if (!text) process.exit(0);
const payloadOf = (obj) =>
  obj.data !== undefined
    ? obj.data
    : Buffer.from(obj.data_base64 || "", "base64").toString("utf8");
for (const line of text.split("\n")) {
  const obj = JSON.parse(line);
  if (mode === "p1") {
    process.stdout.write(`${obj.cursor}\t${obj.msg_id || ""}\t${payloadOf(obj)}\n`);
  } else if (mode === "p2") {
    let xPart = "";
    for (const [k, v] of obj.headers || []) {
      if (k.toLowerCase() === "x-part") xPart = v;
    }
    process.stdout.write(`${obj.cursor}\t${payloadOf(obj)}\t${xPart}\n`);
  } else if (mode === "p2-trim") {
    if (obj.type === "gap") {
      process.stdout.write(`gap\t${obj.gap}\t${obj.next_after}\n`);
    } else {
      process.stdout.write(`record\t${obj.cursor}\t${payloadOf(obj)}\n`);
    }
  }
}
' "$1"
}

run_part_1() {
    ensure_plain_cluster
    p1_start=$(date +%s)
    echo "== part 1: a node goes away (SIGTERM node 1, SIGKILL another node)"
    rm -f "$DIR/p1.events" "$DIR/p1.stop" "$DIR/p1.acked" "$DIR/p1.read" "$DIR/foreign.err"
    : > "$DIR/p1.events"
    : > "$DIR/p1.acked"

    FOREIGN_URL1="$(url 1)" \
    FOREIGN_RW_SEED="$RW_SEED" \
    FOREIGN_QUEUE="foreign-failover" \
    FOREIGN_EVENTS="$DIR/p1.events" \
    FOREIGN_STOP_FILE="$DIR/p1.stop" \
    FOREIGN_ACKED_OUT="$DIR/p1.acked" \
    FOREIGN_READ_OUT="$DIR/p1.read" \
    run_foreign 1 > "$DIR/p1.out" 2> "$DIR/foreign.err" &
    cpid=$!
    PIDS="$PIDS $cpid"
    echo "$cpid" > "$DIR/pid_client1"

    wait_event "$DIR/p1.events" '^initial_pub_done$' 0 200
    wait_event "$DIR/p1.events" '^initial_read_done$' 0 200

    ev_before_term=$(wc -l < "$DIR/p1.events" | tr -d ' ')
    stop_node 1 TERM 0
    wait_event "$DIR/p1.events" '^reconnected:pub:' "$ev_before_term" 200
    wait_event "$DIR/p1.events" '^reconnected:sub:' "$ev_before_term" 200
    pub_srv=$(tail -n "+$((ev_before_term + 1))" "$DIR/p1.events" \
        | sed -n 's/^reconnected:pub://p' | tail -n 1)
    case "$pub_srv" in
        *":$((BASE + 2))"*) kill_node=2 ;;
        *":$((BASE + 3))"*) kill_node=3 ;;
        *) fail "publisher reconnected to unexpected server after node 1 SIGTERM: $pub_srv" ;;
    esac

    ack_after_term=$(wc -l < "$DIR/p1.acked" | tr -d ' ')
    start_node 1
    nodes_up 1 3
    shards_open 1
    wait_lines_at_least "$DIR/p1.acked" $((ack_after_term + 5)) 300

    ev_before_kill=$(wc -l < "$DIR/p1.events" | tr -d ' ')
    ack_before_kill=$(wc -l < "$DIR/p1.acked" | tr -d ' ')
    stop_node "$kill_node" KILL 137
    wait_event "$DIR/p1.events" '^reconnected:pub:' "$ev_before_kill" 200

    start_node "$kill_node"
    nodes_up 1 3
    shards_open 1
    wait_lines_at_least "$DIR/p1.acked" $((ack_before_kill + 5)) 300

    : > "$DIR/p1.stop"
    code=0
    { wait "$cpid" || code=$?; } 2>/dev/null
    rm -f "$DIR/pid_client1"
    [ "$code" = 0 ] || fail "foreign client part 1 exited $code: $(cat "$DIR/foreign.err")"
    cat "$DIR/p1.out"

    for n in 1 2 3; do
        client "$n" read "foreign-failover" --fail-on-gap --format jsonl \
            | jsonl_to_tsv p1 > "$DIR/p1.autobus.$n"
        diff -u "$DIR/p1.acked" "$DIR/p1.autobus.$n" \
            || fail "part 1: autobus read at node $n differs from foreign publisher acks"
        diff -u "$DIR/p1.read" "$DIR/p1.autobus.$n" \
            || fail "part 1: autobus read at node $n differs from foreign follower reads"
    done
    p1_s=$(($(date +%s) - p1_start))
    echo "   part 1 passed in ${p1_s}s (SIGTERM node 1, SIGKILL node $kill_node, all 3 nodes match autobus read)"
}

# One-shot RFC 6455 unmasked-frame TCP proxy that drops the first server->client
# binary frame carrying `NATS/1.0 204 EOB` and closes the socket, then forwards
# subsequent connections normally.
start_drop_eob_proxy() {
    proxy_port=$((BASE + 15))
    target_port=$((BASE + 1))
    cat > "$DIR/drop_eob_proxy.py" <<'PYEOF'
import select
import socket
import struct
import sys

listen_port = int(sys.argv[1])
target_port = int(sys.argv[2])
log_path = sys.argv[3]

srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
srv.bind(("127.0.0.1", listen_port))
srv.listen(16)

dropped_once = False

def recv_exact(sock, buf, n):
    while len(buf) < n:
        chunk = sock.recv(65536)
        if not chunk:
            return None, buf
        buf += chunk
    return buf[:n], buf[n:]

def handle_conn(cli):
    global dropped_once
    up = socket.create_connection(("127.0.0.1", target_port), timeout=5)
    try:
        # Pass through HTTP upgrade before switching to WS frame inspection.
        cli_buf = b""
        up_buf = b""
        upgraded = False
        while True:
            rlist, _, _ = select.select([cli, up], [], [], 30)
            if not rlist:
                return
            if cli in rlist:
                data = cli.recv(65536)
                if not data:
                    return
                up.sendall(data)
            if up in rlist:
                data = up.recv(65536)
                if not data:
                    return
                if not upgraded:
                    up_buf += data
                    idx = up_buf.find(b"\r\n\r\n")
                    if idx == -1:
                        continue
                    end = idx + 4
                    cli.sendall(up_buf[:end])
                    up_buf = up_buf[end:]
                    upgraded = True
                else:
                    up_buf += data

                if upgraded and not dropped_once:
                    # Parse complete unmasked server->client WS frames.
                    while len(up_buf) >= 2:
                        b0, b1 = up_buf[0], up_buf[1]
                        masked = (b1 & 0x80) != 0
                        plen = b1 & 0x7F
                        off = 2
                        if plen == 126:
                            if len(up_buf) < 4:
                                break
                            plen = struct.unpack("!H", up_buf[2:4])[0]
                            off = 4
                        elif plen == 127:
                            if len(up_buf) < 10:
                                break
                            plen = struct.unpack("!Q", up_buf[2:10])[0]
                            off = 10
                        if masked:
                            off += 4
                        if len(up_buf) < off + plen:
                            break
                        frame = up_buf[:off + plen]
                        payload = up_buf[off:off + plen]
                        up_buf = up_buf[off + plen:]
                        if b"NATS/1.0 204 EOB" in payload:
                            dropped_once = True
                            with open(log_path, "a", encoding="utf-8") as f:
                                f.write("dropped_eob\n")
                            return
                        cli.sendall(frame)
                elif upgraded and up_buf:
                    cli.sendall(up_buf)
                    up_buf = b""
    finally:
        for s in (cli, up):
            try:
                s.close()
            except OSError:
                pass

with open(log_path, "a", encoding="utf-8") as f:
    f.write("listening\n")

while True:
    cli, _ = srv.accept()
    handle_conn(cli)
PYEOF
    python3 "$DIR/drop_eob_proxy.py" "$proxy_port" "$target_port" "$DIR/eob-proxy.log" \
        >> "$DIR/eob-proxy.err" 2>&1 &
    ppid=$!
    PIDS="$PIDS $ppid"
    echo "$ppid" > "$DIR/pid_eob_proxy"
    for _ in $(seq 1 100); do
        grep -q '^listening$' "$DIR/eob-proxy.log" 2>/dev/null && return 0
        kill -0 "$ppid" 2>/dev/null || fail "drop-EOB proxy exited: $(cat "$DIR/eob-proxy.err")"
        sleep 0.05
    done
    fail "drop-EOB proxy did not start"
}

stop_drop_eob_proxy() {
    if [ -f "$DIR/pid_eob_proxy" ]; then
        ppid=$(cat "$DIR/pid_eob_proxy")
        kill -KILL "$ppid" 2>/dev/null || true
        wait "$ppid" 2>/dev/null || true
        rm -f "$DIR/pid_eob_proxy"
    fi
}

run_part_2() {
    ensure_plain_cluster
    p2_start=$(date +%s)
    echo "== part 2: reading in pieces across a break, dropped 204 EOB, and real trimmed gap"
    rm -f "$DIR/p2.cursor" "$DIR/p2.read" "$DIR/p2.eob_start" "$DIR/p2.eob_out" "$DIR/p2.trim_out" \
        "$DIR/eob-proxy.log" "$DIR/eob-proxy.err" "$DIR/foreign.err"

    # Publish 15 records across nodes 1 and 2 with custom headers on the second half.
    for i in $(seq 1 8); do
        client 1 pub "foreign-read" "$(printf 'p2-%02d' "$i")" > /dev/null
    done
    for i in $(seq 9 15); do
        client 2 pub "foreign-read" "$(printf 'p2-%02d' "$i")" --header "X-Part=two" > /dev/null
    done

    # 2a: read first 6 records in 2 batches of 3 on node 1, disconnect, then resume on node 2.
    FOREIGN_URL1="$(url 1)" \
    FOREIGN_RW_SEED="$RW_SEED" \
    FOREIGN_QUEUE="foreign-read" \
    FOREIGN_CURSOR_FILE="$DIR/p2.cursor" \
    FOREIGN_EOB_START_FILE="$DIR/p2.eob_start" \
    FOREIGN_READ_OUT="$DIR/p2.read" \
    run_foreign 2-pieces 2> "$DIR/foreign.err" \
        || fail "foreign part 2-pieces failed: $(cat "$DIR/foreign.err")"

    FOREIGN_URL2="$(url 2)" \
    FOREIGN_RW_SEED="$RW_SEED" \
    FOREIGN_QUEUE="foreign-read" \
    FOREIGN_CURSOR_FILE="$DIR/p2.cursor" \
    FOREIGN_READ_OUT="$DIR/p2.read" \
    run_foreign 2-resume 2> "$DIR/foreign.err" \
        || fail "foreign part 2-resume failed: $(cat "$DIR/foreign.err")"

    client 3 read "foreign-read" --fail-on-gap --format jsonl \
        | jsonl_to_tsv p2 > "$DIR/p2.autobus"
    diff -u "$DIR/p2.read" "$DIR/p2.autobus" \
        || fail "part 2a: resumed foreign read differs from autobus read"

    # 2b: drop 204 EOB once via proxy after records 4..8 arrive; verify discard + retry.
    start_drop_eob_proxy
    FOREIGN_PROXY_URL="ws://127.0.0.1:$((BASE + 15))" \
    FOREIGN_RW_SEED="$RW_SEED" \
    FOREIGN_QUEUE="foreign-read" \
    FOREIGN_EOB_START_FILE="$DIR/p2.eob_start" \
    FOREIGN_EOB_OUT="$DIR/p2.eob_out" \
    run_foreign 2-drop-eob 2> "$DIR/foreign.err" \
        || fail "foreign part 2-drop-eob failed: $(cat "$DIR/foreign.err")"
    stop_drop_eob_proxy
    grep -q '^dropped_eob$' "$DIR/eob-proxy.log" \
        || fail "part 2b: proxy never observed/dropped 204 EOB"
    sed -n '4,8p' "$DIR/p2.autobus" > "$DIR/p2.eob_expected"
    diff -u "$DIR/p2.eob_expected" "$DIR/p2.eob_out" \
        || fail "part 2b: retry output after dropped 204 EOB differs from records 4..8"

    # 2c: wait for retention trimming of the seeded foreign-trim records, then
    # raise retention and verify the client sees a real trimmed gap + fresh records.
    trimmed=""
    for _ in $(seq 1 180); do
        if "$BIN" --server "$(url 1)" read "foreign-trim" --after "$TRIM_OLD_CURSOR" \
            --format jsonl 2>/dev/null | grep -q '"gap":"trimmed"'; then
            trimmed=yes
            break
        fi
        sleep 1
    done
    [ -n "$trimmed" ] || fail "part 2c: foreign-trim was not trimmed within 180s"

    client 1 config set --retention 1h > /dev/null
    client 1 pub "foreign-trim" "trim-new-1" > /dev/null
    client 2 pub "foreign-trim" "trim-new-2" > /dev/null

    FOREIGN_URL1="$(url 1)" \
    FOREIGN_RW_SEED="$RW_SEED" \
    FOREIGN_QUEUE="foreign-trim" \
    FOREIGN_AFTER_CURSOR="$TRIM_OLD_CURSOR" \
    FOREIGN_TRIM_OUT="$DIR/p2.trim_out" \
    run_foreign 2-trim 2> "$DIR/foreign.err" \
        || fail "foreign part 2-trim failed: $(cat "$DIR/foreign.err")"

    client 3 read "foreign-trim" --after "$TRIM_OLD_CURSOR" --format jsonl \
        | jsonl_to_tsv p2-trim > "$DIR/p2.trim_autobus"
    diff -u "$DIR/p2.trim_autobus" "$DIR/p2.trim_out" \
        || fail "part 2c: foreign trimmed-gap read differs from autobus read"

    p2_s=$(($(date +%s) - p2_start))
    echo "   part 2 passed in ${p2_s}s (paged break+resume, dropped 204 EOB, real trimmed gap)"
}

for part in $PARTS; do
    case "$part" in
        1) run_part_1 ;;
        2) run_part_2 ;;
    esac
done

echo "e2e-foreign: ok ($LANG_NAME, parts: $PARTS)"
