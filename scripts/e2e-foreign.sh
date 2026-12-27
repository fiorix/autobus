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
#   3. Refusals of a real cluster: token auth rejected, a read-only key, a key
#      revoked while connected, bad publish conditions and reserved headers or
#      subjects, and a shard without enough storage nodes (503/10008).
#   4. Sizes: a record of exactly max_payload (1 MiB) published and read back
#      (including 413 too_large at 1 MiB read budget and full read at 2 MiB),
#      and max_payload + 1 rejected both client-side and server-side.
#   5. wss:// through nginx TLS proxies with a private CA: untrusted CA fails,
#      trusted CA connects to node 1 only, discovers nodes 2 and 3 via
#      INFO.connect_urls, fails over when node 1 stops, and reads/publishes.
#
# Usage: scripts/e2e-foreign.sh [part...]
#   AUTOBUS_BIN           path to prebuilt autobus binary (otherwise cargo builds it)
#   AUTOBUS_FOREIGN_LANG  client implementation to run: js (default) or go
#   AUTOBUS_GO            path to go binary for AUTOBUS_FOREIGN_LANG=go (otherwise go in PATH)
#   AUTOBUS_E2E_PORT      base TCP port (default: 17690)
#
# Data directories are created under target/ so the store accepts the
# filesystem.
set -eu

cd "$(dirname "$0")/.."
LANG_NAME=${AUTOBUS_FOREIGN_LANG:-js}
JS_DIR=$PWD/crates/autobus-nats/tests/js
GO_DIR=$PWD/crates/autobus-nats/tests/go
GO_BIN=""
GO_EXE=""

if [ "$#" -eq 0 ]; then
    PARTS="1 2 3 4 5"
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
        1|2|3|4|5) ;;
        *)
            echo "e2e-foreign: unknown part '$p' (supported: 1 2 3 4 5)" >&2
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
    go)
        if [ -n "${AUTOBUS_GO:-}" ]; then
            if [ ! -x "$AUTOBUS_GO" ]; then
                echo "e2e-foreign: skipped, nothing was checked: AUTOBUS_GO ($AUTOBUS_GO) is not executable"
                exit 0
            fi
            GO_BIN=$AUTOBUS_GO
        else
            GO_BIN=$(command -v go 2>/dev/null || true)
            if [ -z "$GO_BIN" ]; then
                echo "e2e-foreign: skipped, nothing was checked: go is not installed"
                exit 0
            fi
        fi
        ;;
    *)
        echo "e2e-foreign: unsupported AUTOBUS_FOREIGN_LANG '$LANG_NAME'" >&2
        exit 2
        ;;
esac

if ! command -v python3 > /dev/null && ! command -v node > /dev/null; then
    echo "e2e-foreign: skipped, nothing was checked: neither python3 nor node is installed"
    exit 0
fi

if has_part 2; then
    command -v python3 > /dev/null || {
        echo "e2e-foreign: skipped, nothing was checked: python3 is not installed"
        exit 0
    }
fi

if has_part 5; then
    for tool in nginx openssl; do
        command -v "$tool" > /dev/null || {
            echo "e2e-foreign: skipped, nothing was checked: $tool is not installed"
            exit 0
        }
    done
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
TLS_STARTED=0

if [ "$LANG_NAME" = go ]; then
    GO_EXE="$DIR/foreign-go"
    GO_WORK="$PWD/target/go"
    mkdir -p "$GO_WORK/gocache" "$GO_WORK/tmp" "$GO_WORK/config" "$GO_WORK/cache"
    (
        cd "$GO_DIR"
        GOCACHE="${GOCACHE:-$GO_WORK/gocache}" \
        GOTMPDIR="${GOTMPDIR:-$GO_WORK/tmp}" \
        XDG_CONFIG_HOME="${XDG_CONFIG_HOME:-$GO_WORK/config}" \
        XDG_CACHE_HOME="${XDG_CACHE_HOME:-$GO_WORK/cache}" \
        GOPROXY="${GOPROXY:-off}" \
        GOFLAGS="${GOFLAGS:--mod=readonly}" \
        "$GO_BIN" build -o "$GO_EXE" .
    ) || {
        echo "e2e-foreign: FAILED: go build failed in crates/autobus-nats/tests/go" >&2
        rm -rf "$DIR"
        exit 1
    }
fi

cleanup() {
    : > "$DIR/p1.stop" 2>/dev/null || true
    : > "$DIR/p5.go" 2>/dev/null || true
    for pid in $PIDS; do
        kill -KILL "$pid" 2>/dev/null || true
    done
    for name in 1 2 3 tls1 tls2 tls3 nginx eob_proxy client1 client3 client5; do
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

tls_plain() {
    echo "127.0.0.1:$((BASE + 20 + $1))"
}

tls_url() {
    echo "wss://127.0.0.1:$((BASE + 30 + $1))"
}

dump_state() {
    if [ "$PLAIN_STARTED" = 1 ]; then
        echo "--- node list (node 1) ---" >&2
        "$BIN" --key "$DIR/admin.nk" --server "$(url 1)" --timeout 2s node list >&2 || true
        echo "--- shard list (node 1) ---" >&2
        "$BIN" --key "$DIR/admin.nk" --server "$(url 1)" --timeout 2s shard list >&2 || true
        for n in 1 2 3; do
            [ -f "$DIR/run$n.old" ] && tail -n 20 "$DIR/run$n.old" | sed "s/^/node $n (old): /" >&2
            [ -f "$DIR/run$n.log" ] && tail -n 30 "$DIR/run$n.log" | sed "s/^/node $n: /" >&2
        done
    fi
    if [ "$TLS_STARTED" = 1 ]; then
        for n in 1 2 3; do
            [ -f "$DIR/tls/run$n.old" ] && tail -n 20 "$DIR/tls/run$n.old" | sed "s/^/tls node $n (old): /" >&2
            [ -f "$DIR/tls/run$n.log" ] && tail -n 30 "$DIR/tls/run$n.log" | sed "s/^/tls node $n: /" >&2
        done
        [ -f "$DIR/tls/nginx.err" ] && tail -n 30 "$DIR/tls/nginx.err" | sed "s/^/nginx: /" >&2
    fi
    [ -f "$DIR/client.err" ] && [ -s "$DIR/client.err" ] && sed "s/^/client err: /" "$DIR/client.err" >&2
    [ -f "$DIR/foreign.err" ] && [ -s "$DIR/foreign.err" ] && sed "s/^/foreign err: /" "$DIR/foreign.err" >&2
    [ -f "$DIR/eob-proxy.log" ] && sed "s/^/eob-proxy: /" "$DIR/eob-proxy.log" >&2
}

fail() {
    echo "e2e-foreign: FAILED: $1" >&2
    dump_state
    exit 1
}

client() {
    node=$1
    shift
    "$BIN" --key "$DIR/admin.nk" --server "$(url "$node")" "$@" 2> "$DIR/client.err" \
        || fail "autobus $* at node $node: exit $?: $(cat "$DIR/client.err")"
}

tls_client() {
    node=$1
    shift
    "$BIN" --key "$DIR/tls/admin.nk" --ca "$DIR/tls/ca.pem" --server "$(tls_url "$node")" "$@" \
        2> "$DIR/client.err" \
        || fail "autobus (tls) $* at node $node: exit $?: $(cat "$DIR/client.err")"
}

# Dispatches a foreign client part. Adding another language only adds a branch here.
run_foreign() {
    rf_part=$1
    case "$LANG_NAME" in
        js) node "$JS_DIR/cluster.mjs" "$rf_part" ;;
        go) "$GO_EXE" "$rf_part" ;;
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
            && "$BIN" --key "$DIR/admin.nk" --server "$(url "$sn")" info > /dev/null 2>&1; then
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
        up=$("$BIN" --key "$DIR/admin.nk" --server "$(url "$1")" node list 2>/dev/null \
            | awk -F '\t' 'NR > 1 && $4 == "yes"' | wc -l)
        [ "$up" = "$2" ] && return 0
        sleep 0.1
    done
    fail "node $1 does not see $2 nodes up"
}

shards_open() {
    for _ in $(seq 1 600); do
        open=$("$BIN" --key "$DIR/admin.nk" --server "$(url "$1")" shard list 2>/dev/null \
            | awk -F '\t' 'NR > 1 && $3 == "open" && $4 == "0"' | wc -l)
        [ "$open" = 4 ] && return 0
        sleep 0.1
    done
    fail "shards did not open at node $1"
}

wait_voters() {
    for _ in $(seq 1 600); do
        if "$BIN" --key "$DIR/admin.nk" --server "$(url "$1")" info 2>/dev/null \
            | grep -Eq "^voter_replicas: +$2$"; then
            return 0
        fi
        sleep 0.1
    done
    fail "voters did not become $2 at node $1"
}

gen_key() {
    gk_file=$1
    gk_json=$("$BIN" key gen --out "$gk_file" --json 2> "$DIR/client.err") \
        || fail "key gen $gk_file: $(cat "$DIR/client.err")"
    printf '%s\n' "$gk_json" | sed -n 's/.*"public_key":"\([^"]*\)".*/\1/p'
}

read_seed() {
    grep -E '^SU[A-Z2-7]+$' "$1" | head -n 1
}

ensure_plain_cluster() {
    [ "$PLAIN_STARTED" = 1 ] && return 0
    echo "== starting 3-node cluster (--shards 4 --replication 3)"
    "$BIN" init --data "$DIR/n1" --advertise "$(url 1)" --admin-key-out "$DIR/admin.nk" \
        --listen "127.0.0.1:$((BASE + 1))" --shards 4 --replication 3 \
        2> "$DIR/init.log" || fail "init: $(cat "$DIR/init.log")"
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

    RW_PUB=$(gen_key "$DIR/rw.nk")
    [ -n "$RW_PUB" ] || fail "missing rw public_key"
    client 1 key add "$RW_PUB" --perms publish,read --name foreign-rw > /dev/null
    RW_SEED=$(read_seed "$DIR/rw.nk")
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

stop_plain_cluster() {
    [ "$PLAIN_STARTED" = 1 ] || return 0
    for n in 1 2 3; do
        if [ -f "$DIR/pid_$n" ]; then
            stop_node "$n" TERM 0
        fi
    done
    PLAIN_STARTED=0
}

wait_event() {
    we_file=$1
    we_pat=$2
    we_after=$3
    we_tries=$4
    we_pidfile=${5:-$DIR/pid_client1}
    for _ in $(seq 1 "$we_tries"); do
        if [ -f "$we_file" ] && tail -n "+$((we_after + 1))" "$we_file" | grep -q "$we_pat"; then
            return 0
        fi
        if [ -f "$we_pidfile" ]; then
            cpid=$(cat "$we_pidfile")
            kill -0 "$cpid" 2>/dev/null || fail "foreign client exited early while waiting for '$we_pat': $(cat "$DIR/foreign.err" 2>/dev/null || true)"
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
            kill -0 "$cpid" 2>/dev/null || fail "foreign client exited early at $wl_now/$wl_want lines: $(cat "$DIR/foreign.err" 2>/dev/null || true)"
        fi
        sleep 0.1
    done
    fail "timed out waiting for $wl_want lines in $wl_file (have ${wl_now:-0})"
}

# Converts `autobus read --format jsonl` to tab-separated lines matching client output.
jsonl_to_tsv() {
    if command -v python3 > /dev/null 2>&1; then
        python3 -c '
import base64, hashlib, json, sys
mode = sys.argv[1]
for raw_line in sys.stdin:
    line = raw_line.strip()
    if not line:
        continue
    obj = json.loads(line)
    if "data" in obj and obj["data"] is not None:
        raw = obj["data"].encode("utf-8")
        payload = obj["data"]
    else:
        raw = base64.b64decode(obj.get("data_base64") or "")
        payload = raw.decode("utf-8", errors="replace")
    if mode == "p1":
        sys.stdout.write("%s\t%s\t%s\n" % (obj["cursor"], obj.get("msg_id") or "", payload))
    elif mode == "p2":
        x_part = ""
        for k, v in obj.get("headers") or []:
            if k.lower() == "x-part":
                x_part = v
        sys.stdout.write("%s\t%s\t%s\n" % (obj["cursor"], payload, x_part))
    elif mode == "p2-trim":
        if obj.get("type") == "gap":
            sys.stdout.write("gap\t%s\t%s\n" % (obj["gap"], obj["next_after"]))
        else:
            sys.stdout.write("record\t%s\t%s\n" % (obj["cursor"], payload))
    elif mode == "p4":
        sha = hashlib.sha256(raw).hexdigest()
        sys.stdout.write("%s\t%d\t%s\n" % (obj["cursor"], len(raw), sha))
' "$1"
    else
        # shellcheck disable=SC2016
        node -e '
const crypto = require("node:crypto");
const fs = require("node:fs");
const mode = process.argv[1];
const text = fs.readFileSync(0, "utf8").trim();
if (!text) process.exit(0);
const rawOf = (obj) =>
  obj.data !== undefined
    ? Buffer.from(obj.data, "utf8")
    : Buffer.from(obj.data_base64 || "", "base64");
const payloadOf = (obj) =>
  obj.data !== undefined ? obj.data : rawOf(obj).toString("utf8");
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
  } else if (mode === "p4") {
    const raw = rawOf(obj);
    const sha = crypto.createHash("sha256").update(raw).digest("hex");
    process.stdout.write(`${obj.cursor}\t${raw.length}\t${sha}\n`);
  }
}
' "$1"
    fi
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

    wait_event "$DIR/p1.events" '^initial_pub_done$' 0 200 "$DIR/pid_client1"
    wait_event "$DIR/p1.events" '^initial_read_done$' 0 200 "$DIR/pid_client1"

    ev_before_term=$(wc -l < "$DIR/p1.events" | tr -d ' ')
    stop_node 1 TERM 0
    wait_event "$DIR/p1.events" '^reconnected:pub:' "$ev_before_term" 200 "$DIR/pid_client1"
    wait_event "$DIR/p1.events" '^reconnected:sub:' "$ev_before_term" 200 "$DIR/pid_client1"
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
    wait_event "$DIR/p1.events" '^reconnected:pub:' "$ev_before_kill" 200 "$DIR/pid_client1"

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

# One-shot RFC 6455 unmasked-frame TCP proxy that forwards every NATS operation
# preceding the first `NATS/1.0 204 EOB` (even when coalesced into the same
# binary WebSocket frame), then drops that EOB and closes the socket. Subsequent
# connections forward untouched.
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

def encode_ws_binary(payload):
    n = len(payload)
    if n <= 125:
        hdr = bytes([0x82, n])
    elif n <= 65535:
        hdr = struct.pack("!BBH", 0x82, 126, n)
    else:
        hdr = struct.pack("!BBQ", 0x82, 127, n)
    return hdr + payload

def parse_nats_ops(buf):
    ops = []
    pos = 0
    while True:
        crlf = buf.find(b"\r\n", pos)
        if crlf == -1:
            break
        line = buf[pos:crlf]
        parts = line.split()
        verb = parts[0].upper() if parts else b""
        if verb in (b"MSG", b"HMSG"):
            total_len = int(parts[-1])
            end = crlf + 2 + total_len + 2
            if end > len(buf):
                break
            is_eob = False
            if verb == b"HMSG":
                hdr_len = int(parts[-2])
                hdrs = buf[crlf + 2 : crlf + 2 + hdr_len]
                is_eob = b"NATS/1.0 204 EOB" in hdrs
            ops.append((buf[pos:end], is_eob))
            pos = end
        else:
            end = crlf + 2
            ops.append((buf[pos:end], False))
            pos = end
    return ops, buf[pos:]

def handle_conn(cli):
    global dropped_once
    up = socket.create_connection(("127.0.0.1", target_port), timeout=5)
    try:
        up_buf = b""
        nats_buf = b""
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
                    while len(up_buf) >= 2:
                        b0, b1 = up_buf[0], up_buf[1]
                        opcode = b0 & 0x0F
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
                        if opcode != 0x2:
                            cli.sendall(frame)
                            continue
                        nats_buf += payload
                        ops, nats_buf = parse_nats_ops(nats_buf)
                        out = bytearray()
                        for op_bytes, is_eob in ops:
                            if is_eob:
                                if out:
                                    cli.sendall(encode_ws_binary(bytes(out)))
                                dropped_once = True
                                with open(log_path, "a", encoding="utf-8") as f:
                                    f.write("dropped_eob\n")
                                return
                            out.extend(op_bytes)
                        if out:
                            cli.sendall(encode_ws_binary(bytes(out)))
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

    for i in $(seq 1 8); do
        client 1 pub "foreign-read" "$(printf 'p2-%02d' "$i")" > /dev/null
    done
    for i in $(seq 9 15); do
        client 2 pub "foreign-read" "$(printf 'p2-%02d' "$i")" --header "X-Part=two" > /dev/null
    done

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

    trimmed=""
    for _ in $(seq 1 180); do
        if "$BIN" --key "$DIR/admin.nk" --server "$(url 1)" read "foreign-trim" \
            --after "$TRIM_OLD_CURSOR" --format jsonl 2>/dev/null | grep -q '"gap":"trimmed"'; then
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

run_part_3() {
    ensure_plain_cluster
    p3_start=$(date +%s)
    echo "== part 3: refusals of a real cluster (RO key, live revoke, bad conditions, shard without nodes)"
    rm -f "$DIR/p3.events" "$DIR/ro.nk" "$DIR/rev.nk" "$DIR/foreign.err"

    client 1 pub "foreign-refusal" "ref-seed-1" > /dev/null

    # 3a: read-only key and token auth refusal.
    RO_PUB=$(gen_key "$DIR/ro.nk")
    [ -n "$RO_PUB" ] || fail "missing ro public_key"
    client 1 key add "$RO_PUB" --perms read --name foreign-ro > /dev/null
    RO_SEED=$(read_seed "$DIR/ro.nk")
    [ -n "$RO_SEED" ] || fail "could not extract seed from ro.nk"

    FOREIGN_URL1="$(url 1)" \
    FOREIGN_RO_SEED="$RO_SEED" \
    FOREIGN_QUEUE="foreign-refusal" \
    run_foreign 3-ro 2> "$DIR/foreign.err" \
        || fail "foreign part 3-ro failed: $(cat "$DIR/foreign.err")"

    # 3b: revoke a key while its client connection is live.
    REV_PUB=$(gen_key "$DIR/rev.nk")
    [ -n "$REV_PUB" ] || fail "missing rev public_key"
    client 1 key add "$REV_PUB" --perms publish,read --name foreign-rev > /dev/null
    REV_SEED=$(read_seed "$DIR/rev.nk")
    [ -n "$REV_SEED" ] || fail "could not extract seed from rev.nk"
    : > "$DIR/p3.events"

    FOREIGN_URL1="$(url 1)" \
    FOREIGN_URL2="$(url 2)" \
    FOREIGN_REV_SEED="$REV_SEED" \
    FOREIGN_QUEUE="foreign-refusal" \
    FOREIGN_EVENTS="$DIR/p3.events" \
    run_foreign 3-revoke > "$DIR/p3b.out" 2> "$DIR/foreign.err" &
    rpid=$!
    PIDS="$PIDS $rpid"
    echo "$rpid" > "$DIR/pid_client3"

    wait_event "$DIR/p3.events" '^rev_connected$' 0 200 "$DIR/pid_client3"
    client 1 key revoke "$REV_PUB" > /dev/null

    code=0
    { wait "$rpid" || code=$?; } 2>/dev/null
    rm -f "$DIR/pid_client3"
    [ "$code" = 0 ] || fail "foreign part 3-revoke exited $code: $(cat "$DIR/foreign.err")"
    cat "$DIR/p3b.out"

    # 3c: bad conditions, reserved headers, reserved/unknown subjects.
    FOREIGN_URL1="$(url 1)" \
    FOREIGN_RW_SEED="$RW_SEED" \
    FOREIGN_QUEUE="foreign-refusal" \
    run_foreign 3-conditions 2> "$DIR/foreign.err" \
        || fail "foreign part 3-conditions failed: $(cat "$DIR/foreign.err")"

    # 3d: shard without its nodes (stop node 3 at R=3 -> 503/10008 on publish).
    stop_node 3 TERM 0
    nodes_up 1 2

    FOREIGN_URL1="$(url 1)" \
    FOREIGN_RW_SEED="$RW_SEED" \
    FOREIGN_QUEUE="foreign-refusal" \
    run_foreign 3-no-nodes 2> "$DIR/foreign.err" \
        || fail "foreign part 3-no-nodes failed: $(cat "$DIR/foreign.err")"

    start_node 3
    nodes_up 1 3
    shards_open 1
    client 1 pub "foreign-refusal" "ref-after-3d" > /dev/null

    p3_s=$(($(date +%s) - p3_start))
    echo "   part 3 passed in ${p3_s}s (RO key, live key revoke, bad conditions, shard without nodes)"
}

run_part_4() {
    ensure_plain_cluster
    p4_start=$(date +%s)
    echo "== part 4: sizes (exact max_payload published and read back; max_payload + 1 refused)"
    rm -f "$DIR/p4.out" "$DIR/foreign.err"

    FOREIGN_URL1="$(url 1)" \
    FOREIGN_RW_SEED="$RW_SEED" \
    FOREIGN_QUEUE="foreign-sizes" \
    FOREIGN_SIZE_OUT="$DIR/p4.out" \
    run_foreign 4 2> "$DIR/foreign.err" \
        || fail "foreign part 4 failed: $(cat "$DIR/foreign.err")"

    client 2 read "foreign-sizes" --max-bytes 2MiB --fail-on-gap --format jsonl \
        | jsonl_to_tsv p4 > "$DIR/p4.autobus"
    diff -u "$DIR/p4.out" "$DIR/p4.autobus" \
        || fail "part 4: 1 MiB record read by autobus differs from foreign client"

    p4_s=$(($(date +%s) - p4_start))
    echo "   part 4 passed in ${p4_s}s (exact 1 MiB verified against autobus read; 1 MiB + 1 refused)"
}

start_tls_node() {
    tn=$1
    "$BIN" --ca "$DIR/tls/ca.pem" run --data "$DIR/tls/n$tn" >> "$DIR/tls/run$tn.log" 2>&1 &
    pid=$!
    PIDS="$PIDS $pid"
    echo "$pid" > "$DIR/pid_tls$tn"
    for _ in $(seq 1 300); do
        if grep -q "listening on" "$DIR/tls/run$tn.log" \
            && "$BIN" --key "$DIR/tls/admin.nk" --ca "$DIR/tls/ca.pem" \
                --server "$(tls_url "$tn")" info > /dev/null 2>&1; then
            return 0
        fi
        kill -0 "$pid" 2>/dev/null || fail "tls node $tn exited"
        sleep 0.1
    done
    fail "tls node $tn did not start serving"
}

stop_tls_node() {
    tn=$1
    tsig=$2
    twant=$3
    pid=$(cat "$DIR/pid_tls$tn")
    kill "-$tsig" "$pid"
    code=0
    { wait "$pid" || code=$?; } 2>/dev/null
    rm -f "$DIR/pid_tls$tn"
    if [ -f "$DIR/tls/run$tn.log" ]; then
        cat "$DIR/tls/run$tn.log" >> "$DIR/tls/run$tn.old"
        : > "$DIR/tls/run$tn.log"
    fi
    [ "$code" = "$twant" ] || fail "tls node $tn ended with $code after SIG$tsig, expected $twant"
}

tls_nodes_up() {
    for _ in $(seq 1 300); do
        up=$("$BIN" --key "$DIR/tls/admin.nk" --ca "$DIR/tls/ca.pem" \
            --server "$(tls_url "$1")" node list 2>/dev/null \
            | awk -F '\t' 'NR > 1 && $4 == "yes"' | wc -l)
        [ "$up" = "$2" ] && return 0
        sleep 0.1
    done
    fail "tls node $1 does not see $2 nodes up"
}

tls_shards_open() {
    for _ in $(seq 1 600); do
        open=$("$BIN" --key "$DIR/tls/admin.nk" --ca "$DIR/tls/ca.pem" \
            --server "$(tls_url "$1")" shard list 2>/dev/null \
            | awk -F '\t' 'NR > 1 && $3 == "open" && $4 == "0"' | wc -l)
        [ "$open" = 4 ] && return 0
        sleep 0.1
    done
    fail "tls shards did not open at node $1"
}

tls_wait_voters() {
    for _ in $(seq 1 600); do
        if "$BIN" --key "$DIR/tls/admin.nk" --ca "$DIR/tls/ca.pem" \
            --server "$(tls_url "$1")" info 2>/dev/null | grep -Eq "^voter_replicas: +$2$"; then
            return 0
        fi
        sleep 0.1
    done
    fail "tls voters did not become $2 at node $1"
}

start_tls_cluster() {
    mkdir -p "$DIR/tls"
    TLS_STARTED=1

    openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 2 \
        -subj "/CN=autobus foreign e2e CA" \
        -addext "basicConstraints=critical,CA:TRUE" \
        -addext "keyUsage=critical,keyCertSign" \
        -keyout "$DIR/tls/ca.key" -out "$DIR/tls/ca.pem" 2> "$DIR/tls/openssl.log" \
        || fail "openssl CA: $(cat "$DIR/tls/openssl.log")"
    openssl req -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -subj "/CN=127.0.0.1" \
        -keyout "$DIR/tls/proxy.key" -out "$DIR/tls/proxy.csr" 2> "$DIR/tls/openssl.log" \
        || fail "openssl csr: $(cat "$DIR/tls/openssl.log")"
    cat > "$DIR/tls/proxy.ext" <<EOF
subjectAltName=IP:127.0.0.1,DNS:localhost
basicConstraints=CA:FALSE
keyUsage=digitalSignature
extendedKeyUsage=serverAuth
EOF
    openssl x509 -req -in "$DIR/tls/proxy.csr" -CA "$DIR/tls/ca.pem" -CAkey "$DIR/tls/ca.key" \
        -CAcreateserial -days 2 -extfile "$DIR/tls/proxy.ext" -out "$DIR/tls/proxy.pem" \
        2> "$DIR/tls/openssl.log" || fail "openssl cert: $(cat "$DIR/tls/openssl.log")"

    tls_proxy_block() {
        cat <<EOF
    server {
        listen 127.0.0.1:$((BASE + 30 + $1)) ssl;
        ssl_certificate $DIR/tls/proxy.pem;
        ssl_certificate_key $DIR/tls/proxy.key;
        location / {
            proxy_pass http://$(tls_plain "$1");
            proxy_http_version 1.1;
            proxy_set_header Upgrade \$http_upgrade;
            proxy_set_header Connection \$connection_upgrade;
            proxy_set_header Host \$host;
            proxy_read_timeout 300s;
            proxy_send_timeout 300s;
            proxy_buffering off;
        }
    }
EOF
    }
    cat > "$DIR/tls/nginx.conf" <<EOF
daemon off;
master_process off;
pid $DIR/tls/nginx.pid;
error_log $DIR/tls/nginx.err;
events {
    worker_connections 256;
}
http {
    access_log off;
    client_body_temp_path $DIR/tls/tmp-body;
    proxy_temp_path $DIR/tls/tmp-proxy;
    fastcgi_temp_path $DIR/tls/tmp-fastcgi;
    uwsgi_temp_path $DIR/tls/tmp-uwsgi;
    scgi_temp_path $DIR/tls/tmp-scgi;
    map \$http_upgrade \$connection_upgrade {
        default upgrade;
        '' close;
    }
$(tls_proxy_block 1)
$(tls_proxy_block 2)
$(tls_proxy_block 3)
}
EOF
    nginx -p "$DIR/tls" -c "$DIR/tls/nginx.conf" -e "$DIR/tls/nginx.err" \
        > "$DIR/tls/nginx.out" 2>&1 &
    npid=$!
    PIDS="$PIDS $npid"
    echo "$npid" > "$DIR/pid_nginx"
    for _ in $(seq 1 100); do
        [ -s "$DIR/tls/nginx.pid" ] && break
        kill -0 "$npid" 2>/dev/null || fail "nginx exited: $(cat "$DIR/tls/nginx.out")"
        sleep 0.1
    done
    [ -s "$DIR/tls/nginx.pid" ] || fail "nginx did not start"

    "$BIN" init --data "$DIR/tls/n1" --advertise "$(tls_url 1)" --admin-key-out "$DIR/tls/admin.nk" \
        --listen "$(tls_plain 1)" --shards 4 --replication 3 2> "$DIR/tls/init.log" \
        || fail "tls init: $(cat "$DIR/tls/init.log")"
    start_tls_node 1
    tls_nodes_up 1 1

    (umask 077 && : > "$DIR/tls/token")
    tls_client 1 token create --ttl 10m --uses 2 > "$DIR/tls/token"
    for n in 2 3; do
        "$BIN" --ca "$DIR/tls/ca.pem" join --data "$DIR/tls/n$n" --seed "$(tls_url 1)" \
            --advertise "$(tls_url "$n")" --listen "$(tls_plain "$n")" \
            --token-file "$DIR/tls/token" 2> "$DIR/tls/join$n.log" \
            || fail "tls join $n: $(cat "$DIR/tls/join$n.log")"
        start_tls_node "$n"
    done
    tls_nodes_up 1 3
    tls_client 1 node promote 2 3 > /dev/null
    tls_wait_voters 3 "1,2,3"
    tls_shards_open 1

    TLS_RW_PUB=$(gen_key "$DIR/tls/rw.nk")
    [ -n "$TLS_RW_PUB" ] || fail "missing tls rw public_key"
    tls_client 1 key add "$TLS_RW_PUB" --perms publish,read --name foreign-tls-rw > /dev/null
    TLS_RW_SEED=$(read_seed "$DIR/tls/rw.nk")
    [ -n "$TLS_RW_SEED" ] || fail "could not extract seed from tls/rw.nk"
}

run_part_5() {
    stop_plain_cluster
    p5_start=$(date +%s)
    echo "== part 5: wss:// through nginx TLS proxies with private CA and connect_urls failover"
    rm -f "$DIR/p5.events" "$DIR/p5.go" "$DIR/p5.read" "$DIR/foreign.err"
    start_tls_cluster

    # 5a: without custom CA, private CA must be rejected.
    (
        unset NODE_EXTRA_CA_CERTS FOREIGN_CA_FILE
        FOREIGN_URL1="$(tls_url 1)" \
        FOREIGN_RW_SEED="$TLS_RW_SEED" \
        run_foreign 5-untrusted
    ) 2> "$DIR/foreign.err" \
        || fail "foreign part 5-untrusted failed: $(cat "$DIR/foreign.err")"

    # 5b: with private CA, connect ONLY to proxy 1, discover proxies 2 and 3,
    # fail over when TLS node 1 stops, read while down, then publish after node 1 returns.
    : > "$DIR/p5.events"
    NODE_EXTRA_CA_CERTS="$DIR/tls/ca.pem" \
    FOREIGN_CA_FILE="$DIR/tls/ca.pem" \
    FOREIGN_URL1="$(tls_url 1)" \
    FOREIGN_RW_SEED="$TLS_RW_SEED" \
    FOREIGN_QUEUE="foreign-tls" \
    FOREIGN_EVENTS="$DIR/p5.events" \
    FOREIGN_GO_FILE="$DIR/p5.go" \
    FOREIGN_READ_OUT="$DIR/p5.read" \
    run_foreign 5-tls > "$DIR/p5.out" 2> "$DIR/foreign.err" &
    tpid=$!
    PIDS="$PIDS $tpid"
    echo "$tpid" > "$DIR/pid_client5"

    wait_event "$DIR/p5.events" '^tls_ready$' 0 200 "$DIR/pid_client5"
    ev_before_stop=$(wc -l < "$DIR/p5.events" | tr -d ' ')
    stop_tls_node 1 TERM 0

    wait_event "$DIR/p5.events" '^reconnected:tls:' "$ev_before_stop" 200 "$DIR/pid_client5"
    wait_event "$DIR/p5.events" '^tls_read_while_down$' "$ev_before_stop" 200 "$DIR/pid_client5"
    tls_srv=$(tail -n "+$((ev_before_stop + 1))" "$DIR/p5.events" \
        | sed -n 's/^reconnected:tls://p' | tail -n 1)
    case "$tls_srv" in
        *":$((BASE + 32))"*|*":$((BASE + 33))"*) ;;
        *) fail "part 5: reconnected to unexpected server over wss://: $tls_srv" ;;
    esac

    start_tls_node 1
    tls_nodes_up 2 3
    tls_shards_open 2
    : > "$DIR/p5.go"

    code=0
    { wait "$tpid" || code=$?; } 2>/dev/null
    rm -f "$DIR/pid_client5"
    [ "$code" = 0 ] || fail "foreign part 5-tls exited $code: $(cat "$DIR/foreign.err")"
    cat "$DIR/p5.out"

    tls_client 2 read "foreign-tls" --fail-on-gap --format jsonl \
        | jsonl_to_tsv p1 > "$DIR/p5.autobus"
    diff -u "$DIR/p5.read" "$DIR/p5.autobus" \
        || fail "part 5: wss:// foreign read differs from autobus read"

    p5_s=$(($(date +%s) - p5_start))
    echo "   part 5 passed in ${p5_s}s (wss:// private CA rejected without CA, connect_urls failover to $tls_srv, matched autobus read)"
}

for part in $PARTS; do
    case "$part" in
        1) run_part_1 ;;
        2) run_part_2 ;;
        3) run_part_3 ;;
        4) run_part_4 ;;
        5) run_part_5 ;;
    esac
done

echo "e2e-foreign: ok ($LANG_NAME, parts: $PARTS)"
