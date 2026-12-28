#!/bin/sh
# End-to-end check of fresh TLS dials and expiring certificates against four
# real nodes (three voters, one non-voter) behind TLS proxies:
#   1. Four nodes run behind per-node nginx TLS proxies signed by one private
#      CA, with three voters, fresh_dial_interval=1s, and a continuous
#      publisher and reader working without pause. All new connections work.
#   2. Node 4's certificate expires and nginx reloads: existing peer links stay
#      up on the old nginx worker, yet node 4 is marked down within a bounded
#      time for fresh_dial, its shards move elsewhere, operator logs say why,
#      and no acknowledged record is lost.
#   3. Node 4 gets a good certificate again and nginx reloads: it comes back up
#      without a restart and operator logs confirm it.
#   4. Certificates expire one after the other: node 4 goes down for fresh_dial,
#      then node 3 expires so voters 1 and 2 reach fewer than half of the other
#      nodes, print their alert, and take back their suspicions so node 4 comes
#      back up without its certificate being fixed; then node 2 expires while
#      node 1 stays good (voter 1 reports reaching 0 of 3, voter 3 reports
#      reaching 1 of 3, all four nodes remain up with zero suspects, and pub
#      and read keep going); then certificates are restored and every voter
#      clears its alert.
#   5. All four certificates expire at once: every voter alerts reaching 0 of 3
#      other nodes, no node is marked down for at least three dial intervals,
#      and publishes and reads keep going over the existing links.
#   6. All four certificates are replaced with good ones: every voter prints
#      that new connections reach enough other nodes again.
#   7. While all four certificates have expired again, node 4 is restarted:
#      voters keep zero stale suspicions, node 4 cannot come back while
#      expired, the cluster keeps serving on the other three, and node 4 comes
#      back once good certificates are restored.
#
# nginx plays the proxies, openssl the CA and handshake probe, and curl checks
# node readiness. Where one of them is missing the script says so and checks
# nothing. Data directories are created under target/ so the store accepts the
# filesystem.
set -eu

cd "$(dirname "$0")/.."
for tool in nginx openssl curl; do
    command -v "$tool" > /dev/null || {
        echo "e2e: skipped, nothing was checked: $tool is not installed"
        exit 0
    }
done

BIN=${AUTOBUS_BIN:-}
if [ -z "$BIN" ]; then
    cargo build --locked -p autobus
    BIN=$PWD/target/debug/autobus
fi
DIR=$(mktemp -d "$PWD/target/e2edials.XXXXXX")
BASE=${AUTOBUS_E2E_PORT:-17630}
PIDS=""
PROXY=""
FEED_PID=""
PUB_PID=""
READ_PID=""

# Check whether date supports nanosecond timestamps (%N). Avoid %3N, which
# drops leading zeros in some date implementations.
DATE_NS=0
sample=$(date +%s%N 2>/dev/null || true)
case "$sample" in
    *[!0-9]*|"") DATE_NS=0 ;;
    *) [ "${#sample}" -ge 16 ] && DATE_NS=1 ;;
esac

now_ms() {
    if [ "$DATE_NS" = 1 ]; then
        ns=$(date +%s%N)
        echo "${ns%??????}"
    else
        echo "$(date +%s)000"
    fi
}

elapsed_ms() {
    echo $(( $(now_ms) - $1 ))
}

cleanup() {
    touch "$DIR/pub.stop" 2>/dev/null || true
    for pid in $FEED_PID $PUB_PID $READ_PID $PIDS; do
        kill -KILL "$pid" 2>/dev/null || true
    done
    if [ -n "$PROXY" ]; then
        nginx -p "$DIR" -c "$DIR/nginx.conf" -e "$DIR/nginx.err" -s stop 2>/dev/null || true
        if [ -s "$DIR/nginx.pid" ]; then
            mpid=$(cat "$DIR/nginx.pid" 2>/dev/null || true)
            if [ -n "$mpid" ]; then
                for wpid in $(ps -o pid= --ppid "$mpid" 2>/dev/null || true); do
                    kill -KILL "$wpid" 2>/dev/null || true
                done
                kill -KILL "$mpid" 2>/dev/null || true
            fi
        fi
        kill -KILL "$PROXY" 2>/dev/null || true
    fi
    rm -rf "$DIR"
}
trap cleanup EXIT

fail() {
    echo "e2e: FAILED: $1" >&2
    for n in 1 2 3 4; do
        [ -f "$DIR/run$n.before-restart.log" ] && \
            sed "s/^/node $n (before restart): /" "$DIR/run$n.before-restart.log" >&2
        [ -f "$DIR/run$n.log" ] && sed "s/^/node $n: /" "$DIR/run$n.log" >&2
    done
    [ -f "$DIR/pub.err" ] && sed "s/^/pub: /" "$DIR/pub.err" >&2
    [ -f "$DIR/read.err" ] && sed "s/^/read: /" "$DIR/read.err" >&2
    [ -f "$DIR/nginx.err" ] && sed "s/^/proxy: /" "$DIR/nginx.err" >&2
    [ -f "$DIR/client.err" ] && sed "s/^/client: /" "$DIR/client.err" >&2
    if [ -n "${AUTOBUS_KEY:-}" ]; then
        "$BIN" --server "$(plain_url 1)" node list 2>/dev/null \
            | sed "s/^/nodes: /" >&2 || true
        "$BIN" --server "$(plain_url 1)" shard list 2>/dev/null \
            | sed "s/^/shards: /" >&2 || true
    fi
    exit 1
}

expect() {
    [ "$1" = "$2" ] || fail "$3: expected '$2', got '$1'"
}

plain() {
    echo "127.0.0.1:$((BASE + $1))"
}

plain_url() {
    echo "ws://127.0.0.1:$((BASE + $1))"
}

tls_addr() {
    echo "127.0.0.1:$((BASE + 10 + $1))"
}

url() {
    echo "wss://127.0.0.1:$((BASE + 10 + $1))"
}

client() {
    node=$1
    shift
    "$BIN" --ca "$DIR/ca.pem" --server "$(url "$node")" "$@" 2> "$DIR/client.err" \
        || fail "autobus $* at node $node (wss): exit $?: $(cat "$DIR/client.err")"
}

plain_client() {
    node=$1
    shift
    "$BIN" --server "$(plain_url "$node")" "$@" 2> "$DIR/client.err" \
        || fail "autobus $* at node $node (plain): exit $?: $(cat "$DIR/client.err")"
}

count_lines() {
    if [ -f "$1" ]; then
        wc -l < "$1" | tr -d ' '
    else
        echo 0
    fi
}

count_matches() {
    c=$(grep -c "$1" "$2" 2>/dev/null || true)
    echo "${c:-0}"
}

ready_code() {
    curl -s -o /dev/null -w '%{http_code}' "http://$(plain "$1")/_autobus/ready" || true
}

wait_ready() {
    node=$1
    want=$2
    limit=${3:-200}
    for _ in $(seq 1 "$limit"); do
        got=$(ready_code "$node")
        [ "$got" = "$want" ] && return 0
        sleep 0.1
    done
    fail "node $node readiness stayed $(ready_code "$node"), expected $want"
}

set_cert() {
    cp "$DIR/n$1.$2.pem" "$DIR/n$1.pem.tmp"
    mv -f "$DIR/n$1.pem.tmp" "$DIR/n$1.pem"
}

reload_proxy() {
    nginx -p "$DIR" -c "$DIR/nginx.conf" -e "$DIR/nginx.err" -s reload 2>> "$DIR/nginx.err" \
        || fail "nginx reload failed: $(cat "$DIR/nginx.err")"
}

# Waits until 10 consecutive TLS handshakes agree on $2 (ok|expired), ensuring
# the old nginx worker has stopped accepting new connections after a reload.
wait_tls_state() {
    node=$1
    want=$2
    streak=0
    for _ in $(seq 1 300); do
        matched=0
        if openssl s_client -connect "$(tls_addr "$node")" -CAfile "$DIR/ca.pem" \
            -verify_return_error < /dev/null > "$DIR/tls.$node.out" 2>&1; then
            [ "$want" = "ok" ] && matched=1
        else
            if [ "$want" = "expired" ] && grep -qi "expired" "$DIR/tls.$node.out"; then
                matched=1
            fi
        fi
        if [ "$matched" = 1 ]; then
            streak=$((streak + 1))
            [ "$streak" -ge 10 ] && return 0
        else
            streak=0
            sleep 0.05
        fi
    done
    fail "proxy of node $node did not reach 10 consecutive TLS checks in state '$want': $(cat "$DIR/tls.$node.out")"
}

nginx_workers() {
    mpid=$(cat "$DIR/nginx.pid")
    ps -o pid= --ppid "$mpid" 2>/dev/null | tr -d ' '
}

start() {
    n=$1
    shift
    "$BIN" "$@" run --data "$DIR/n$n" >> "$DIR/run$n.log" 2>&1 &
    pid=$!
    PIDS="$PIDS $pid"
    echo "$pid" > "$DIR/pid$n"
    for _ in $(seq 1 300); do
        grep -q "listening on" "$DIR/run$n.log" && return 0
        kill -0 "$pid" 2>/dev/null || fail "node $n exited"
        sleep 0.1
    done
    fail "node $n did not start listening"
}

remove_pid() {
    drop=$1
    next=""
    for p in $PIDS; do
        [ "$p" = "$drop" ] && continue
        next="$next $p"
    done
    PIDS=$next
}

stop() {
    n=$1
    pid=$(cat "$DIR/pid$n")
    kill -TERM "$pid"
    code=0
    { wait "$pid" || code=$?; } 2> /dev/null
    remove_pid "$pid"
    rm -f "$DIR/pid$n"
    [ "$code" = 0 ] || fail "node $n ended with $code after SIGTERM"
}

says() {
    node=$1
    pattern=$2
    limit=${3:-200}
    for _ in $(seq 1 "$limit"); do
        grep -q "$pattern" "$DIR/run$node.log" && return 0
        sleep 0.1
    done
    fail "node $node did not say: $pattern"
}

wait_matches_gt() {
    node=$1
    pattern=$2
    before=$3
    limit=${4:-200}
    for _ in $(seq 1 "$limit"); do
        now=$(count_matches "$pattern" "$DIR/run$node.log")
        [ "$now" -gt "$before" ] && return 0
        sleep 0.1
    done
    fail "node $node did not log another match for: $pattern (count stayed $before)"
}

wait_new_log() {
    node=$1
    base=$2
    pattern=$3
    limit=${4:-200}
    for _ in $(seq 1 "$limit"); do
        if tail -n "+$((base + 1))" "$DIR/run$node.log" | grep -q "$pattern"; then
            return 0
        fi
        sleep 0.1
    done
    fail "node $node did not log after line $base: $pattern"
}

node_field_plain() {
    query=$1
    target=$2
    col=$3
    "$BIN" --server "$(plain_url "$query")" node list 2>/dev/null \
        | awk -F '\t' -v id="$target" -v c="$col" 'NR > 1 && $1 == id { print $c }'
}

nodes_up_count_plain() {
    "$BIN" --server "$(plain_url "$1")" node list 2>/dev/null \
        | awk -F '\t' 'NR > 1 && $4 == "yes"' | wc -l | tr -d ' '
}

wait_nodes_up() {
    query=$1
    want=$2
    limit=${3:-300}
    for _ in $(seq 1 "$limit"); do
        up=$(nodes_up_count_plain "$query")
        [ "$up" = "$want" ] && return 0
        sleep 0.1
    done
    fail "node $query did not see $want nodes up (saw $(nodes_up_count_plain "$query"))"
}

ALERT_PAT="ALERT: new connections of this node reach only "
CLEAR_PAT="new connections of this node reach enough other nodes again"

expect_wss_expired() {
    node=$1
    label=$2
    if "$BIN" --ca "$DIR/ca.pem" --server "$(url "$node")" info > /dev/null 2> "$DIR/tls_check.err"; then
        fail "$label: new wss:// connection to node $node succeeded after cert expired"
    fi
    grep -qi "certificate\|expired" "$DIR/tls_check.err" \
        || fail "$label: new connection to node $node failed for unexpected reason: $(cat "$DIR/tls_check.err")"
}

wait_node_up_state() {
    query=$1
    target=$2
    want=$3
    limit=${4:-200}
    for _ in $(seq 1 "$limit"); do
        got=$(node_field_plain "$query" "$target" 4)
        [ "$got" = "$want" ] && return 0
        sleep 0.1
    done
    fail "node $target did not reach up=$want (stayed $(node_field_plain "$query" "$target" 4))"
}

wait_node_suspects() {
    query=$1
    target=$2
    want=$3
    limit=${4:-200}
    for _ in $(seq 1 "$limit"); do
        got=$(node_field_plain "$query" "$target" 10)
        [ "$got" = "$want" ] && return 0
        sleep 0.1
    done
    fail "node $target suspects did not reach '$want' (stayed '$(node_field_plain "$query" "$target" 10)')"
}

wait_shards_open() {
    query=$1
    limit=${2:-300}
    for _ in $(seq 1 "$limit"); do
        open=$("$BIN" --server "$(plain_url "$query")" shard list 2>/dev/null \
            | awk -F '\t' 'NR > 1 && $3 == "open" && $4 == "0"' | wc -l | tr -d ' ')
        [ "$open" = 4 ] && return 0
        sleep 0.1
    done
    fail "not all 4 shards opened with 0 unresolved epochs"
}

wait_shards_off_node() {
    query=$1
    off=$2
    limit=${3:-300}
    for _ in $(seq 1 "$limit"); do
        out=$("$BIN" --server "$(plain_url "$query")" shard list 2>/dev/null || true)
        open=$(printf '%s\n' "$out" | awk -F '\t' 'NR > 1 && $3 == "open" && $4 == "0"' | wc -l | tr -d ' ')
        on_off=$(printf '%s\n' "$out" | awk -F '\t' -v pat="[0-9a-f]:$off:[0-9]" 'NR > 1 && $8 ~ pat' | wc -l | tr -d ' ')
        if [ "$open" = 4 ] && [ "$on_off" = 0 ]; then
            # Also verify node $off is not a member of any shard's current open epoch.
            still_member=0
            for sid in 0 1 2 3; do
                sinfo=$("$BIN" --server "$(plain_url "$query")" shard info "$sid" 2>/dev/null || true)
                if printf '%s\n' "$sinfo" | grep -q "phase=open .*[0-9a-f]:$off:[0-9]"; then
                    still_member=1
                    break
                fi
            done
            if [ "$still_member" = 0 ]; then
                return 0
            fi
        fi
        sleep 0.1
    done
    fail "shards did not move off node $off and open cleanly"
}

check_workers_alive() {
    kill -0 "$PUB_PID" 2>/dev/null || fail "background publisher died"
    kill -0 "$READ_PID" 2>/dev/null || fail "background reader died"
    kill -0 "$FEED_PID" 2>/dev/null || fail "background feeder died"
}

wait_traffic_advances() {
    min_delta=$1
    limit=${2:-200}
    pub_start=$(count_lines "$DIR/pub.acks")
    read_start=$(count_lines "$DIR/read.out")
    for _ in $(seq 1 "$limit"); do
        check_workers_alive
        pub_now=$(count_lines "$DIR/pub.acks")
        read_now=$(count_lines "$DIR/read.out")
        if [ $((pub_now - pub_start)) -ge "$min_delta" ] \
            && [ $((read_now - read_start)) -ge "$min_delta" ]; then
            return 0
        fi
        sleep 0.1
    done
    fail "traffic did not advance by $min_delta (pub: $pub_start -> $(count_lines "$DIR/pub.acks"), read: $read_start -> $(count_lines "$DIR/read.out"))"
}

verify_prefix_no_loss() {
    node=$1
    want_count=$2
    label=$3
    actual_file="$DIR/verify.actual"
    expected_file="$DIR/verify.expected"
    client "$node" read "$QUEUE" --fail-on-gap > "$actual_file"
    got_count=$(count_lines "$actual_file")
    [ "$got_count" -ge "$want_count" ] \
        || fail "$label: expected at least $want_count records, read only $got_count"
    seq 1 "$want_count" | sed 's/^/rec-/' > "$expected_file"
    head -n "$want_count" "$actual_file" > "$actual_file.head"
    diff -u "$expected_file" "$actual_file.head" >&2 \
        || fail "$label: acknowledged records differ from read back"
}

echo "== private CA and per-node certificates (good and expired)"
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 2 \
    -subj "/CN=autobus e2e dials CA" -addext "basicConstraints=critical,CA:TRUE" \
    -addext "keyUsage=critical,keyCertSign" \
    -keyout "$DIR/ca.key" -out "$DIR/ca.pem" 2> "$DIR/openssl.log" \
    || fail "CA generation failed: $(cat "$DIR/openssl.log")"

cat > "$DIR/proxy.ext" <<EOF
subjectAltName=IP:127.0.0.1,DNS:localhost
basicConstraints=CA:FALSE
keyUsage=digitalSignature
extendedKeyUsage=serverAuth
EOF

# `openssl x509` can date a certificate back only since version 3.4, and
# `openssl ca` always could.
cat > "$DIR/ca.cnf" <<EOF
[ca]
default_ca = dials
[dials]
database = $DIR/ca.index
serial = $DIR/ca.serial
new_certs_dir = $DIR
default_md = sha256
policy = any
unique_subject = no
[any]
commonName = supplied
EOF
: > "$DIR/ca.index"
echo 1000 > "$DIR/ca.serial"

for n in 1 2 3 4; do
    openssl req -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes \
        -subj "/CN=node-$n.local" \
        -keyout "$DIR/n$n.key" -out "$DIR/n$n.csr" 2> "$DIR/openssl.log" \
        || fail "node $n key/csr failed: $(cat "$DIR/openssl.log")"
    openssl x509 -req -in "$DIR/n$n.csr" -CA "$DIR/ca.pem" -CAkey "$DIR/ca.key" \
        -CAcreateserial -days 2 -extfile "$DIR/proxy.ext" \
        -out "$DIR/n$n.good.pem" 2> "$DIR/openssl.log" \
        || fail "node $n good cert failed: $(cat "$DIR/openssl.log")"
    openssl ca -batch -notext -config "$DIR/ca.cnf" -in "$DIR/n$n.csr" \
        -cert "$DIR/ca.pem" -keyfile "$DIR/ca.key" -extfile "$DIR/proxy.ext" \
        -startdate 20200101000000Z -enddate 20200102000000Z \
        -out "$DIR/n$n.expired.pem" 2> "$DIR/openssl.log" \
        || fail "node $n expired cert failed: $(cat "$DIR/openssl.log")"
    cp "$DIR/n$n.good.pem" "$DIR/n$n.pem"
done

echo "== nginx TLS proxy in front of each node (master_process on for reloads)"
proxy_block() {
    cat <<EOF
    server {
        listen $(tls_addr "$1") ssl;
        ssl_certificate $DIR/n$1.pem;
        ssl_certificate_key $DIR/n$1.key;
        location / {
            proxy_pass http://$(plain "$1");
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

cat > "$DIR/nginx.conf" <<EOF
daemon off;
master_process on;
worker_processes 1;
pid $DIR/nginx.pid;
error_log $DIR/nginx.err;
events {
    worker_connections 1024;
}
http {
    access_log off;
    client_body_temp_path $DIR/tmp-body;
    proxy_temp_path $DIR/tmp-proxy;
    fastcgi_temp_path $DIR/tmp-fastcgi;
    uwsgi_temp_path $DIR/tmp-uwsgi;
    scgi_temp_path $DIR/tmp-scgi;
    map \$http_upgrade \$connection_upgrade {
        default upgrade;
        '' close;
    }
$(proxy_block 1)
$(proxy_block 2)
$(proxy_block 3)
$(proxy_block 4)
}
EOF

nginx -p "$DIR" -c "$DIR/nginx.conf" -e "$DIR/nginx.err" > "$DIR/nginx.out" 2>&1 &
PROXY=$!
for _ in $(seq 1 100); do
    [ -s "$DIR/nginx.pid" ] && break
    kill -0 "$PROXY" 2>/dev/null || fail "nginx exited: $(cat "$DIR/nginx.out") $(cat "$DIR/nginx.err")"
    sleep 0.1
done
[ -s "$DIR/nginx.pid" ] || fail "nginx did not write pid: $(cat "$DIR/nginx.out")"
for n in 1 2 3 4; do
    wait_tls_state "$n" ok
done

echo "== step 1: four nodes (three voters), fresh_dial_interval=1s, continuous pub & read"
"$BIN" init --data "$DIR/n1" --advertise "$(url 1)" --admin-key-out "$DIR/admin.nk" \
    --listen "$(plain 1)" --shards 4 --replication 3 2> "$DIR/init.log" \
    || fail "init: $(cat "$DIR/init.log")"
export AUTOBUS_KEY="$DIR/admin.nk"

start 1 --ca "$DIR/ca.pem" -v
wait_nodes_up 1 1

(umask 077 && : > "$DIR/token")
"$BIN" --ca "$DIR/ca.pem" --server "$(url 1)" token create --ttl 10m --uses 3 \
    > "$DIR/token" 2> "$DIR/token.err" || fail "token create: $(cat "$DIR/token.err")"

for n in 2 3 4; do
    "$BIN" --ca "$DIR/ca.pem" join --data "$DIR/n$n" --seed "$(url 1)" \
        --advertise "$(url "$n")" --listen "$(plain "$n")" --token-file "$DIR/token" \
        2> "$DIR/join$n.log" || fail "join of node $n: $(cat "$DIR/join$n.log")"
    start "$n" --ca "$DIR/ca.pem" -v
done
wait_nodes_up 1 4

OUT=$(client 1 node promote 2 3)
for _ in $(seq 1 200); do
    voters=$("$BIN" --ca "$DIR/ca.pem" --server "$(url 1)" node list 2>/dev/null \
        | awk -F '\t' 'NR > 1 && $5 == "yes"' | wc -l | tr -d ' ')
    [ "$voters" = 3 ] && break
    sleep 0.1
done
expect "$voters" 3 "number of voters after promote 2 3"
expect "$(node_field_plain 1 4 5)" "no" "node 4 remains non-voter"

OUT=$(client 1 config set --fresh-dial-interval 1s)
wait_shards_open 1

# Ensure full peer links with node 4 are established before step 2.
for n in 1 2 3; do
    says "$n" "control link to node 4 is up"
    says "$n" "control link from node 4 is up"
    says 4 "control link to node $n is up"
    says 4 "control link from node $n is up"
done

# Ensure node 4 holds seats on at least one shard (rebalance once if initial placement happened before node 4 booted).
find_node4_shard() {
    # Prefer a shard sequenced by node 4.
    s=$(client 1 shard list | awk -F '\t' 'NR > 1 && $8 ~ /[0-9a-f]:4:[0-9]/ { print $1; exit }')
    if [ -n "$s" ]; then
        echo "$s"
        return 0
    fi
    # Otherwise pick any shard where node 4 holds a replica seat in the open epoch.
    for sid in 0 1 2 3; do
        sinfo=$(client 1 shard info "$sid")
        if printf '%s\n' "$sinfo" | grep -q "phase=open .*[0-9a-f]:4:[0-9]"; then
            echo "$sid"
            return 0
        fi
    done
    return 1
}

SHARD4=$(find_node4_shard || true)
if [ -z "$SHARD4" ]; then
    OUT=$(client 1 shard rebalance)
    for _ in $(seq 1 200); do
        SHARD4=$(find_node4_shard || true)
        [ -n "$SHARD4" ] && break
        sleep 0.1
    done
    wait_shards_open 1
fi
[ -n "$SHARD4" ] || fail "expected node 4 to hold at least one shard seat"
SHARD4_COUNT=0
for sid in 0 1 2 3; do
    if client 1 shard info "$sid" | grep -q "phase=open .*[0-9a-f]:4:[0-9]"; then
        SHARD4_COUNT=$((SHARD4_COUNT + 1))
    fi
done
QUEUE=""
for i in $(seq 0 63); do
    cand="orders-$i"
    "$BIN" --ca "$DIR/ca.pem" --server "$(url 1)" -v pub --lines "$cand" \
        < /dev/null > /dev/null 2> "$DIR/probe.err" || fail "probe queue $cand: $(cat "$DIR/probe.err")"
    s=$(sed -n 's/.*PUB\.INFO shard=\([0-9][0-9]*\).*/\1/p' "$DIR/probe.err" | head -n 1)
    if [ "$s" = "$SHARD4" ]; then
        QUEUE=$cand
        break
    fi
done
[ -n "$QUEUE" ] || fail "could not find a queue hashing to shard $SHARD4"
echo "step 1: selected queue $QUEUE on shard $SHARD4 (node 4 holds seats on $SHARD4_COUNT/4 shards)"

# Verify all new wss:// connections work to all four nodes.
for n in 1 2 3 4; do
    OUT=$(client "$n" info)
done

# Start continuous publisher (connected to node 1 via wss://) and reader (node 2 via wss://).
mkfifo "$DIR/pub.fifo"
: > "$DIR/pub.acks"
: > "$DIR/read.out"

"$BIN" --ca "$DIR/ca.pem" --server "$(url 1)" -v pub --lines --retry-timeout 30s "$QUEUE" \
    < "$DIR/pub.fifo" > "$DIR/pub.acks" 2> "$DIR/pub.err" &
PUB_PID=$!

(
    seq=0
    while [ ! -f "$DIR/pub.stop" ]; do
        seq=$((seq + 1))
        printf 'rec-%d\n' "$seq"
        echo "$seq" > "$DIR/pub.sent"
        sleep 0.1
    done
) > "$DIR/pub.fifo" &
FEED_PID=$!

"$BIN" --ca "$DIR/ca.pem" --server "$(url 2)" -v read --follow --fail-on-gap "$QUEUE" \
    > "$DIR/read.out" 2> "$DIR/read.err" &
READ_PID=$!

wait_traffic_advances 5 200
for v in 1 2 3; do
    expect "$(count_matches "$ALERT_PAT" "$DIR/run$v.log")" 0 \
        "no alert on voter $v in step 1"
done
echo "step 1: ok (4 nodes up, 3 voters, pub=$(count_lines "$DIR/pub.acks"), read=$(count_lines "$DIR/read.out"))"

echo "== step 2: node 4 certificate expires"
for n in 1 2 3 4; do
    eval "S2_LINE_$n=$(count_lines "$DIR/run$n.log")"
done
WORKERS_BEFORE_S2=$(nginx_workers)
EPOCH_BEFORE_S2=$(client 1 shard list | awk -F '\t' -v s="$SHARD4" 'NR > 1 && $1 == s { print $2 }')

set_cert 4 expired
reload_proxy
T2_START=$(now_ms)
wait_tls_state 4 expired
expect_wss_expired 4 "step 2"
for n in 1 2 3; do
    OUT=$(client "$n" info)
done

# Node 4 must be marked down within a bounded time (20s) despite old links staying up.
wait_node_up_state 1 4 no 200
T2_DOWN_MS=$(elapsed_ms "$T2_START")

# Check old nginx worker still lives (holding old WebSocket links) and zero peer links with node 4 dropped.
OLD_WORKER_ALIVE=0
for wpid in $WORKERS_BEFORE_S2; do
    if kill -0 "$wpid" 2>/dev/null; then
        OLD_WORKER_ALIVE=1
    fi
done
expect "$OLD_WORKER_ALIVE" 1 "step 2: old nginx worker still alive holding existing links"

for n in 1 2 3; do
    eval "base=\$S2_LINE_$n"
    if tail -n "+$((base + 1))" "$DIR/run$n.log" | grep -q "link .* node 4 is down"; then
        fail "step 2: node $n lost an existing link to/from node 4"
    fi
done
if tail -n "+$((S2_LINE_4 + 1))" "$DIR/run4.log" | grep -q "link .* node [123] is down"; then
    fail "step 2: node 4 lost an existing link to a voter"
fi

# Verify suspicion path in registry is fresh_dial (not heartbeat or probe silence).
NODE4_JSON=$(client 1 node list --json)
printf '%s\n' "$NODE4_JSON" | grep -q '"fresh_dial"' \
    || fail "step 2: node 4 down but suspected_by did not report fresh_dial: $NODE4_JSON"
if printf '%s\n' "$NODE4_JSON" | grep -q '"heartbeat"\|"probe"'; then
    fail "step 2: node 4 suspected for heartbeat/probe instead of fresh_dial only: $NODE4_JSON"
fi

# Shards move off node 4 and stay open with 0 unresolved epochs.
wait_shards_off_node 1 4 200
T2_SHARDS_MS=$(elapsed_ms "$T2_START")
EPOCH_AFTER_S2=$(client 1 shard list | awk -F '\t' -v s="$SHARD4" 'NR > 1 && $1 == s { print $2 }')
SEQ_AFTER_S2=$(client 1 shard list | awk -F '\t' -v s="$SHARD4" 'NR > 1 && $1 == s { print $8 }')
[ "$EPOCH_AFTER_S2" != "$EPOCH_BEFORE_S2" ] \
    || fail "step 2: shard $SHARD4 epoch did not advance from $EPOCH_BEFORE_S2"
case "$SEQ_AFTER_S2" in
    *:4:*) fail "step 2: shard $SHARD4 still sequenced by node 4 ($SEQ_AFTER_S2)" ;;
esac

# Traffic continues and no acknowledged record was lost.
wait_traffic_advances 5 200
ACKS_S2=$(count_lines "$DIR/pub.acks")
verify_prefix_no_loss 1 "$ACKS_S2" "step 2"

# Verify operator log lines: each peer and node 4 say why node 4 counts as down,
# and each voter reports the TLS error on new connections to node 4.
for v in 1 2 3; do
    eval "base=\$S2_LINE_$v"
    wait_new_log "$v" "$base" "node 4 counts as down: new connections to it fail from nodes " 200
    wait_new_log "$v" "$base" "new connections to node 4 fail: .*certificate expired" 200
done
wait_new_log 4 "$S2_LINE_4" "this node counts as down: new connections to it fail from nodes " 200

for v in 1 2 3; do
    expect "$(count_matches "$ALERT_PAT" "$DIR/run$v.log")" 0 \
        "no dials-few alert on voter $v in step 2"
done
READY4_S2=$(ready_code 4)
echo "step 2: ok (node 4 down in ${T2_DOWN_MS}ms via fresh_dial while old links stayed up; shards moved in ${T2_SHARDS_MS}ms: shard $SHARD4 epoch $EPOCH_BEFORE_S2->$EPOCH_AFTER_S2 seq=$SEQ_AFTER_S2; node 4 ready=$READY4_S2; acks=$ACKS_S2)"
echo "step 2: node list while node 4 is down:"
client 1 node list | sed 's/^/  /'
echo "step 2: node log lines during step 2:"
for n in 1 2 3 4; do
    eval "base=\$S2_LINE_$n"
    tail -n "+$((base + 1))" "$DIR/run$n.log" | sed "s/^/  node $n: /"
done

echo "== step 3: node 4 gets a good certificate again"
for n in 1 2 3 4; do
    eval "S3_LINE_$n=$(count_lines "$DIR/run$n.log")"
done
BOOT4_S3=$(node_field_plain 1 4 9)
set_cert 4 good
reload_proxy
T3_START=$(now_ms)
wait_tls_state 4 ok

wait_node_up_state 1 4 yes 200
T3_UP_MS=$(elapsed_ms "$T3_START")
expect "$(node_field_plain 1 4 9)" "$BOOT4_S3" "step 3: node 4 boot slot unchanged (no restart)"
wait_ready 4 200 200
T3_READY_MS=$(elapsed_ms "$T3_START")
wait_node_suspects 1 4 0 200
for v in 1 2 3; do
    eval "base=\$S3_LINE_$v"
    wait_new_log "$v" "$base" "node 4 is up again" 200
done
wait_new_log 4 "$S3_LINE_4" "this node counts as up again" 200
OUT=$(client 4 info)
wait_traffic_advances 5 200
echo "step 3: ok (node 4 up without restart in ${T3_UP_MS}ms, ready 200 in ${T3_READY_MS}ms, boot=$BOOT4_S3, suspects=$(node_field_plain 1 4 10))"
echo "step 3: node log lines during step 3:"
for n in 1 2 3 4; do
    eval "base=\$S3_LINE_$n"
    tail -n "+$((base + 1))" "$DIR/run$n.log" | sed "s/^/  node $n: /"
done

echo "== step 4: staggered expiry (node 4, then 3, then 2, with node 1 still good)"
for n in 1 2 3 4; do
    wait_node_suspects 1 "$n" 0 100
    eval "S4A_LINE_$n=$(count_lines "$DIR/run$n.log")"
done

# 4a: node 4 expires first and goes down for fresh_dial; no voter alerts yet.
set_cert 4 expired
reload_proxy
T4A_START=$(now_ms)
wait_tls_state 4 expired
expect_wss_expired 4 "step 4a"
for n in 1 2 3; do
    OUT=$(client "$n" info)
done
wait_node_up_state 1 4 no 200
T4A_DOWN_MS=$(elapsed_ms "$T4A_START")
wait_node_suspects 1 4 "3 fresh_dial" 200
for v in 1 2 3; do
    expect "$(count_matches "$ALERT_PAT" "$DIR/run$v.log")" 0 \
        "step 4a: no alert on voter $v when only node 4 expired"
done
echo "step 4a: node 4 down in ${T4A_DOWN_MS}ms (suspects=$(node_field_plain 1 4 10))"

# 4b: node 3 expires next (nodes 1 and 2 remain good). Voters 1 and 2 reach
# only 1 of 3 other nodes (< half), alert, and take back their fresh_dial
# suspicions so node 4 comes back up without its certificate being fixed.
for n in 1 2 3 4; do
    eval "S4B_LINE_$n=$(count_lines "$DIR/run$n.log")"
done
set_cert 3 expired
reload_proxy
T4B_START=$(now_ms)
wait_tls_state 3 expired
expect_wss_expired 3 "step 4b"
for n in 1 2; do
    OUT=$(client "$n" info)
done
for v in 1 2; do
    eval "base=\$S4B_LINE_$v"
    wait_new_log "$v" "$base" "ALERT: new connections of this node reach only 1 of 3 other nodes\." 200
done
T4B_ALERT_MS=$(elapsed_ms "$T4B_START")
wait_node_up_state 1 4 yes 200
T4B_BACK_MS=$(elapsed_ms "$T4B_START")
wait_ready 4 200 200
for v in 1 2 3; do
    eval "base=\$S4B_LINE_$v"
    wait_new_log "$v" "$base" "node 4 is up again" 200
done
wait_new_log 4 "$S4B_LINE_4" "this node counts as up again" 200
expect "$(nodes_up_count_plain 1)" 4 "step 4b: all 4 nodes up once voters 1 and 2 reach fewer than half"
expect "$(count_matches "$ALERT_PAT" "$DIR/run3.log")" 0 \
    "step 4b: voter 3 still reaches nodes 1 and 2 (2 of 3) so must not alert yet"
expect_wss_expired 4 "step 4b (node 4 still expired)"
wait_traffic_advances 5 200
echo "step 4b: voters 1 and 2 alerted (1 of 3) in ${T4B_ALERT_MS}ms; node 4 back up in ${T4B_BACK_MS}ms without cert fix (suspects=$(node_field_plain 1 4 10), node 3 up=$(node_field_plain 1 3 4))"

# 4c: node 2 expires next (only node 1 stays good). Voter 1 drops from 1 of 3
# to 0 of 3 (prints another alert), voter 3 drops to 1 of 3 (alerts and takes
# back its suspicion of node 4), and all four nodes stay up with zero suspects.
for n in 1 2 3 4; do
    eval "S4C_LINE_$n=$(count_lines "$DIR/run$n.log")"
done
set_cert 2 expired
reload_proxy
T4C_START=$(now_ms)
wait_tls_state 2 expired
expect_wss_expired 2 "step 4c"
OUT=$(client 1 info)
wait_new_log 1 "$S4C_LINE_1" "ALERT: new connections of this node reach only 0 of 3 other nodes\." 200
T4C_V1_MS=$(elapsed_ms "$T4C_START")
wait_new_log 3 "$S4C_LINE_3" "ALERT: new connections of this node reach only 1 of 3 other nodes\." 200
T4C_V3_MS=$(elapsed_ms "$T4C_START")
for n in 1 2 3 4; do
    wait_node_suspects 1 "$n" 0 200
done
S4C_PUB_BEFORE=$(count_lines "$DIR/pub.acks")
S4C_READ_BEFORE=$(count_lines "$DIR/read.out")
T4C_HOLD_START=$(now_ms)
while [ "$(elapsed_ms "$T4C_HOLD_START")" -lt 4000 ]; do
    check_workers_alive
    expect "$(nodes_up_count_plain 1)" 4 "step 4c: all 4 nodes must remain up with only node 1 good"
    for n in 1 2 3 4; do
        expect "$(node_field_plain 1 "$n" 10)" 0 "step 4c: node $n must carry 0 suspects"
    done
    sleep 0.25
done
T4C_HOLD_MS=$(elapsed_ms "$T4C_HOLD_START")
S4C_PUB_DELTA=$(( $(count_lines "$DIR/pub.acks") - S4C_PUB_BEFORE ))
S4C_READ_DELTA=$(( $(count_lines "$DIR/read.out") - S4C_READ_BEFORE ))
[ "$S4C_PUB_DELTA" -ge 5 ] || fail "step 4c: publisher stalled during hold (delta=$S4C_PUB_DELTA)"
[ "$S4C_READ_DELTA" -ge 5 ] || fail "step 4c: reader stalled during hold (delta=$S4C_READ_DELTA)"
OUT=$(client 1 info)
for n in 2 3 4; do
    expect_wss_expired "$n" "step 4c (hold end)"
done
echo "step 4c: v1 alerted 0 of 3 in ${T4C_V1_MS}ms, v3 alerted 1 of 3 in ${T4C_V3_MS}ms; held ${T4C_HOLD_MS}ms with 4/4 up and 0 suspects (pub +${S4C_PUB_DELTA}, read +${S4C_READ_DELTA})"

# 4d: restore certificates on nodes 2, 3, and 4; all three voters clear.
for v in 1 2 3; do
    eval "S4D_CLEAR_BEFORE_$v=$(count_matches "$CLEAR_PAT" "$DIR/run$v.log")"
done
for n in 2 3 4; do
    set_cert "$n" good
done
reload_proxy
T4D_START=$(now_ms)
for n in 2 3 4; do
    wait_tls_state "$n" ok
done
S4D_CLEAR_TIMES=""
for v in 1 2 3; do
    eval "before=\$S4D_CLEAR_BEFORE_$v"
    wait_matches_gt "$v" "$CLEAR_PAT" "$before" 200
    t=$(elapsed_ms "$T4D_START")
    S4D_CLEAR_TIMES="$S4D_CLEAR_TIMES v$v=${t}ms"
done
for n in 1 2 3 4; do
    OUT=$(client "$n" info)
    wait_node_suspects 1 "$n" 0 100
done
expect "$(nodes_up_count_plain 1)" 4 "step 4d: all 4 nodes up after restore"
wait_traffic_advances 5 200
echo "step 4: ok (staggered expiry cleared:$S4D_CLEAR_TIMES; all 4 wss:// connections work)"
echo "step 4: voter alert/clear log lines during step 4:"
for v in 1 2 3; do
    eval "base=\$S4A_LINE_$v"
    tail -n "+$((base + 1))" "$DIR/run$v.log" | sed "s/^/  node $v: /"
done

echo "== step 5: all four certificates expire at once"
for n in 1 2 3 4; do
    eval "S5_LINE_$n=$(count_lines "$DIR/run$n.log")"
done

for n in 1 2 3 4; do
    set_cert "$n" expired
done
reload_proxy
T5_START=$(now_ms)
for n in 1 2 3 4; do
    wait_tls_state "$n" expired
done
expect_wss_expired 1 "step 5"

# Every voter must print its ALERT (0 of 3) and the TLS error on failed new connections to every other node within a bounded time (20s).
S5_ALERT_TIMES=""
for v in 1 2 3; do
    eval "base=\$S5_LINE_$v"
    wait_new_log "$v" "$base" "ALERT: new connections of this node reach only 0 of 3 other nodes\." 200
    t=$(elapsed_ms "$T5_START")
    S5_ALERT_TIMES="$S5_ALERT_TIMES v$v=${t}ms"
    for other in 1 2 3 4; do
        [ "$other" = "$v" ] && continue
        wait_new_log "$v" "$base" "new connections to node $other fail: .*certificate expired" 200
    done
done
for n in 1 2 3 4; do
    wait_node_suspects 1 "$n" 0 200
done

# Hold for at least three dial intervals (4000ms > 3 * 1000ms) after all alerts:
# no node may be marked down, and publishes + reads keep advancing over open links.
S5_PUB_BEFORE=$(count_lines "$DIR/pub.acks")
S5_READ_BEFORE=$(count_lines "$DIR/read.out")
T5_HOLD_START=$(now_ms)
while [ "$(elapsed_ms "$T5_HOLD_START")" -lt 4000 ]; do
    check_workers_alive
    up=$(nodes_up_count_plain 1)
    expect "$up" 4 "step 5: all 4 nodes must remain up while all certs expired"
    for n in 1 2 3 4; do
        expect "$(node_field_plain 1 "$n" 10)" 0 "step 5: node $n must carry 0 suspects while all certs expired"
    done
    sleep 0.25
done
T5_HOLD_MS=$(elapsed_ms "$T5_HOLD_START")
S5_PUB_DELTA=$(( $(count_lines "$DIR/pub.acks") - S5_PUB_BEFORE ))
S5_READ_DELTA=$(( $(count_lines "$DIR/read.out") - S5_READ_BEFORE ))
[ "$S5_PUB_DELTA" -ge 5 ] || fail "step 5: publisher stalled during hold (delta=$S5_PUB_DELTA)"
[ "$S5_READ_DELTA" -ge 5 ] || fail "step 5: reader stalled during hold (delta=$S5_READ_DELTA)"
S5_NODE4_ALERTS=$(count_matches "$ALERT_PAT" "$DIR/run4.log")
echo "step 5: ok (alerts:$S5_ALERT_TIMES; held ${T5_HOLD_MS}ms >= 3 dial intervals with 4/4 up and 0 suspects; pub +${S5_PUB_DELTA}, read +${S5_READ_DELTA}; node 4 alerts=$S5_NODE4_ALERTS)"
echo "step 5: node log lines during step 5:"
for n in 1 2 3 4; do
    eval "base=\$S5_LINE_$n"
    tail -n "+$((base + 1))" "$DIR/run$n.log" | sed "s/^/  node $n: /"
done

echo "== step 6: all four certificates are replaced with good ones"
for n in 1 2 3 4; do
    eval "S6_LINE_$n=$(count_lines "$DIR/run$n.log")"
done
for v in 1 2 3; do
    eval "S6_CLEAR_BEFORE_$v=$(count_matches "$CLEAR_PAT" "$DIR/run$v.log")"
done

for n in 1 2 3 4; do
    set_cert "$n" good
done
reload_proxy
T6_START=$(now_ms)
for n in 1 2 3 4; do
    wait_tls_state "$n" ok
done

S6_CLEAR_TIMES=""
for v in 1 2 3; do
    eval "before=\$S6_CLEAR_BEFORE_$v"
    wait_matches_gt "$v" "$CLEAR_PAT" "$before" 200
    t=$(elapsed_ms "$T6_START")
    S6_CLEAR_TIMES="$S6_CLEAR_TIMES v$v=${t}ms"
done

for n in 1 2 3 4; do
    OUT=$(client "$n" info)
done
expect "$(nodes_up_count_plain 1)" 4 "step 6: all 4 nodes up"
wait_traffic_advances 5 200
echo "step 6: ok (cleared:$S6_CLEAR_TIMES; all 4 wss:// connections work)"
echo "step 6: node log lines during step 6:"
for n in 1 2 3 4; do
    eval "base=\$S6_LINE_$n"
    tail -n "+$((base + 1))" "$DIR/run$n.log" | sed "s/^/  node $n: /"
done

echo "== step 7: all four certificates expire again, node 4 restarts"
for v in 1 2 3; do
    eval "S7_EXPIRE_LINE_$v=$(count_lines "$DIR/run$v.log")"
    eval "S7_CLEAR_BEFORE_$v=$(count_matches "$CLEAR_PAT" "$DIR/run$v.log")"
done

for n in 1 2 3 4; do
    set_cert "$n" expired
done
reload_proxy
T7_EXPIRE_START=$(now_ms)
for n in 1 2 3 4; do
    wait_tls_state "$n" expired
done
for v in 1 2 3; do
    eval "base=\$S7_EXPIRE_LINE_$v"
    wait_new_log "$v" "$base" "ALERT: new connections of this node reach only 0 of 3 other nodes\." 200
done
T7_ALERT_MS=$(elapsed_ms "$T7_EXPIRE_START")
for n in 1 2 3 4; do
    wait_node_suspects 1 "$n" 0 200
done

BOOT4_S7=$(node_field_plain 1 4 9)
for n in 1 2 3; do
    eval "S7_LINE_$n=$(count_lines "$DIR/run$n.log")"
done

cp "$DIR/run4.log" "$DIR/run4.before-restart.log"
T7_STOP_START=$(now_ms)
stop 4
T7_STOP_MS=$(elapsed_ms "$T7_STOP_START")
: > "$DIR/run4.log"
start 4 --ca "$DIR/ca.pem" -v
T7_RESTART_START=$(now_ms)

# Node 4 must fail to link with certificate errors and stay unable to boot.
says 4 "link to node .*: .*certificate\|expired" 200
T7_ERR_MS=$(elapsed_ms "$T7_RESTART_START")

# Hold for at least three dial intervals (4000ms) while all certs remain expired.
T7_HOLD_START=$(now_ms)
S7_PUB_BEFORE=$(count_lines "$DIR/pub.acks")
S7_READ_BEFORE=$(count_lines "$DIR/read.out")
while [ "$(elapsed_ms "$T7_HOLD_START")" -lt 4000 ]; do
    check_workers_alive
    expect "$(node_field_plain 1 4 4)" "no" "step 7: restarted node 4 must stay down while expired"
    expect "$(node_field_plain 1 4 9)" "$BOOT4_S7" "step 7: restarted node 4 must not advance boot slot"
    expect "$(ready_code 4)" "503" "step 7: restarted node 4 must stay unready (503)"
    for v in 1 2 3; do
        expect "$(node_field_plain 1 "$v" 4)" "yes" "step 7: voter $v must stay up"
        expect "$(node_field_plain 1 "$v" 10)" "0" "step 7: voter $v must carry 0 stale suspicions"
    done
    sleep 0.25
done
T7_HOLD_MS=$(elapsed_ms "$T7_HOLD_START")
wait_shards_off_node 1 4 200
S7_PUB_DELTA=$(( $(count_lines "$DIR/pub.acks") - S7_PUB_BEFORE ))
S7_READ_DELTA=$(( $(count_lines "$DIR/read.out") - S7_READ_BEFORE ))
[ "$S7_PUB_DELTA" -ge 5 ] || fail "step 7: publisher stalled while node 4 restarted (delta=$S7_PUB_DELTA)"
[ "$S7_READ_DELTA" -ge 5 ] || fail "step 7: reader stalled while node 4 restarted (delta=$S7_READ_DELTA)"

echo "step 7 (while expired): stopped in ${T7_STOP_MS}ms, alert in ${T7_ALERT_MS}ms, cert err in ${T7_ERR_MS}ms, held ${T7_HOLD_MS}ms (node 4 down/503, boot=$BOOT4_S7, voters 1..3 suspects=0, pub +${S7_PUB_DELTA}, read +${S7_READ_DELTA})"
echo "step 7: node list while node 4 cannot return:"
plain_client 1 node list | sed 's/^/  /'
echo "step 7: node 4 log lines while expired:"
sed 's/^/  node 4: /' "$DIR/run4.log"
echo "step 7: voter log lines since restart:"
for v in 1 2 3; do
    eval "base=\$S7_LINE_$v"
    tail -n "+$((base + 1))" "$DIR/run$v.log" | sed "s/^/  node $v: /"
done

# Restore good certificates: node 4 must come back with a new boot slot, and voters clear alert.
for n in 1 2 3 4; do
    set_cert "$n" good
done
reload_proxy
T7_RESTORE_START=$(now_ms)
for n in 1 2 3 4; do
    wait_tls_state "$n" ok
done

wait_node_up_state 1 4 yes 200
T7_BACK_MS=$(elapsed_ms "$T7_RESTORE_START")
BOOT4_AFTER=$(node_field_plain 1 4 9)
[ "$BOOT4_AFTER" != "$BOOT4_S7" ] && [ "$BOOT4_AFTER" != "-" ] \
    || fail "step 7: node 4 boot slot did not advance after restart (was $BOOT4_S7, now $BOOT4_AFTER)"
wait_ready 4 200 200
T7_READY_MS=$(elapsed_ms "$T7_RESTORE_START")

S7_CLEAR_TIMES=""
for v in 1 2 3; do
    eval "before=\$S7_CLEAR_BEFORE_$v"
    wait_matches_gt "$v" "$CLEAR_PAT" "$before" 200
    t=$(elapsed_ms "$T7_RESTORE_START")
    S7_CLEAR_TIMES="$S7_CLEAR_TIMES v$v=${t}ms"
done

wait_shards_open 1
for n in 1 2 3 4; do
    OUT=$(client "$n" info)
done
echo "step 7 (restored): node 4 up in ${T7_BACK_MS}ms (boot $BOOT4_S7->$BOOT4_AFTER, ready 200 in ${T7_READY_MS}ms; cleared:$S7_CLEAR_TIMES)"

echo "== stop traffic and verify zero loss across the whole run"
touch "$DIR/pub.stop"
feed_code=0
{ wait "$FEED_PID" || feed_code=$?; } 2>/dev/null
FEED_PID=""
[ "$feed_code" = 0 ] || fail "feeder ended with $feed_code"

pub_code=0
{ wait "$PUB_PID" || pub_code=$?; } 2>/dev/null
PUB_PID=""
[ "$pub_code" = 0 ] || fail "continuous publisher ended with $pub_code: $(cat "$DIR/pub.err")"

TOTAL_SENT=$(cat "$DIR/pub.sent")
TOTAL_ACKS=$(count_lines "$DIR/pub.acks")
expect "$TOTAL_ACKS" "$TOTAL_SENT" "every sent record was acknowledged"

for _ in $(seq 1 200); do
    [ "$(count_lines "$DIR/read.out")" -ge "$TOTAL_ACKS" ] && break
    kill -0 "$READ_PID" 2>/dev/null || fail "live reader died before catching up: $(cat "$DIR/read.err")"
    sleep 0.1
done
LIVE_READ=$(count_lines "$DIR/read.out")
expect "$LIVE_READ" "$TOTAL_ACKS" "live reader received every acknowledged record"

kill -TERM "$READ_PID"
read_code=0
{ wait "$READ_PID" || read_code=$?; } 2>/dev/null
READ_PID=""
[ "$read_code" = 0 ] || fail "live reader ended with $read_code after SIGTERM: $(cat "$DIR/read.err")"

seq 1 "$TOTAL_ACKS" | sed 's/^/rec-/' > "$DIR/expected.all"
diff -u "$DIR/expected.all" "$DIR/read.out" >&2 \
    || fail "live reader output differs from acknowledged sequence"

verify_prefix_no_loss 4 "$TOTAL_ACKS" "final read from node 4"
PUB_RETRIES=$(count_matches "retry\|reconnect\|refreshing" "$DIR/pub.err")
READ_RETRIES=$(count_matches "retrying\|reconnect" "$DIR/read.err")
echo "traffic: ok ($TOTAL_ACKS records published, acknowledged, and read back with zero gaps; pub retries=$PUB_RETRIES, read retries=$READ_RETRIES)"

echo "== stop"
stop 4
stop 3
stop 2
stop 1
echo "e2e: ok"
