#!/bin/sh
# End-to-end check of three nodes behind TLS proxies, the way a cluster
# runs across a network nobody trusts: each node listens in the clear on
# loopback and advertises a wss:// address, which a proxy serves with a
# certificate of a private CA. One node creates the cluster, two join
# through the proxies, all three link through them at three replicas per
# epoch, and clients publish and read through any. Whoever does not trust
# the CA gets nowhere: a client, a join, and a node that runs without it.
#
# nginx plays the proxies and openssl the CA, and curl asks a node whether
# it is ready. Where one of them is missing the script says so and checks
# nothing. The data directories must be on a
# filesystem the store accepts, so they are created under target/.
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
DIR=$(mktemp -d "$PWD/target/e2etls.XXXXXX")
BASE=${AUTOBUS_E2E_PORT:-17470}
PIDS=""

cleanup() {
    for pid in $PIDS; do
        kill -KILL "$pid" 2>/dev/null || true
    done
    rm -rf "$DIR"
}
trap cleanup EXIT

fail() {
    echo "e2e: FAILED: $1" >&2
    for n in 1 2 3; do
        [ -f "$DIR/run$n.log" ] && sed "s/^/node $n: /" "$DIR/run$n.log" >&2
    done
    [ -f "$DIR/nginx.err" ] && sed "s/^/proxy: /" "$DIR/nginx.err" >&2
    exit 1
}

expect() {
    [ "$1" = "$2" ] || fail "$3: expected '$2', got '$1'"
}

# Where node $1 listens, in the clear, and what it advertises: its proxy.
plain() {
    echo "127.0.0.1:$((BASE + $1))"
}

url() {
    echo "wss://127.0.0.1:$((BASE + 10 + $1))"
}

# Runs a client command against the proxy of node $1, trusting the CA, and
# prints its output only if it succeeded. Call it in an assignment of its
# own: in a pipeline its failure would end a subshell and not the script.
client() {
    node=$1
    shift
    "$BIN" --ca "$DIR/ca.pem" --server "$(url "$node")" "$@" 2> "$DIR/client.err" \
        || fail "autobus $* at node $node: exit $?: $(cat "$DIR/client.err")"
}

# Starts node $1 with the arguments that follow and waits until it says
# it listens.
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

stop() {
    pid=$(cat "$DIR/pid$1")
    kill -TERM "$pid"
    code=0
    { wait "$pid" || code=$?; } 2> /dev/null
    [ "$code" = 0 ] || fail "node $1 ended with $code after SIGTERM"
    : > "$DIR/run$1.log"
}

# Waits until node $1 has said $2 in its log.
says() {
    for _ in $(seq 1 100); do
        grep -q "$2" "$DIR/run$1.log" && return 0
        sleep 0.1
    done
    fail "node $1 did not say: $2"
}

# Waits until the registry, as node $1 shows it, lists $2 nodes up.
nodes_up() {
    for _ in $(seq 1 300); do
        up=$("$BIN" --ca "$DIR/ca.pem" --server "$(url "$1")" node list 2> /dev/null \
            | awk 'NR > 1 && $4 == "yes"' | wc -l)
        [ "$up" = "$2" ] && return 0
        sleep 0.1
    done
    fail "node $1 does not see $2 nodes up"
}

# Waits until both shards are open with nothing left to recover.
shards_open() {
    for _ in $(seq 1 600); do
        open=$("$BIN" --ca "$DIR/ca.pem" --server "$(url "$1")" shard list 2> /dev/null \
            | awk 'NR > 1 && $3 == "open" && $4 == "0"' | wc -l)
        [ "$open" = 2 ] && return 0
        sleep 0.1
    done
    fail "the shards did not open"
}

echo "== a private CA, and a certificate for the proxies"
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 2 \
    -subj "/CN=autobus e2e CA" -addext "basicConstraints=critical,CA:TRUE" \
    -addext "keyUsage=critical,keyCertSign" \
    -keyout "$DIR/ca.key" -out "$DIR/ca.pem" 2> "$DIR/openssl.log" \
    || fail "the CA: $(cat "$DIR/openssl.log")"
openssl req -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -subj "/CN=127.0.0.1" \
    -keyout "$DIR/proxy.key" -out "$DIR/proxy.csr" 2> "$DIR/openssl.log" \
    || fail "the proxy's key: $(cat "$DIR/openssl.log")"
cat > "$DIR/proxy.ext" <<EOF
subjectAltName=IP:127.0.0.1,DNS:localhost
basicConstraints=CA:FALSE
keyUsage=digitalSignature
extendedKeyUsage=serverAuth
EOF
openssl x509 -req -in "$DIR/proxy.csr" -CA "$DIR/ca.pem" -CAkey "$DIR/ca.key" -CAcreateserial \
    -days 2 -extfile "$DIR/proxy.ext" -out "$DIR/proxy.pem" 2> "$DIR/openssl.log" \
    || fail "the proxy's certificate: $(cat "$DIR/openssl.log")"

echo "== a proxy in front of each node"
proxy() {
    cat <<EOF
    server {
        listen 127.0.0.1:$((BASE + 10 + $1)) ssl;
        ssl_certificate $DIR/proxy.pem;
        ssl_certificate_key $DIR/proxy.key;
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
master_process off;
pid $DIR/nginx.pid;
error_log $DIR/nginx.err;
events {
    worker_connections 256;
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
$(proxy 1)
$(proxy 2)
$(proxy 3)
}
EOF
nginx -p "$DIR" -c "$DIR/nginx.conf" -e "$DIR/nginx.err" > "$DIR/nginx.out" 2>&1 &
PROXY=$!
PIDS="$PIDS $PROXY"
for _ in $(seq 1 100); do
    [ -s "$DIR/nginx.pid" ] && break
    kill -0 "$PROXY" 2>/dev/null || fail "the proxy exited: $(cat "$DIR/nginx.out")"
    sleep 0.1
done
[ -s "$DIR/nginx.pid" ] || fail "the proxy did not start: $(cat "$DIR/nginx.out")"

echo "== one node creates the cluster, and is reached through its proxy"
"$BIN" init --data "$DIR/n1" --advertise "$(url 1)" --admin-key-out "$DIR/admin.nk" \
    --listen "$(plain 1)" --shards 2 --replication 3 2> "$DIR/init.log" \
    || fail "init: $(cat "$DIR/init.log")"
export AUTOBUS_KEY="$DIR/admin.nk"
start 1 --ca "$DIR/ca.pem"
nodes_up 1 1
# A client that does not trust the CA is not served, and is told why.
if "$BIN" --server "$(url 1)" info > /dev/null 2> "$DIR/client.err"; then
    fail "a client that does not trust the CA was served"
fi
grep -qi "certificate" "$DIR/client.err" \
    || fail "the client was turned away for another reason: $(cat "$DIR/client.err")"

echo "== two nodes join through the proxies"
(umask 077 && : > "$DIR/token")
"$BIN" --ca "$DIR/ca.pem" --server "$(url 1)" token create --ttl 10m --uses 2 \
    > "$DIR/token" 2> "$DIR/token.err" || fail "token create: $(cat "$DIR/token.err")"
join() {
    "$BIN" "$@" join --data "$DIR/n$NODE" --seed "$(url "$SEED")" --advertise "$(url "$NODE")" \
        --listen "$(plain "$NODE")" --token-file "$DIR/token" 2> "$DIR/join.log"
}
# Without the CA the seed's certificate cannot be checked. Nothing is
# asked of the seed, and the token is not spent.
NODE=2 SEED=1
if join; then
    fail "a join that does not trust the CA was admitted"
fi
grep -qi "certificate" "$DIR/join.log" \
    || fail "the join was refused for another reason: $(cat "$DIR/join.log")"
# With it, the seed dials the new node back through the new node's own
# proxy before it admits it.
join --ca "$DIR/ca.pem" || fail "join of node 2: $(cat "$DIR/join.log")"

echo "== a node that does not trust the CA links with nobody, and says so"
start 2 -v
says 2 "link to node 1: .*certificate"
# It listens, and it admits no client: it never got far enough to boot.
expect "$(curl -s -o /dev/null -w '%{http_code}' "http://$(plain 2)/_autobus/ready" || true)" 503 \
    "readiness of a node that links with nobody"
BOOT=$("$BIN" --ca "$DIR/ca.pem" --server "$(url 1)" node list 2> /dev/null \
    | awk -F '\t' 'NR > 1 && $1 == 2 { print $9 }')
expect "$BOOT" - "the boot of a node that links with nobody, as the cluster has it"
# Asked to name every link, it named none that it dialed.
if grep -q "link to node 1 is up" "$DIR/run2.log"; then
    fail "a node that does not trust the CA made a link: $(grep "is up" "$DIR/run2.log")"
fi
stop 2

echo "== with the CA the three link, and serve through any proxy"
start 2 --ca "$DIR/ca.pem"
nodes_up 1 2
# The third joins through the second, which has no vote.
NODE=3 SEED=2
join --ca "$DIR/ca.pem" || fail "join of node 3: $(cat "$DIR/join.log")"
start 3 --ca "$DIR/ca.pem"
nodes_up 3 3
shards_open 1
# Every record is stored by all three before it is acknowledged, over
# links that each go through the proxy of the node they lead to.
for n in 1 2 3; do
    OUT=$(client "$n" pub orders "one-$n")
done
for n in 1 2 3; do
    OUT=$(client "$n" read orders --fail-on-gap)
    expect "$(printf '%s\n' "$OUT" | tr '\n' ' ')" "one-1 one-2 one-3 " "queue orders at node $n"
done

echo "== stop"
stop 3
stop 2
stop 1
echo "e2e: ok"
