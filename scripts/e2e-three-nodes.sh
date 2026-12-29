#!/bin/sh
# End-to-end check of three nodes with the real binary, at three replicas
# per epoch: one node creates the cluster, two join with a token, one of
# them through a node without a vote, and both are made voters. Then a
# record published through any node is read from every node, a graceful
# restart of one node loses nothing, a node that is killed comes back and
# the cluster recovers what it held, and until then no read that stops
# short passes for a whole one, a node that falls silent is counted down
# and up again, and a node left without a majority of the voters turns
# clients away until the others return. What the first node counts is held
# against all that.
#
# The data directories must be on a filesystem the store accepts, so they
# are created under target/ and not under /tmp. Needs curl, for the two
# paths a proxy would look at.
set -eu

cd "$(dirname "$0")/.."
BIN=${AUTOBUS_BIN:-}
if [ -z "$BIN" ]; then
    cargo build --locked -p autobus
    BIN=$PWD/target/debug/autobus
fi
DIR=$(mktemp -d "$PWD/target/e2e3.XXXXXX")
BASE=${AUTOBUS_E2E_PORT:-17450}
METRICS=127.0.0.1:$((BASE + 10))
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
    exit 1
}

url() {
    echo "ws://127.0.0.1:$((BASE + $1))"
}

# The status node $1 answers with on its health or readiness path.
http() {
    curl -s -o /dev/null -w '%{http_code}' "http://127.0.0.1:$((BASE + $1))/_autobus/$2" || true
}

expect() {
    [ "$1" = "$2" ] || fail "$3: expected '$2', got '$1'"
}

# Runs a client command against node $1 and prints its output only if it
# succeeded. Call it in an assignment of its own, never in a pipeline or
# inside another command's arguments: there its failure ends a subshell,
# and the script would go on with whatever the rest of the line makes of
# no output.
client() {
    node=$1
    shift
    "$BIN" --server "$(url "$node")" "$@" 2> "$DIR/client.err" \
        || fail "autobus $* at node $node: exit $?: $(cat "$DIR/client.err")"
}

# Everything in the directory of node $1: each directory, and each file
# with a checksum of its bytes. The store's lock file is left out.
tree() {
    (cd "$DIR/n$1" && find . -type d | sort && find . -type f ! -path ./lock -exec md5sum {} + | sort)
}

# The lines of its argument on one line, each followed by a space.
joined() {
    printf '%s\n' "$1" | tr '\n' ' '
}

# Starts node $1 and waits until it admits clients: the listening notice
# only says the port is bound, and a node turns clients away until the
# registry has applied its boot.
start() {
    # The third node says every link that comes up or goes down.
    verbose=""
    [ "$1" = 3 ] && verbose="-v"
    "$BIN" $verbose run --data "$DIR/n$1" >> "$DIR/run$1.log" 2>&1 &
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

# Waits until node $1 has said $3 in its log, after the first $2 lines.
says() {
    for _ in $(seq 1 100); do
        tail -n "+$(($2 + 1))" "$DIR/run$1.log" | grep -q "$3" && return 0
        sleep 0.1
    done
    fail "node $1 did not say: $3"
}

# Sends node $1 the signal $2, waits for it and checks that it ended
# with $3.
stop() {
    pid=$(cat "$DIR/pid$1")
    kill "-$2" "$pid"
    code=0
    # The shell reports a killed child on its own; that is expected here.
    { wait "$pid" || code=$?; } 2> /dev/null
    : > "$DIR/run$1.log.new"
    cat "$DIR/run$1.log" >> "$DIR/run$1.old"
    mv "$DIR/run$1.log.new" "$DIR/run$1.log"
    [ "$code" = "$3" ] || fail "node $1 ended with $code after SIG$2, expected $3: $(cat "$DIR/run$1.old")"
}

# Column $3 of the row of node $2 in the list of nodes as node $1 shows
# it: 4 is whether it is up, 9 its boot.
row() {
    "$BIN" --server "$(url "$1")" node list 2> /dev/null \
        | awk -F '\t' -v node="$2" -v column="$3" 'NR > 1 && $1 == node { print $column }'
}

# Waits until the registry, as node $1 shows it, lists $2 nodes that are
# up.
nodes_up() {
    for _ in $(seq 1 300); do
        up=$("$BIN" --server "$(url "$1")" node list 2> /dev/null | awk 'NR > 1 && $4 == "yes"' | wc -l)
        [ "$up" = "$2" ] && return 0
        sleep 0.1
    done
    fail "node $1 does not see $2 nodes up: $("$BIN" --server "$(url "$1")" node list 2>&1)"
}

# Waits until a line of the metrics of node 1 matches $1 whole.
counts() {
    for _ in $(seq 1 100); do
        curl -s --max-time 5 "http://$METRICS/metrics" > "$DIR/page" || true
        grep -Eqx "$1" "$DIR/page" && return 0
        sleep 0.1
    done
    fail "node 1 does not count '$1': $(grep "^${1%%[ \\]*}" "$DIR/page")"
}

# Waits until every shard is open with nothing left to recover.
shards_open() {
    for _ in $(seq 1 600); do
        open=$("$BIN" --server "$(url "$1")" shard list 2> /dev/null | awk 'NR > 1 && $3 == "open" && $4 == "0"' | wc -l)
        [ "$open" = 4 ] && return 0
        sleep 0.1
    done
    fail "the shards did not open: $("$BIN" --server "$(url "$1")" shard list 2>&1)"
}

# Checks that every node serves $2 as the content of queue $1, without a
# gap.
served() {
    for n in 1 2 3; do
        OUT=$(client "$n" read "$1" --fail-on-gap)
        expect "$(joined "$OUT")" "$2" "queue $1 at node $n"
    done
}

join() {
    "$BIN" join --data "$DIR/n$1" --seed "$(url "$2")" --advertise "$(url "$1")" \
        --listen "127.0.0.1:$((BASE + $1))" --token-file "$DIR/token" 2> "$DIR/join$1.log"
}

echo "== one node creates the cluster"
"$BIN" init --data "$DIR/n1" --advertise "$(url 1)" --admin-key-out "$DIR/admin.nk" \
    --listen "127.0.0.1:$((BASE + 1))" --metrics-listen "$METRICS" --shards 4 --replication 3 \
    2> "$DIR/init.log" \
    || fail "init: $(cat "$DIR/init.log")"
export AUTOBUS_KEY="$DIR/admin.nk"
start 1
nodes_up 1 1

echo "== two nodes join with a token for two"
(umask 077 && : > "$DIR/token")
"$BIN" --server "$(url 1)" token create --ttl 10m --uses 2 > "$DIR/token" 2> "$DIR/token.err" \
    || fail "token create: $(cat "$DIR/token.err")"
# The second node joins and runs in one step, as a container would.
"$BIN" join --data "$DIR/n2" --seed "$(url 1)" --advertise "$(url 2)" \
    --listen "127.0.0.1:$((BASE + 2))" --metrics-listen "127.0.0.1:$((BASE + 11))" \
    --token-file "$DIR/token" --run >> "$DIR/run2.log" 2>&1 &
pid=$!
PIDS="$PIDS $pid"
echo "$pid" > "$DIR/pid2"
served=""
for _ in $(seq 1 300); do
    if grep -q "listening on" "$DIR/run2.log" \
        && "$BIN" --server "$(url 2)" info > /dev/null 2>&1; then
        served=yes
        break
    fi
    kill -0 "$pid" 2>/dev/null || fail "the join of node 2 ended"
    sleep 0.1
done
[ -n "$served" ] || fail "node 2 joined and does not serve"
grep -q "joined cluster" "$DIR/run2.log" || fail "node 2 did not say that it joined"
grep -q "metrics on http://127.0.0.1:$((BASE + 11))/metrics" "$DIR/run2.log" \
    || fail "node 2 did not say where its metrics are"
grep -q "\"metrics_listen\": *\"127.0.0.1:$((BASE + 11))\"" "$DIR/n2/node.json" \
    || fail "node 2 does not keep where its metrics are: $(cat "$DIR/n2/node.json")"
nodes_up 1 2
# A node that does not answer at the address it advertises is not
# admitted, and takes no use of the token.
if "$BIN" join --data "$DIR/n4" --seed "$(url 1)" --advertise "$(url 9)" \
    --listen "127.0.0.1:$((BASE + 4))" --token-file "$DIR/token" 2> "$DIR/join4.log"; then
    fail "a node was admitted at an address it does not answer at"
fi
grep -q "did not reach this node" "$DIR/join4.log" \
    || fail "the unreachable join was refused for another reason: $(cat "$DIR/join4.log")"
# The third joins through the second, which has no vote. Its first
# attempt is cut short after it was admitted: the node file is the last
# thing a join writes, so without it the directory is an unfinished join.
join 3 2 || fail "join of node 3: $(cat "$DIR/join3.log")"
FIRST=$(sed -n 's/.*"node_id": *\([0-9]*\).*/\1/p' "$DIR/n3/node.json")
[ -n "$FIRST" ] || fail "the node file of node 3 names no node"
rm "$DIR/n3/node.json"
# The key says which cluster the directory was being joined to, and was
# published whole under its final name.
head -1 "$DIR/n3/node.key" | grep -q "made to join cluster $(cut -d. -f1 "$DIR/token")" \
    || fail "the node key does not say what it was made for: $(head -1 "$DIR/n3/node.key")"
[ ! -e "$DIR/n3/node.key.tmp" ] || fail "a staged node key was left behind"
expect "$(stat -c %a "$DIR/n3/node.key")" 600 "node key mode"
cp "$DIR/n3/node.key" "$DIR/key3"
BEFORE=$(tree 3)
# A token of another cluster does not finish this join, and takes
# nothing of it away.
(umask 077 && sed "s/^[0-9a-f]*\./$(printf '%032d' 0)./" "$DIR/token" > "$DIR/other-token")
if "$BIN" join --data "$DIR/n3" --seed "$(url 2)" --advertise "$(url 3)" \
    --listen "127.0.0.1:$((BASE + 3))" --token-file "$DIR/other-token" 2> "$DIR/join3.log"; then
    fail "a token of another cluster finished the join"
fi
grep -q "unfinished join of cluster" "$DIR/join3.log" \
    || fail "the other cluster's token was refused for another reason: $(cat "$DIR/join3.log")"
expect "$(tree 3)" "$BEFORE" "the directory of the unfinished join after a refused one"
# Nor does the same node under another address: the registry holds the
# one it was admitted under, and the other nodes dial that.
if "$BIN" join --data "$DIR/n3" --seed "$(url 2)" --advertise "$(url 8)" \
    --listen "127.0.0.1:$((BASE + 3))" --token-file "$DIR/token" 2> "$DIR/join3.log"; then
    fail "a join was finished under another address than it was admitted under"
fi
grep -q "was admitted before as $(url 3)" "$DIR/join3.log" \
    || fail "the moved join was refused for another reason: $(cat "$DIR/join3.log")"
join 3 2 || fail "second join of node 3: $(cat "$DIR/join3.log")"
AGAIN=$(sed -n 's/.*"node_id": *\([0-9]*\).*/\1/p' "$DIR/n3/node.json")
expect "$AGAIN" "$FIRST" "the identity a finished join was given"
cmp -s "$DIR/n3/node.key" "$DIR/key3" || fail "the finished join changed the node key"
start 3
nodes_up 1 3
# Both uses are spent, and the second join of node 3 took none: a fourth
# node is refused.
if "$BIN" join --data "$DIR/n4" --seed "$(url 1)" --advertise "$(url 4)" \
    --listen "127.0.0.1:$((BASE + 4))" --token-file "$DIR/token" 2> "$DIR/join4.log"; then
    fail "a token for two admitted a third node"
fi
grep -q "used up" "$DIR/join4.log" || fail "the fourth join was refused for another reason: $(cat "$DIR/join4.log")"
"$BIN" join --data "$DIR/n2" --seed "$(url 1)" --advertise "$(url 2)" \
    --token-file "$DIR/token" 2> /dev/null && fail "join accepted the directory of a node"

echo "== publish through any node, read from every node"
shards_open 1
for n in 1 2 3; do
    OUT=$(client "$n" pub orders "one-$n")
    OUT=$(client "$n" pub invoices "bill-$n")
done
served orders "one-1 one-2 one-3 "
served invoices "bill-1 bill-2 bill-3 "

echo "== the two become voters"
OUT=$(client 1 node promote 2 3)
for _ in $(seq 1 300); do
    VOTERS=$("$BIN" --server "$(url 3)" info 2> /dev/null | awk '$1 == "voter_replicas:" { print $2 }')
    [ "$VOTERS" = "1,2,3" ] && break
    sleep 0.1
done
expect "$VOTERS" "1,2,3" "the voters as node 3 sees them"
counts 'autobus_registry_voters_heard 3'
counts 'autobus_registry_nodes\{state="active"\} 3'
counts 'autobus_registry_nodes_down 0'
counts 'autobus_peer_connections\{class="control"\} [1-9][0-9]*'

echo "== a graceful restart of the first node"
stop 1 TERM 0
# Two of three voters decide, and what was stored is still served. Three
# replicas need three nodes, so nothing new is taken meanwhile.
OUT=$(client 2 read orders --fail-on-gap)
expect "$(joined "$OUT")" "one-1 one-2 one-3 " "a read while a node is away"
code=0
"$BIN" --server "$(url 2)" pub orders refused --retry-timeout 1s > /dev/null 2>&1 || code=$?
expect "$code" 3 "exit code of a publish while a node is away"
start 1
shards_open 2
for n in 1 2 3; do
    OUT=$(client "$n" pub orders "two-$n")
done
served orders "one-1 one-2 one-3 two-1 two-2 two-3 "

echo "== a node is killed and comes back"
before=$(wc -l < "$DIR/run1.log")
stop 3 KILL 137
# The registry takes the node for up until it boots again. Whoever runs
# the other nodes is told by them that it cannot be reached.
says 1 "$before" "link to node 3: "
counts 'autobus_peer_dial_failures_total\{class="control"\} [1-9][0-9]*'
start 3
# Until what it held is recovered, records are held back. A read that ends in
# front of them does not end as if it had printed everything.
short=0
for _ in $(seq 1 20); do
    code=0
    OUT=$("$BIN" --server "$(url 1)" read orders 2> "$DIR/short.log") || code=$?
    case "$code" in
        0) expect "$(joined "$OUT")" "one-1 one-2 one-3 two-1 two-2 two-3 " "a read that ends with 0" ;;
        3) short=$((short + 1)) ;;
        *) fail "a read during a recovery: exit $code: $(cat "$DIR/short.log")" ;;
    esac
done
echo "   $short of 20 reads said that there can be more"
says 1 "$before" "linked with node 3 again"
shards_open 1
# Every record was acknowledged by three nodes and two of them never
# stopped, so nothing is lost and no gap is reported.
served orders "one-1 one-2 one-3 two-1 two-2 two-3 "
served invoices "bill-1 bill-2 bill-3 "
for n in 1 2 3; do
    OUT=$(client "$n" pub orders "three-$n")
done
served orders "one-1 one-2 one-3 two-1 two-2 two-3 three-1 three-2 three-3 "

echo "== a node that falls silent is counted down, and up again when it answers"
# The process stands still: it holds its connections and says nothing.
# The voters stop hearing it, and when the node timeout has passed the
# registry has it down, without anybody having said so.
BOOT=$(row 1 3 9)
case "$BOOT" in
    '' | *[!0-9]*) fail "node 1 lists no boot for node 3: '$BOOT'" ;;
esac
kill -STOP "$(cat "$DIR/pid3")"
# It is the third that is down, within twice the node timeout by the
# clock, and no sooner than most of one: a heartbeat that is late is no
# silence.
since=$(date +%s%N)
for _ in $(seq 1 100); do
    [ "$(row 1 3 4)" = no ] && break
    sleep 0.1
done
took=$((($(date +%s%N) - since) / 1000000))
expect "$(row 1 3 4)" no "node 3 as the registry has it while it stands still"
[ "$took" -le 10000 ] || fail "node 3 was counted down only after $took ms"
[ "$took" -ge 3000 ] || fail "node 3 was counted down after $took ms"
expect "$(row 1 1 4)$(row 1 2 4)" yesyes "the two that answer, meanwhile"
counts 'autobus_registry_nodes_down 1'
counts 'autobus_registry_voters_heard 2'
# It goes on under the same boot, and is up again once it is heard.
kill -CONT "$(cat "$DIR/pid3")"
nodes_up 1 3
expect "$(row 1 3 9)" "$BOOT" "the boot of node 3 after it went on"
counts 'autobus_registry_nodes_down 0'
counts 'autobus_registry_voters_heard 3'
shards_open 1
served orders "one-1 one-2 one-3 two-1 two-2 two-3 three-1 three-2 three-3 "

echo "== a node that loses the majority turns clients away"
expect "$(http 1 ready)" 200 "readiness of a node in contact"
# Asked to, a node names each link as it comes up.
grep -q "control link to node 1 is up" "$DIR/run3.log" || fail "node 3 did not name its links"
before=$(wc -l < "$DIR/run1.log")
stop 2 KILL 137
stop 3 KILL 137
# One voter of three is left. For as long as its last proof of contact
# holds it still answers, then it admits no client: what it would say may
# be old. It keeps running, and stays reachable for the other nodes.
for _ in $(seq 1 150); do
    [ "$(http 1 ready)" = 503 ] && break
    sleep 0.1
done
expect "$(http 1 ready)" 503 "readiness of a node without a majority"
expect "$(http 1 health)" 200 "health of a node without a majority"
says 1 "$before" "not ready: clients are turned away"
# The command would go on to the other nodes it was told of, which are
# dead: whatever it reports last, it is served nothing.
if "$BIN" --server "$(url 1)" read orders --timeout 1s > /dev/null 2>&1; then
    fail "a node without a majority served a client"
fi
kill -0 "$(cat "$DIR/pid1")" 2>/dev/null || fail "the lone node did not keep running"
# The others return, and everything is served again.
start 2
start 3
shards_open 1
expect "$(http 1 ready)" 200 "readiness once the majority is back"
says 1 "$before" "ready: clients are admitted"
served orders "one-1 one-2 one-3 two-1 two-2 two-3 three-1 three-2 three-3 "

echo "== stop"
stop 3 TERM 0
stop 2 TERM 0
stop 1 TERM 0
# A node says that it was asked to stop, and that it has. The last one
# to go also says that it leaves no majority behind.
for n in 1 2 3; do
    tail -3 "$DIR/run$n.old" | grep -qx "autobus: stopping" \
        && [ "$(tail -1 "$DIR/run$n.old")" = "autobus: stopped" ] \
        || fail "node $n did not say how it ended: $(tail -3 "$DIR/run$n.old")"
done
tail -3 "$DIR/run1.old" | grep -q "has no majority of its voters" \
    || fail "the last voter to stop did not say what that means"
echo "e2e: ok"
