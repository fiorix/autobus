#!/bin/sh
# Runs the end-to-end scripts that are named, or all of them, one after the
# other: scripts/e2e-all.sh [single-node] [foreign-js] [foreign-go] ...
#
# A script that finds a tool missing says so and ends well. Whoever runs all of
# them wants to know that everything was checked, so here that is a failure.
#
#   AUTOBUS_BIN  the program to check, otherwise cargo builds it
#
# What each of them prints is in target/e2e-logs.
set -eu

cd "$(dirname "$0")/.."
LOGS=$PWD/target/e2e-logs
mkdir -p "$LOGS"
if [ -n "${AUTOBUS_BIN:-}" ]; then
    [ -x "$AUTOBUS_BIN" ] || {
        echo "e2e-all: AUTOBUS_BIN ($AUTOBUS_BIN) is not a program" >&2
        exit 2
    }
    AUTOBUS_BIN=$(cd "$(dirname "$AUTOBUS_BIN")" && pwd)/$(basename "$AUTOBUS_BIN")
    AUTOBUS_OLD=${AUTOBUS_OLD:-$AUTOBUS_BIN}
    export AUTOBUS_BIN AUTOBUS_OLD
fi
if [ "$#" -eq 0 ]; then
    set -- single-node three-nodes four-nodes tls dials operator retention \
        recovery copy damage upgrade foreign-js foreign-go
fi

failed=""
for name in "$@"; do
    log=$LOGS/$name.log
    began=$(date +%s)
    code=0
    case "$name" in
        foreign-*)
            AUTOBUS_FOREIGN_LANG=${name#foreign-} sh scripts/e2e-foreign.sh > "$log" 2>&1 || code=$?
            ;;
        *)
            sh "scripts/e2e-$name.sh" > "$log" 2>&1 || code=$?
            ;;
    esac
    took=$(($(date +%s) - began))
    # The last line of a script that has checked everything.
    said=$(tail -n 1 "$log")
    case "$code $said" in
        "0 e2e"*": ok"*)
            echo "ok      $name (${took} s)"
            continue
            ;;
    esac
    echo "FAILED  $name (${took} s, exit $code), the end of $log:"
    {
        grep ': FAILED: ' "$log" || true
        tail -n 60 "$log"
    } | sed 's/^/    /'
    failed="$failed $name"
done
[ -z "$failed" ] || {
    echo "e2e-all: failed:$failed" >&2
    exit 1
}
echo "e2e-all: ok"
