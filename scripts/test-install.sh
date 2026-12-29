#!/bin/sh
# Checks install.sh against releases on this machine: a first install, an
# update while the old program runs, one release by its number, and everything
# that has to leave what is there as it is.
#
#   scripts/test-install.sh <archive>
#
# The archive is what scripts/package.sh makes for this machine. Needs python3,
# to serve the releases. INSTALL_SH is the shell to run it with, otherwise sh.
set -eu

cd "$(dirname "$0")/.."
ARCHIVE=${1:?names no archive}
RUN=${INSTALL_SH:-sh}
SYSTEM=$(uname -s)
NAME=$(basename "$ARCHIVE")
DIR=$(mktemp -d)
NODE=""
PORT=${AUTOBUS_E2E_PORT:-17950}
PIDS=""

cleanup() {
    for pid in $PIDS; do
        kill "$pid" 2> /dev/null || true
    done
    wait 2> /dev/null || true
    rm -rf "$DIR"
    [ -z "$NODE" ] || rm -rf "$NODE"
}
trap cleanup EXIT

fail() {
    echo "test-install: FAILED: $1" >&2
    sed 's/^/    /' "$DIR/out" >&2 || true
    exit 1
}

checksum() {
    if command -v sha256sum > /dev/null 2>&1; then
        sha256sum "$1" | cut -d ' ' -f 1
    elif command -v shasum > /dev/null 2>&1; then
        shasum -a 256 "$1" | cut -d ' ' -f 1
    elif command -v sha256 > /dev/null 2>&1; then
        sha256 -q "$1"
    else
        fail "needs sha256sum, shasum, or sha256"
    fi
}

# Puts the archive $2 up as the release $1.
release() {
    mkdir -p "$DIR/www/download/$1"
    cp "$2" "$DIR/www/download/$1/$NAME"
    printf '%s  %s\n' "$(checksum "$DIR/www/download/$1/$NAME")" "$NAME" > "$DIR/www/download/$1/SHA256SUMS"
}

# Installs into $DIR/home, with the variables that are named, and prints the
# exit code.
install_with() {
    code=0
    set -- "$@" "$RUN"
    env -u AUTOBUS_VERSION -u AUTOBUS_INSTALL_DIR HOME="$DIR/home" \
        AUTOBUS_RELEASES_URL="http://127.0.0.1:$PORT" \
        "$@" install.sh > "$DIR/out" 2>&1 || code=$?
    echo "$code"
}

expect() {
    [ "$1" = "$2" ] || fail "$3: expected '$2', got '$1'"
}

says() {
    grep -q -- "$1" "$DIR/out" || fail "it does not say '$1'"
}

PROGRAM=$DIR/home/.local/bin/autobus
is_installed() {
    cmp -s "$1" "$PROGRAM" || fail "$2"
    expect "$(find "$DIR/home/.local/bin" -type f | wc -l | tr -d ' ')" 1 "files in the folder"
}

mkdir -p "$DIR/home" "$DIR/first" "$DIR/second"
tar -xzf "$ARCHIVE" -C "$DIR/first"
# Another program that does the same, to tell the two apart.
cp "$DIR/first/autobus" "$DIR/first/LICENSE" "$DIR/second"
if [ "$SYSTEM" = Darwin ]; then
    # Appending trailing bytes invalidates Mach-O arm64 ad-hoc codesign.
    codesign -f -s - -i autobus-test-v1.1.0 "$DIR/second/autobus" 2> /dev/null
    if cmp -s "$DIR/first/autobus" "$DIR/second/autobus"; then
        fail "second binary matches first after codesign"
    fi
else
    echo "another" >> "$DIR/second/autobus"
fi
COPYFILE_DISABLE=1 tar -czf "$DIR/second.tar.gz" -C "$DIR/second" autobus LICENSE
release v1.0.0 "$ARCHIVE"
release v1.1.0 "$DIR/second.tar.gz"
mkdir -p "$DIR/www/latest"
ln -s ../download/v1.0.0 "$DIR/www/latest/download"
python3 -m http.server "$PORT" --bind 127.0.0.1 --directory "$DIR/www" > "$DIR/http.log" 2>&1 &
PIDS=$!
tries=0
until python3 -c "import socket; socket.create_connection(('127.0.0.1', $PORT), 1)" 2> /dev/null; do
    tries=$((tries + 1))
    [ "$tries" -lt 50 ] || fail "nothing listens on port $PORT"
    sleep 0.1
done

echo "== a first install"
expect "$(install_with)" 0 "the first install"
is_installed "$DIR/first/autobus" "not the program of the newest release"
says "is not in PATH"
expect "$(install_with PATH="$DIR/home/.local/bin:$PATH")" 0 "a second one with the folder in PATH"
if grep -q "is not in PATH" "$DIR/out"; then
    fail "it misses the folder that is in PATH"
fi

if [ "$SYSTEM" = Linux ]; then
    echo "== an update while the old program runs"
    # A node refuses a folder on tmpfs, so not where the rest is.
    mkdir -p target
    NODE=$(mktemp -d "$PWD/target/install.XXXXXX")
    "$PROGRAM" init --run --data "$NODE/data" --replication 1 --listen "127.0.0.1:$((PORT + 1))" \
        --advertise "ws://127.0.0.1:$((PORT + 1))" --admin-key-out "$NODE/admin.nk" > "$NODE/log" 2>&1 &
    PIDS="$PIDS $!"
    OLD=$!
    publishes() {
        "$PROGRAM" --server "ws://127.0.0.1:$((PORT + 1))" --key "$NODE/admin.nk" pub orders "$1" > "$DIR/out" 2>&1
    }
    tries=0
    until [ -f "$NODE/admin.nk" ] && publishes before; do
        tries=$((tries + 1))
        [ "$tries" -lt 50 ] || fail "the node does not serve: $(cat "$NODE/log")"
        sleep 0.2
    done
    rm "$DIR/www/latest/download"
    ln -s ../download/v1.1.0 "$DIR/www/latest/download"
    expect "$(install_with)" 0 "the update"
    is_installed "$DIR/second/autobus" "not the program of the update"
    kill -0 "$OLD" 2> /dev/null || fail "the node ended with the update"
    publishes after || fail "the node does not serve after the update"
else
    echo "== an update"
    rm "$DIR/www/latest/download"
    ln -s ../download/v1.1.0 "$DIR/www/latest/download"
    expect "$(install_with)" 0 "the update"
    is_installed "$DIR/second/autobus" "not the program of the update"
    code=0
    "$PROGRAM" init > "$DIR/out" 2>&1 || code=$?
    expect "$code" 2 "init on non-Linux"
    says "only supported on Linux"
fi

echo "== one release by its number"
expect "$(install_with AUTOBUS_VERSION=v1.0.0)" 0 "an older release"
is_installed "$DIR/first/autobus" "not the program of the older release"
expect "$(install_with AUTOBUS_INSTALL_DIR="$DIR/my programs")" 0 "another folder"
cmp -s "$DIR/second/autobus" "$DIR/my programs/autobus" || fail "nothing in the other folder"

echo "== whatever is wrong leaves the old program"
expect "$(install_with AUTOBUS_VERSION=v9.9.9)" 1 "a release that is not there"
says "cannot download"
cp "$DIR/second.tar.gz" "$DIR/www/download/v1.0.0/$NAME"
expect "$(install_with AUTOBUS_VERSION=v1.0.0)" 1 "a wrong checksum"
says "Nothing was installed"
echo "" > "$DIR/www/download/v1.0.0/SHA256SUMS"
expect "$(install_with AUTOBUS_VERSION=v1.0.0)" 1 "no checksum"
says "has no checksum"
mkdir -p "$DIR/broken"
printf '#!/bin/sh\nexit 1\n' > "$DIR/broken/autobus"
chmod +x "$DIR/broken/autobus"
COPYFILE_DISABLE=1 tar -czf "$DIR/broken.tar.gz" -C "$DIR/broken" autobus
release v1.2.0 "$DIR/broken.tar.gz"
expect "$(install_with AUTOBUS_VERSION=v1.2.0)" 1 "a program that does not run"
says "does not run"
is_installed "$DIR/first/autobus" "the old program is gone"

echo "== a machine that has no program"
mkdir -p "$DIR/other"
for other in "OpenBSD amd64" "Darwin x86_64" "Linux riscv64" "FreeBSD riscv64"; do
    cat > "$DIR/other/uname" << END
#!/bin/sh
[ "\$1" = -s ] && echo ${other% *} || echo ${other#* }
END
    chmod +x "$DIR/other/uname"
    expect "$(install_with PATH="$DIR/other:$PATH")" 1 "$other"
    says "there is no program for"
done
is_installed "$DIR/first/autobus" "the old program is gone"

echo "test-install: ok"
