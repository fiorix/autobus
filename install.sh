#!/bin/sh
# Installs autobus, or brings it up to date:
#
#   curl -fsSL https://raw.githubusercontent.com/fiorix/autobus/main/install.sh | sh
#
# It downloads the program of the newest release for this machine, compares it
# with the checksum of the release, and puts it into ~/.local/bin. A node that
# is running goes on with the program that it has until it is started again.
#
#   AUTOBUS_VERSION       a release, such as v0.1.0, otherwise the newest
#   AUTOBUS_INSTALL_DIR   where to put the program, otherwise ~/.local/bin
#   AUTOBUS_RELEASES_URL  where the releases are, otherwise at GitHub
set -eu

say() {
    echo "autobus install: $*" >&2
}

fail() {
    say "$*"
    exit 1
}

has() {
    command -v "$1" > /dev/null 2>&1
}

download() {
    if has curl; then
        curl -fsSL --retry 3 -o "$2" "$1"
    elif has wget; then
        wget -q -O "$2" "$1"
    else
        fail "needs curl or wget"
    fi || fail "cannot download $1"
}

checksum() {
    if has sha256sum; then
        sha256sum "$1"
    elif has shasum; then
        shasum -a 256 "$1"
    else
        fail "needs sha256sum or shasum to check the download"
    fi | cut -d ' ' -f 1
}

main() {
    system=$(uname -s)
    [ "$system" = Linux ] || fail "there is no program for $system. Autobus runs on Linux. Any system can publish and read with a NATS client: https://github.com/fiorix/autobus/blob/main/guide.md"
    case "$(uname -m)" in
        x86_64 | amd64) processor=x86_64 ;;
        aarch64 | arm64) processor=aarch64 ;;
        *) fail "there is no program for the processor $(uname -m), only for x86_64 and aarch64" ;;
    esac
    has tar || fail "needs tar"

    releases=${AUTOBUS_RELEASES_URL:-https://github.com/fiorix/autobus/releases}
    version=${AUTOBUS_VERSION:-latest}
    if [ "$version" = latest ]; then
        from=$releases/latest/download
    else
        from=$releases/download/$version
    fi
    if [ -n "${AUTOBUS_INSTALL_DIR:-}" ]; then
        dir=$AUTOBUS_INSTALL_DIR
    else
        dir=${HOME:?is not set, so name a folder in AUTOBUS_INSTALL_DIR}/.local/bin
    fi

    work=$(mktemp -d)
    new=""
    trap 'rm -rf "$work"; [ -z "$new" ] || rm -f "$new"' EXIT
    trap 'exit 1' HUP INT TERM

    archive=autobus-linux-$processor.tar.gz
    download "$from/$archive" "$work/$archive"
    download "$from/SHA256SUMS" "$work/SHA256SUMS"
    wanted=$(awk -v name="$archive" '$2 == name { print $1 }' "$work/SHA256SUMS")
    [ -n "$wanted" ] || fail "the release has no checksum for $archive"
    found=$(checksum "$work/$archive")
    [ "$found" = "$wanted" ] || fail "the checksum of $archive is $found and should be $wanted. Nothing was installed"
    tar -xzf "$work/$archive" -C "$work" autobus || fail "cannot unpack $archive"

    # First beside its place and then there in one step, so that nobody ever
    # starts half a program.
    mkdir -p "$dir" || fail "cannot create $dir"
    new=$dir/.autobus.new.$$
    cp "$work/autobus" "$new" || fail "cannot write to $dir"
    chmod 755 "$new"
    is=$("$new" --version) || fail "the program does not run on this machine. Nothing was installed"
    mv -f "$new" "$dir/autobus" || fail "cannot write to $dir"
    new=""
    say "installed $is as $dir/autobus"

    case ":${PATH:-}:" in
        *":$dir:"*) ;;
        *) say "$dir is not in PATH. Add this to the profile of your shell: export PATH=\"$dir:\$PATH\"" ;;
    esac
}

# At the very end, so that nothing runs if the download of this file breaks off.
main
