#!/bin/sh
# Builds the program as it is released, for the processor of this machine, and
# packs it: target/dist/autobus-linux-<processor>.tar.gz has the program and the
# license. What a debugger needs is in an archive of its own beside it.
#
# It is linked statically against musl, so it runs on any Linux. That needs
# musl-gcc and the target of the toolchain:
#   rustup target add "$(uname -m)-unknown-linux-musl"
set -eu

cd "$(dirname "$0")/.."
ARCH=$(uname -m)
TARGET=$ARCH-unknown-linux-musl
NAME=autobus-linux-$ARCH
DIST=$PWD/target/dist
WORK=$DIST/$NAME

cargo build --release --locked -p autobus --target "$TARGET"

rm -rf "$WORK"
mkdir -p "$WORK"
cp "target/$TARGET/release/autobus" LICENSE "$WORK"
(
    cd "$WORK"
    objcopy --only-keep-debug autobus autobus.debug
    strip autobus
    objcopy --add-gnu-debuglink=autobus.debug autobus
    # A program that looks for the libraries of the system would run here and
    # fail elsewhere.
    if readelf -l autobus | grep -q INTERP; then
        echo "package: the program is not linked statically" >&2
        exit 1
    fi
    tar -czf "$DIST/$NAME-debug.tar.gz" --owner=0 --group=0 autobus.debug
    tar -czf "$DIST/$NAME.tar.gz" --owner=0 --group=0 autobus LICENSE
)
"$WORK/autobus" --version
ls -l "$DIST"/*.tar.gz
