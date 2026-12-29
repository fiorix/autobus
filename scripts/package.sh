#!/bin/sh
# Builds the program as it is released, for this operating system and
# processor, and packs it: target/dist/autobus-<os>-<processor>.tar.gz has the
# program and the license. What a debugger needs goes into an archive of its
# own beside it when the platform tools are available.
#
# Linux builds the full node and CLI binary linked statically against musl,
# which needs musl-gcc and the target of the toolchain:
#   rustup target add "$(uname -m)-unknown-linux-musl"
#
# macOS and FreeBSD build the client and cluster admin CLI binary.
set -eu

cd "$(dirname "$0")/.."
SYSTEM=$(uname -s)
MACHINE=$(uname -m)

case "$SYSTEM" in
    Linux)
        OS=linux
        case "$MACHINE" in
            x86_64 | amd64) ARCH=x86_64 ;;
            aarch64 | arm64) ARCH=aarch64 ;;
            *)
                echo "package: unsupported Linux processor: $MACHINE" >&2
                exit 1
                ;;
        esac
        TARGET=$ARCH-unknown-linux-musl
        ;;
    Darwin)
        OS=macos
        case "$MACHINE" in
            aarch64 | arm64) ARCH=aarch64 ;;
            x86_64) ARCH=x86_64 ;;
            *)
                echo "package: unsupported macOS processor: $MACHINE" >&2
                exit 1
                ;;
        esac
        TARGET=$ARCH-apple-darwin
        ;;
    FreeBSD)
        OS=freebsd
        case "$MACHINE" in
            x86_64 | amd64) ARCH=x86_64 ;;
            aarch64 | arm64) ARCH=aarch64 ;;
            *)
                echo "package: unsupported FreeBSD processor: $MACHINE" >&2
                exit 1
                ;;
        esac
        TARGET=$ARCH-unknown-freebsd
        ;;
    *)
        echo "package: unsupported operating system: $SYSTEM" >&2
        exit 1
        ;;
esac

NAME=autobus-$OS-$ARCH
DIST=$PWD/target/dist
WORK=$DIST/$NAME

cargo build --release --locked -p autobus --target "$TARGET"

rm -rf "$WORK"
rm -f "$DIST/$NAME.tar.gz" "$DIST/$NAME-debug.tar.gz"
mkdir -p "$WORK"
cp "target/$TARGET/release/autobus" LICENSE "$WORK"

case "$OS" in
    linux)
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
        ;;
    macos)
        (
            cd "$WORK"
            if command -v dsymutil > /dev/null 2>&1; then
                dsymutil autobus -o autobus.dSYM
                COPYFILE_DISABLE=1 tar -czf "$DIST/$NAME-debug.tar.gz" --uid 0 --gid 0 --uname "" --gname "" autobus.dSYM
            fi
            strip -x autobus
            # Apple Silicon requires a valid signature after stripping.
            codesign -f -s - autobus
            COPYFILE_DISABLE=1 tar -czf "$DIST/$NAME.tar.gz" --uid 0 --gid 0 --uname "" --gname "" autobus LICENSE
        )
        ;;
    freebsd)
        (
            cd "$WORK"
            if command -v objcopy > /dev/null 2>&1; then
                objcopy --only-keep-debug autobus autobus.debug
                strip autobus
                objcopy --add-gnu-debuglink=autobus.debug autobus
                tar -czf "$DIST/$NAME-debug.tar.gz" --uid 0 --gid 0 --uname "" --gname "" autobus.debug
            elif command -v strip > /dev/null 2>&1; then
                strip autobus
            fi
            tar -czf "$DIST/$NAME.tar.gz" --uid 0 --gid 0 --uname "" --gname "" autobus LICENSE
        )
        ;;
esac

"$WORK/autobus" --version
ls -l "$DIST"/*.tar.gz
