#!/bin/sh
# Builds the program as it is released, for this operating system and
# processor (or an explicit Rust target triple argument), and packs it:
# target/dist/autobus-<os>-<processor>.tar.gz has the program, LICENSE and NOTICE.
# What a debugger needs goes into an archive of its own beside it when the
# platform tools are available.
#
# Linux builds the full node and CLI binary linked statically against musl,
# which needs musl-gcc and the target of the toolchain:
#   rustup target add "$(uname -m)-unknown-linux-musl"
#
# macOS and FreeBSD build the client and cluster admin CLI binary.
# Set AUTOBUS_BUILD_STD=1 when cross-compiling a Tier 3 target with rust-src.
set -eu

cd "$(dirname "$0")/.."
SYSTEM=$(uname -s)
MACHINE=$(uname -m)

case "$SYSTEM" in
    Linux) HOST_OS=linux ;;
    Darwin) HOST_OS=macos ;;
    FreeBSD) HOST_OS=freebsd ;;
    *) HOST_OS=unknown ;;
esac

case "$MACHINE" in
    x86_64 | amd64) HOST_ARCH=x86_64 ;;
    aarch64 | arm64) HOST_ARCH=aarch64 ;;
    *) HOST_ARCH=unknown ;;
esac

if [ "${1:-}" != "" ]; then
    TARGET=$1
    case "$TARGET" in
        x86_64-unknown-linux-musl)
            OS=linux
            ARCH=x86_64
            ;;
        aarch64-unknown-linux-musl)
            OS=linux
            ARCH=aarch64
            ;;
        aarch64-apple-darwin)
            OS=macos
            ARCH=aarch64
            ;;
        x86_64-apple-darwin)
            OS=macos
            ARCH=x86_64
            ;;
        x86_64-unknown-freebsd)
            OS=freebsd
            ARCH=x86_64
            ;;
        aarch64-unknown-freebsd)
            OS=freebsd
            ARCH=aarch64
            ;;
        *)
            echo "package: unsupported target: $TARGET" >&2
            exit 1
            ;;
    esac
else
    case "$HOST_OS" in
        linux)
            OS=linux
            ARCH=$HOST_ARCH
            if [ "$ARCH" = unknown ]; then
                echo "package: unsupported Linux processor: $MACHINE" >&2
                exit 1
            fi
            TARGET=$ARCH-unknown-linux-musl
            ;;
        macos)
            OS=macos
            ARCH=$HOST_ARCH
            if [ "$ARCH" = unknown ]; then
                echo "package: unsupported macOS processor: $MACHINE" >&2
                exit 1
            fi
            TARGET=$ARCH-apple-darwin
            ;;
        freebsd)
            OS=freebsd
            ARCH=$HOST_ARCH
            if [ "$ARCH" = unknown ]; then
                echo "package: unsupported FreeBSD processor: $MACHINE" >&2
                exit 1
            fi
            TARGET=$ARCH-unknown-freebsd
            ;;
        *)
            echo "package: unsupported operating system: $SYSTEM" >&2
            exit 1
            ;;
    esac
fi

pack_tar() {
    out=$1
    shift
    if [ "$HOST_OS" = linux ]; then
        tar -czf "$out" --owner=0 --group=0 "$@"
    else
        COPYFILE_DISABLE=1 tar -czf "$out" --uid 0 --gid 0 --uname "" --gname "" "$@"
    fi
}

NAME=autobus-$OS-$ARCH
DIST=$PWD/target/dist
WORK=$DIST/$NAME

if [ "${AUTOBUS_BUILD_STD:-0}" = 1 ]; then
    RUSTC_BOOTSTRAP=1 cargo build --release --locked -p autobus --target "$TARGET" -Z build-std=std,panic_unwind
else
    cargo build --release --locked -p autobus --target "$TARGET"
fi

rm -rf "$WORK"
rm -f "$DIST/$NAME.tar.gz" "$DIST/$NAME-debug.tar.gz"
mkdir -p "$WORK"
cp "target/$TARGET/release/autobus" LICENSE NOTICE "$WORK"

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
            pack_tar "$DIST/$NAME-debug.tar.gz" autobus.debug
            pack_tar "$DIST/$NAME.tar.gz" autobus LICENSE NOTICE
        )
        ;;
    macos)
        (
            cd "$WORK"
            if command -v dsymutil > /dev/null 2>&1; then
                dsymutil autobus -o autobus.dSYM
                pack_tar "$DIST/$NAME-debug.tar.gz" autobus.dSYM
            fi
            strip -x autobus
            # Apple Silicon requires a valid signature after stripping.
            codesign -f -s - autobus
            pack_tar "$DIST/$NAME.tar.gz" autobus LICENSE NOTICE
        )
        ;;
    freebsd)
        (
            cd "$WORK"
            # Prefer llvm-objcopy/llvm-strip when cross-packaging on non-FreeBSD hosts.
            if [ "$HOST_OS" != freebsd ] && command -v llvm-objcopy > /dev/null 2>&1; then
                OBJCOPY=llvm-objcopy
                STRIP=llvm-strip
            else
                OBJCOPY=objcopy
                STRIP=strip
            fi
            if command -v "$OBJCOPY" > /dev/null 2>&1 && command -v "$STRIP" > /dev/null 2>&1; then
                "$OBJCOPY" --only-keep-debug autobus autobus.debug
                "$STRIP" autobus
                "$OBJCOPY" --add-gnu-debuglink=autobus.debug autobus
                pack_tar "$DIST/$NAME-debug.tar.gz" autobus.debug
            elif command -v "$STRIP" > /dev/null 2>&1; then
                "$STRIP" autobus
            fi
            pack_tar "$DIST/$NAME.tar.gz" autobus LICENSE NOTICE
        )
        ;;
esac

if [ "$HOST_OS" = "$OS" ] && [ "$HOST_ARCH" = "$ARCH" ]; then
    "$WORK/autobus" --version
elif command -v file > /dev/null 2>&1; then
    file "$WORK/autobus"
fi
ls -l "$DIST"/*.tar.gz
