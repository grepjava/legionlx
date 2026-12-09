#!/usr/bin/env bash
# Build a Linux release tarball (legion-<version>-linux-<arch>.tar.xz) and SHA256SUMS.
#
# Usage:
#   packaging/linux/release.sh [--bin PATH] [--out DIR] [--arch amd64|arm64]
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
OUT="$ROOT/dist"
BIN=""
ARCH=""

while [ $# -gt 0 ]; do
    case "$1" in
        --bin) BIN="$2"; shift 2 ;;
        --out) OUT="$2"; shift 2 ;;
        --arch) ARCH="$2"; shift 2 ;;
        -h|--help)
            sed -n '2,6p' "$0"
            exit 0
            ;;
        *)
            echo "unknown option: $1" >&2
            exit 2
            ;;
    esac
done

if [ -z "$ARCH" ]; then
    case "$(uname -m)" in
        x86_64) ARCH="amd64" ;;
        aarch64|arm64) ARCH="arm64" ;;
        *) ARCH="$(uname -m)" ;;
    esac
fi

VERSION="$(awk -F'"' '/^version *= *"/ { print $2; exit }' "$ROOT/Cargo.toml")"
if [ -z "$VERSION" ]; then
    echo "could not read workspace version from $ROOT/Cargo.toml" >&2
    exit 1
fi

if [ -z "$BIN" ]; then
    cargo build --manifest-path "$ROOT/Cargo.toml" --release \
        --bin legion \
        --bin legion-replication-postgres \
        --bin legion-replication-mysql \
        --bin legion-replication-mariadb \
        --bin legion-replication-redis
    BIN="$ROOT/target/release/legion"
fi

if [ ! -x "$BIN" ]; then
    echo "binary not found or not executable: $BIN" >&2
    exit 1
fi

BIN_DIR="$(dirname "$BIN")"
PKG="legion-${VERSION}-linux-${ARCH}"
STAGE="$(mktemp -d)"
trap 'rm -rf "$STAGE"' EXIT

DEST="$STAGE/$PKG"
mkdir -p \
    "$DEST/bin" \
    "$DEST/libexec/legion/replication" \
    "$DEST/systemd" \
    "$DEST/etc" \
    "$DEST/sysctl.d" \
    "$DEST/modules-load.d" \
    "$DEST/grafana" \
    "$DEST/volume-plugins" \
    "$DEST/docs"

install -m 0755 "$BIN" "$DEST/bin/legion"
for plugin in postgres mysql mariadb redis; do
    pbin="$BIN_DIR/legion-replication-$plugin"
    if [ -x "$pbin" ]; then
        install -m 0755 "$pbin" "$DEST/libexec/legion/replication/$plugin"
    fi
done

install -m 0644 "$ROOT/packaging/linux/legion.service" "$DEST/systemd/legion.service"
install -m 0644 "$ROOT/packaging/linux/legion.env.example" "$DEST/etc/legion.env.example"
install -m 0644 "$ROOT/packaging/linux/99-legion.conf" "$DEST/sysctl.d/99-legion.conf"
install -m 0644 "$ROOT/packaging/linux/legion-modules.conf" "$DEST/modules-load.d/legion.conf"
install -m 0644 "$ROOT/packaging/grafana/legion.json" "$DEST/grafana/legion.json"
install -m 0644 "$ROOT/packaging/grafana/README.md" "$DEST/grafana/README.md"
install -m 0755 "$ROOT/packaging/volume-plugins/hostpath" "$DEST/volume-plugins/hostpath"
install -m 0755 "$ROOT/packaging/volume-plugins/sshfs" "$DEST/volume-plugins/sshfs"
install -m 0755 "$ROOT/packaging/volume-plugins/rclone" "$DEST/volume-plugins/rclone"
install -m 0644 "$ROOT/packaging/volume-plugins/README.md" "$DEST/volume-plugins/README.md"
install -m 0644 "$ROOT/README.md" "$DEST/README.md"
install -m 0644 "$ROOT/LICENSE" "$DEST/LICENSE"
if [ -f "$ROOT/docs/LINUX.md" ]; then
    install -m 0644 "$ROOT/docs/LINUX.md" "$DEST/docs/LINUX.md"
fi

mkdir -p "$OUT"
TARBALL="$OUT/${PKG}.tar.xz"
tar --numeric-owner --owner=0 --group=0 -C "$STAGE" -cJf "$TARBALL" "$PKG"
(cd "$OUT" && sha256sum "${PKG}.tar.xz" > "${PKG}.tar.xz.sha256")

echo "Wrote $TARBALL"
echo "Wrote $OUT/${PKG}.tar.xz.sha256"
