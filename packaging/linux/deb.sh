#!/usr/bin/env bash
# Build a Debian/Ubuntu .deb package for Legion.
#
# Usage:
#   packaging/linux/deb.sh [--bin PATH] [--out DIR] [--arch amd64|arm64] [--stage-only DIR]
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
OUT="$ROOT/dist"
BIN=""
ARCH=""
STAGE_ONLY=""

while [ $# -gt 0 ]; do
    case "$1" in
        --bin) BIN="$2"; shift 2 ;;
        --out) OUT="$2"; shift 2 ;;
        --arch) ARCH="$2"; shift 2 ;;
        --stage-only) STAGE_ONLY="$2"; shift 2 ;;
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

if [ -n "$STAGE_ONLY" ]; then
    STAGE="$STAGE_ONLY"
    rm -rf "$STAGE"
    mkdir -p "$STAGE"
else
    STAGE="$(mktemp -d)"
    trap 'rm -rf "$STAGE"' EXIT
fi
chmod 0755 "$STAGE"

mkdir -p \
    "$STAGE/DEBIAN" \
    "$STAGE/usr/bin" \
    "$STAGE/usr/libexec/legion/replication" \
    "$STAGE/lib/systemd/system" \
    "$STAGE/etc/default" \
    "$STAGE/usr/lib/sysctl.d" \
    "$STAGE/usr/lib/modules-load.d" \
    "$STAGE/usr/share/legion/grafana" \
    "$STAGE/usr/share/legion/volume-plugins" \
    "$STAGE/usr/share/doc/legion" \
    "$STAGE/var/lib/legion"

install -m 0755 "$BIN" "$STAGE/usr/bin/legion"
for plugin in postgres mysql mariadb redis; do
    pbin="$BIN_DIR/legion-replication-$plugin"
    if [ -x "$pbin" ]; then
        install -m 0755 "$pbin" "$STAGE/usr/libexec/legion/replication/$plugin"
    fi
done

sed 's|/usr/local/bin/legion|/usr/bin/legion|g' \
    "$ROOT/packaging/linux/legion.service" > "$STAGE/lib/systemd/system/legion.service"
chmod 0644 "$STAGE/lib/systemd/system/legion.service"
install -m 0644 "$ROOT/packaging/linux/legion.env.example" "$STAGE/etc/default/legion"
install -m 0644 "$ROOT/packaging/linux/99-legion.conf" "$STAGE/usr/lib/sysctl.d/99-legion.conf"
install -m 0644 "$ROOT/packaging/linux/legion-modules.conf" "$STAGE/usr/lib/modules-load.d/legion.conf"
install -m 0644 "$ROOT/packaging/grafana/legion.json" "$STAGE/usr/share/legion/grafana/legion.json"
install -m 0644 "$ROOT/packaging/grafana/README.md" "$STAGE/usr/share/legion/grafana/README.md"
install -m 0755 "$ROOT/packaging/volume-plugins/hostpath" "$STAGE/usr/share/legion/volume-plugins/hostpath"
install -m 0755 "$ROOT/packaging/volume-plugins/sshfs" "$STAGE/usr/share/legion/volume-plugins/sshfs"
install -m 0755 "$ROOT/packaging/volume-plugins/rclone" "$STAGE/usr/share/legion/volume-plugins/rclone"
install -m 0644 "$ROOT/packaging/volume-plugins/README.md" "$STAGE/usr/share/legion/volume-plugins/README.md"
install -m 0644 "$ROOT/LICENSE" "$STAGE/usr/share/doc/legion/copyright"
install -m 0644 "$ROOT/README.md" "$STAGE/usr/share/doc/legion/README.md"

find "$STAGE" -type d -exec chmod 0755 {} +

INSTALLED_KB="$(du -sk "$STAGE" | awk '{print $1}')"

cat > "$STAGE/DEBIAN/control" <<EOF
Package: legion
Version: ${VERSION}
Section: admin
Priority: optional
Architecture: ${ARCH}
Installed-Size: ${INSTALLED_KB}
Maintainer: Legion Maintainers <https://github.com/grepjava/legionlx>
Depends: crun | runc, nftables, iproute2, wireguard-tools, conntrack
Recommends: zfsutils-linux, nfs-common, open-iscsi, targetcli-fb
Homepage: https://github.com/grepjava/legionlx
Description: Single-binary container orchestrator for Linux
 Legion is a single-binary container orchestrator for Linux built on crun
 (OCI runtime), cgroups v2, nftables, WireGuard, OpenZFS, and embedded Raft.
EOF

cat > "$STAGE/DEBIAN/conffiles" <<'EOF'
/etc/default/legion
EOF

cat > "$STAGE/DEBIAN/postinst" <<'EOF'
#!/bin/sh
set -e
if [ -d /run/systemd/system ]; then
    systemctl daemon-reload >/dev/null 2>&1 || true
    sysctl --system >/dev/null 2>&1 || true
fi
EOF
chmod 0755 "$STAGE/DEBIAN/postinst"

cat > "$STAGE/DEBIAN/prerm" <<'EOF'
#!/bin/sh
set -e
if [ "$1" = "remove" ] && [ -d /run/systemd/system ]; then
    systemctl stop legion.service >/dev/null 2>&1 || true
    systemctl disable legion.service >/dev/null 2>&1 || true
fi
EOF
chmod 0755 "$STAGE/DEBIAN/prerm"

cat > "$STAGE/DEBIAN/postrm" <<'EOF'
#!/bin/sh
set -e
if [ -d /run/systemd/system ]; then
    systemctl daemon-reload >/dev/null 2>&1 || true
fi
EOF
chmod 0755 "$STAGE/DEBIAN/postrm"

if [ -n "$STAGE_ONLY" ]; then
    echo "Staged Debian package tree in $STAGE"
    exit 0
fi

if ! command -v dpkg-deb >/dev/null 2>&1; then
    echo "dpkg-deb not found; run on Debian/Ubuntu or use --stage-only DIR" >&2
    exit 1
fi

mkdir -p "$OUT"
DEB="$OUT/legion_${VERSION}_${ARCH}.deb"
dpkg-deb --root-owner-group --build "$STAGE" "$DEB"
(cd "$OUT" && sha256sum "$(basename "$DEB")" > "$(basename "$DEB").sha256")
echo "Wrote $DEB"
