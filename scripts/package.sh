#!/usr/bin/env bash
# Build a release tarball: dist/roc-temporal-<version>-<os>-<arch>.tar.gz containing
# bin/roc-temporal and bin/libroc_temporal_worker.a (the CLI finds the library next to itself).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT/host"
export MACOSX_DEPLOYMENT_TARGET="${MACOSX_DEPLOYMENT_TARGET:-12.0}"
cargo build --release
VERSION=$(sed -n 's/^version = "\(.*\)"/\1/p' Cargo.toml | head -1)
OS=$(uname -s | tr '[:upper:]' '[:lower:]'); [ "$OS" = darwin ] && OS=macos
ARCH=$(uname -m); [ "$ARCH" = arm64 ] && ARCH=aarch64
NAME="roc-temporal-$VERSION-$OS-$ARCH"
STAGE="$ROOT/dist/$NAME"
rm -rf "$STAGE" && mkdir -p "$STAGE/bin"
cp target/release/roc-temporal target/release/libroc_temporal_worker.a "$STAGE/bin/"
strip -S "$STAGE/bin/libroc_temporal_worker.a" 2>/dev/null || true
cp "$ROOT/README.md" "$ROOT/LICENSE" "$STAGE/"
tar -C "$ROOT/dist" -czf "$ROOT/dist/$NAME.tar.gz" "$NAME"
echo "$ROOT/dist/$NAME.tar.gz"
