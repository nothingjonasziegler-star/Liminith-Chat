#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN_NAME="liminithchat"
TARGET_DIR="${TARGET_DIR:-$HOME/.local/bin}"

if ! command -v cargo >/dev/null 2>&1; then
  echo "cargo is required to build and install ${BIN_NAME}" >&2
  exit 1
fi

cargo build --release --manifest-path "$ROOT_DIR/Cargo.toml"
install -d "$TARGET_DIR"
cp "$ROOT_DIR/target/release/$BIN_NAME" "$TARGET_DIR/$BIN_NAME"
chmod 755 "$TARGET_DIR/$BIN_NAME"

echo "installed $BIN_NAME to $TARGET_DIR/$BIN_NAME"
