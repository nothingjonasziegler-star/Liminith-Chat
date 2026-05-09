#!/usr/bin/env bash
set -euo pipefail

case "$(uname -s)" in
  Linux)
    exec "$(dirname "${BASH_SOURCE[0]}")/install-linux.sh" "$@"
    ;;
  Darwin)
    exec "$(dirname "${BASH_SOURCE[0]}")/install-macos.sh" "$@"
    ;;
  *)
    echo "unsupported platform: $(uname -s)" >&2
    exit 1
    ;;
esac
