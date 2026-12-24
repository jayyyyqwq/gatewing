#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

command -v go >/dev/null || { echo "Go 1.24 or later is required" >&2; exit 1; }
if [[ ! -e gatewing.json ]]; then
  cp examples/local.json gatewing.json
fi
go run ./cmd/gatewing check -config gatewing.json
