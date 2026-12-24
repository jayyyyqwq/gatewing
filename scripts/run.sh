#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
exec go run ./cmd/gatewing serve -config "${1:-${GATEWING_CONFIG:-gatewing.json}}"
