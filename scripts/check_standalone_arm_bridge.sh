#!/usr/bin/env bash
# Run the bridge check against the arm64 file of build_standalone_arm.sh.
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
out="$(cd "${1:?supply the standalone build output directory}" && pwd)"
binary="$out/helianthus-gateway-linux-arm64"
if [ ! -f "$binary" ]; then
  echo "missing $binary" >&2
  exit 1
fi
# Downloaded artifacts do not retain the executable bit.
chmod +x "$binary"
cd "$repo_root"

output=$(GOWORK=off HELIANTHUS_STANDALONE_BINARY="$binary" \
  go test -count=1 -v -run '^TestStandaloneBridgeRead$' ./cmd/gateway 2>&1) || {
  status=$?
  printf '%s\n' "$output"
  exit "$status"
}
printf '%s\n' "$output"
grep -q '^--- PASS: TestStandaloneBridgeRead ' <<< "$output"
