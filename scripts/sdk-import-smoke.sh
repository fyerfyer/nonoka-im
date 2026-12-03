#!/usr/bin/env bash
#
# sdk-import-smoke.sh — prove that an external Go module can import the SDK
# through its published module path. Run from a fresh clone/CI before release.
#
# It uses a local replace so the smoke test does not require a published tag.
set -euo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
TMP="$(mktemp -d "${TMPDIR:-/tmp}/nonoka-sdk-import.XXXXXX")"
trap 'rm -rf "$TMP"' EXIT

cd "$TMP"
go mod init example.com/nonoka-sdk-import >/dev/null
cat >main.go <<'EOF'
package main

import (
	"fmt"

	"github.com/fyerfyer/nonoka-im/pkg/sdk"
)

func main() {
	fmt.Println(sdk.P2PTopic(1, 2))
}
EOF
go mod edit -replace "github.com/fyerfyer/nonoka-im=$ROOT"
go mod tidy >/dev/null
out="$(go run .)"
if [[ "$out" != "p2p_1_2" ]]; then
  echo "unexpected SDK output: $out" >&2
  exit 1
fi
echo "SDK external import smoke test passed"
