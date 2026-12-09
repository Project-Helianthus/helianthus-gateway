#!/usr/bin/env bash
set -euo pipefail

# This gate consumes only public, immutable inputs. It does not depend on a
# sibling checkout, hardware, a serial endpoint, or credentials.
docs_repo="https://github.com/Project-Helianthus/helianthus-docs-semantic.git"
docs_commit="8ff08f94c42abdff20f529e901e19e10e0c8fbb6"
semreg_module="github.com/Project-Helianthus/helianthus-semreg"
tmp_dir="$(mktemp -d "${TMPDIR:-/tmp}/helianthus-growatt-storage.XXXXXX")"
trap 'rm -rf "$tmp_dir"' EXIT

git init -q "$tmp_dir/docs"
git -C "$tmp_dir/docs" remote add origin "$docs_repo"
git -C "$tmp_dir/docs" fetch -q --depth=1 origin "$docs_commit"
test "$(git -C "$tmp_dir/docs" rev-parse FETCH_HEAD)" = "$docs_commit"
git -C "$tmp_dir/docs" checkout -q --detach FETCH_HEAD
python3 "$tmp_dir/docs/scripts/validate_growatt_bms_rs485_v202_storage_mapping.py"

module_version="$(GOWORK=off go list -m -f '{{.Version}}' "$semreg_module")"
replaced="$(GOWORK=off go list -m -f '{{if .Replace}}replaced{{end}}' "$semreg_module")"
test -z "$replaced" || { echo "SemReg storage runtime must not be replaced" >&2; exit 1; }
required_version="$(awk -v module="$semreg_module" '
  $1 == module { print $2 }
  $1 == "require" && $2 == module { print $3 }
' "$(dirname "${BASH_SOURCE[0]}")/../go.mod")"
if [[ -z "$required_version" || "$module_version" != "$required_version" ]]; then
  echo "pinned SemReg storage runtime is not selected" >&2
  exit 1
fi
GOWORK=off go test github.com/Project-Helianthus/helianthus-semreg/semreg/v1/packs/storage -count=1
