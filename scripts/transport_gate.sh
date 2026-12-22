#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${repo_root}"

base_ref="${TRANSPORT_GATE_BASE_REF:-origin/main}"
if ! git rev-parse --verify "${base_ref}" >/dev/null 2>&1; then
  base_ref="main"
fi
if ! git rev-parse --verify "${base_ref}" >/dev/null 2>&1; then
  echo "transport gate: base ref not found, skipping."
  exit 0
fi

changed_files="$(
  {
    git diff --name-only "${base_ref}...HEAD"
    git diff --name-only
    git diff --name-only --cached
  } | awk 'NF { print }' | sort -u
)"
if [[ -z "${changed_files}" ]]; then
  echo "transport gate: no changes against ${base_ref}."
  exit 0
fi

requires_modbus_rtu_gate=0

# The Modbus RTU gate covers the gateway's explicit RTU composition boundary and
# the exact pinned upstream endpoint contract.
modbus_rtu_dependency_changed() {
  local changes
  changes="$({
    git diff --unified=0 "${base_ref}...HEAD" -- go.mod
    git diff --cached --unified=0 -- go.mod
    git diff --unified=0 -- go.mod
  } | awk '/^[+-][^+-]/ { print substr($0, 2) }')"
  grep -Eq '(^|[[:space:]])github\.com/Project-Helianthus/helianthus-modbus(reg)?[[:space:]]+' <<< "${changes}"
}

requires_modbus_rtu_transport_gate() {
  local file="$1"
  case "${file}" in
    *_test.go)
      return 1
      ;;
  esac
  case "${file}" in
    # Every non-test source input to issue #953's RTU configuration, lifecycle,
    # observer runtime, qualification/projection, provider registration, or
    # Portal provider binding is classified here.
    modbus_config.go|\
    cmd/gateway/gateway_cli.go|\
	cmd/gateway/gateway_http_server.go|\
	cmd/gateway/gateway_http_portal_surface.go|\
	cmd/gateway/gateway_http_mcp_surface.go|\
	cmd/gateway/gateway_run_setup.go|\
    cmd/gateway/growatt_bms_rs485_runtime.go|\
    cmd/gateway/growatt_managed_driver.go|\
	cmd/gateway/tesla_hsc_retained_owner.go|\
	cmd/gateway/growatt_storage_semreg.go|\
	cmd/gateway/m2m_graphql_runtime.go|\
	cmd/gateway/m2m_graphql_config.go|\
	cmd/gateway/portal_pv_client.go|\
	m2mgraphql/handler.go|\
	m2mgraphql/client.go|\
	portal/handler.go|\
	mcp/growatt_storage_semantic.go|\
    cmd/gateway/gateway_run_lifecycle.go|\
    cmd/gateway/gateway_process_shell.go|\
    cmd/gateway/gateway_api_composition.go|\
    cmd/gateway/gateway_lifecycle_observability.go|\
    cmd/gateway/gateway_retained_consumers.go|\
    cmd/gateway/gateway_ebus_generation_owners.go|\
    cmd/gateway/modbus_endpoint_file.go|\
    cmd/gateway/modbus_mcp_provider.go|\
    mcp/growatt_bms_rs485_v202.go|\
    mcp/growatt_bms_rs485_v202_runtime.go|\
    mcp/modbus_v1.go)
      return 0
      ;;
    go.mod)
      modbus_rtu_dependency_changed
      return
      ;;
  esac
  return 1
}

run_modbus_rtu_transport_gate() {
  local module_dir inventory expected count
  local -a expected_tests=(
    TestRTUProductionReadRetainsImmutableCorrelatedEvidence
    TestRTUProductionExceptionDoesNotFenceButShortWriteDoes
    TestRTUProductionRejectsUnadmittedReadBeforeWrite
    TestRTUProductionRecoveryWaitsForRetiringReadOwnership
    TestRTUProductionFourSequentialReadsRemainBounded
    TestRTUProductionCancellationFencesAndPartialFramesRetainEvidence
    TestRTUProductionMalformedAndCRCFramesRemainTerminalEvidence
    TestRTUProductionRejectsTimingAndRecoveryBoundMismatch
    TestRTUProductionRecoveryDiscardsDelayedOldGenerationFrame
    TestRTUProductionRejectsRecoveryBoundsAndNoByteTimeout
  )
  echo "transport gate: Modbus RTU production conformance."
  if ! GOWORK=off go test ./cmd/gateway \
    -run 'Test(M04|M06|GrowattBMSRS485|PortalRawModbusUsesOnlyTCPAvailableComposition|TeslaHSCRetained)' -count=1; then
    echo "transport gate: FAIL — Modbus RTU gateway composition evidence failed."
    return 1
  fi
  module_dir="$(GOWORK=off go list -m -f '{{.Dir}}' github.com/Project-Helianthus/helianthus-modbus)" || {
    echo "transport gate: FAIL — pinned helianthus-modbus dependency is unavailable."
    return 1
  }
  inventory="$(GOWORK=off go test "${module_dir}" -list '^TestRTUProduction')" || {
    echo "transport gate: FAIL — pinned Modbus RTU endpoint test inventory failed."
    return 1
  }
  for expected in "${expected_tests[@]}"; do
    count="$(grep -Fxc "${expected}" <<< "${inventory}" || true)"
    if [[ "${count}" -ne 1 ]]; then
      echo "transport gate: FAIL — pinned Modbus RTU endpoint inventory missing or duplicates ${expected}."
      return 1
    fi
  done
  if ! GOWORK=off go test "${module_dir}" -run '^TestRTUProduction' -count=1; then
    echo "transport gate: FAIL — pinned Modbus RTU endpoint conformance failed."
    return 1
  fi
  echo "transport gate: PASS (Modbus RTU production composition and pinned endpoint conformance)."
}

# SemReg public read-surface configuration (PV or storage) does not alter a
# protocol transport, topology, acquisition, or runtime admission.
semreg_public_config_only() {
	local changes line trimmed
  changes="$({
    git diff --unified=0 "${base_ref}...HEAD" -- config.go
    git diff --cached --unified=0 -- config.go
    git diff --unified=0 -- config.go
  } | awk '/^[+-][^+-]/ { print substr($0, 2) }')"
	[[ -n "${changes}" ]] || return 1
	# Storage-only changes are exempt only when the complete source outside the
	# exact declaration, Config field, and validator is byte-equivalent.
	if grep -Fq "PortalStorage" <<< "${changes}"; then
		python3 scripts/semreg_public_config_classifier.py "${base_ref}"
		return
	fi
	while IFS= read -r line; do
		trimmed="${line#"${line%%[![:space:]]*}"}"
		trimmed="${trimmed%"${trimmed##*[![:space:]]}"}"
		if [[ "${trimmed}" == "}" ]]; then continue; fi
		case "${trimmed}" in
			"// PrometheusEVSEEnabled enables only the detached EVSE SemReg observation"|\
			"// section. It neither configures acquisition nor grants a native runtime."|\
			"PrometheusEVSEEnabled bool"|\
			"// M2MGraphQLConfig configures the dedicated public canonical-PV listener."|\
			"// M2MGraphQLConfig configures the dedicated public SemReg PV listener."|\
			"KnownAssets                 []string"|\
			"known := make(map[string]struct{}, len(config.KnownAssets))"|\
			"for _, asset := range config.KnownAssets {"|\
			"if _, allowed := assets[asset]; !allowed {"|\
			"return errors.New(\"M2M GraphQL configuration contains a known asset outside the allowlist\")"|\
			"if _, duplicate := known[asset]; duplicate {"|\
			"return errors.New(\"M2M GraphQL configuration contains a duplicate known asset\")"|\
			"known[asset] = struct{}{}") ;;
			*) return 1 ;;
		esac
	done <<< "${changes}"
	return 0
}

cmd_gateway_main_requires_transport_gate() {
  python3 - "$base_ref" <<'PY'
from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path

base_ref = sys.argv[1]
diffs: list[str] = []
for args in (
    ["git", "diff", "--unified=0", f"{base_ref}...HEAD", "--", "cmd/gateway/main.go"],
    ["git", "diff", "--cached", "--unified=0", "--", "cmd/gateway/main.go"],
    ["git", "diff", "--unified=0", "--", "cmd/gateway/main.go"],
):
    result = subprocess.run(args, text=True, capture_output=True, check=False)
    if result.returncode == 0 and result.stdout:
        diffs.append(result.stdout)

replacements = (
    ("startup admission", "startup source selection"),
    ("startup-admission", "startup-source-selection"),
    ("admission_path_selected", "source_selection.mode"),
    ("StartupAdmission", "StartupSourceSelection"),
    ("AdmissionArtifact", "SourceSelectionArtifact"),
    ("admission-artifact", "source-selection-artifact"),
    ("SetAdmissionPathSelected", "SetSourceSelectionMode"),
    ("NewAdmissionArtifactBuilder", "NewSourceSelectionArtifactBuilder"),
    ("GetOrInitStartupAdmissionMetrics", "GetOrInitStartupSourceSelectionMetrics"),
    ("FormatStartupAdmissionOverrideLog", "FormatStartupSourceSelectionExplicitLog"),
    ("FormatStartupSourceSelectionOverrideLog", "FormatStartupSourceSelectionExplicitLog"),
    ("CheckOverrideCompanionConflict", "CheckExplicitSourceCompanionConflict"),
    ("SetOverrideActive", "SetExplicitSourceActive"),
    ("RecordOverrideBypass", "RecordExplicitValidateOnly"),
    ("SetOverrideSource", "SetExplicitSource"),
    ("SetActiveOverride", "SetActiveExplicitSource"),
    ("startup_admission_source_selection_bus", "startup_source_selection_bus"),
    ("startup_admission_", "startup_source_selection_"),
    ("override path", "explicit source path"),
    ("override source", "explicit source"),
    ("override Initiator", "explicit source"),
    ("override", "explicit_validate_only"),
    ("AD23", "SAS M4"),
    ("; legacy static-source path active", ""),
    ("JoinCapable", "source-selection"),
    ("→", "->"),
)

def normalize(line: str) -> str | None:
    stripped = line.strip()
    if not stripped or stripped in {"}", ")"} or stripped.startswith("//"):
        return None
    compact = re.sub(r"\s+", " ", stripped)
    if compact in {
        "wireEEBusPromotedSemanticGraphQL(ctx, builder, semanticRuntime.Provider(), eebusAdapter)",
        "portalSemanticProvider := wireEEBusPromotedSemanticGraphQL(ctx, builder, semanticRuntime.Provider(), eebusAdapter)",
        "portalSemanticProvider,",
        "semanticRuntime.Provider(),",
        "OperationModeChangeable: cloneBoolPtr(zone.Config.OperationModeChangeable),",
        "SourceLabel: cloneStringPtr(zone.Config.SourceLabel),",
        "OverrunActive: cloneBoolPtr(status.State.OverrunActive),",
        "OperationModeChangeable: cloneBoolPtr(status.Config.OperationModeChangeable),",
        "GatewayBrand: cloneStringPtr(status.GatewayBrand),",
        "GatewayVendor: cloneStringPtr(status.GatewayVendor),",
    }:
        return None
    if re.fullmatch(r'buildVersion\s*=\s*"[0-9]+(?:\.[0-9]+)+(?:[-+][0-9A-Za-z.-]+)?"', stripped):
        return None
    for old, new in replacements:
        stripped = stripped.replace(old, new)
    return re.sub(r"\s+", " ", stripped)

def normalize_text(text: str) -> list[str]:
    lines: list[str] = []
    for line in text.splitlines():
        normalized = normalize(line)
        if normalized is not None:
            lines.append(normalized)
    return lines

if not diffs:
    raise SystemExit(0)

base_result = subprocess.run(
    ["git", "show", f"{base_ref}:cmd/gateway/main.go"],
    text=True,
    capture_output=True,
    check=False,
)
if base_result.returncode != 0:
    print("transport gate: cannot read base cmd/gateway/main.go", file=sys.stderr)
    raise SystemExit(1)

current_text = Path("cmd/gateway/main.go").read_text(encoding="utf-8")
removed = normalize_text(base_result.stdout)
added = normalize_text(current_text)

if removed != added:
    print("transport gate: cmd/gateway/main.go contains non-rename runtime diff", file=sys.stderr)
    print(f"transport gate: removed={removed}", file=sys.stderr)
    print(f"transport gate: added={added}", file=sys.stderr)
    raise SystemExit(1)

raise SystemExit(0)
PY
}

# The Matter binding feed is a detached HTTP/M2M composition seam. Its
# allowlist is an exact source diff, so any adjacent runtime, protocol, or
# native change fails the classifier and remains subject to the normal gates.
matter_feed_api_composition_only() {
  python3 scripts/matter_feed_transport_classifier.py "${base_ref}" "$1"
}

# Documentation-only changes cannot alter a transport. Keep this deliberately
# narrow: every added or removed non-blank line must be a Go line comment.
config_comments_only() {
  python3 - "${base_ref}" <<'PY'
from __future__ import annotations

import difflib
import subprocess
import sys
from pathlib import Path

base_ref = sys.argv[1]
result = subprocess.run(
    ["git", "show", f"{base_ref}:config.go"],
    text=True,
    capture_output=True,
    check=False,
)
if result.returncode:
    raise SystemExit(1)
try:
    current = Path("config.go").read_text(encoding="utf-8")
except OSError:
    raise SystemExit(1)

changed = []
for line in difflib.unified_diff(result.stdout.splitlines(), current.splitlines(), n=0):
    if line.startswith(("---", "+++", "@@")):
        continue
    if line.startswith(("+", "-")):
        changed.append(line[1:].strip())

if changed and all(not line or line.startswith("//") for line in changed):
    raise SystemExit(0)
raise SystemExit(1)
PY
}

while IFS= read -r file; do
  [[ -z "${file}" ]] && continue
  # The transport gate is for transport/protocol execution surfaces.
  if [[ "${file}" == "cmd/gateway/main.go" ]]; then
    if cmd_gateway_main_requires_transport_gate; then
      continue
    fi
    requires_modbus_rtu_gate=1
    continue
  fi
  if matter_feed_api_composition_only "${file}"; then
    continue
  fi
  if [[ "${file}" == "config.go" ]] && config_comments_only; then
    continue
  fi
	if [[ "${file}" == "config.go" ]] && semreg_public_config_only; then
    continue
  fi
	if [[ "${file}" == "config.go" ]]; then
    requires_modbus_rtu_gate=1
    continue
	fi
	if [[ "${file}" == "cmd/gateway/gateway_cli.go" || "${file}" == "cmd/gateway/gateway_run_lifecycle.go" ]] && python3 scripts/semreg_prometheus_transport_classifier.py "${base_ref}" "${file}"; then
		continue
	fi
  if requires_modbus_rtu_transport_gate "${file}"; then
    requires_modbus_rtu_gate=1
  fi
done <<< "${changed_files}"

if [[ "${requires_modbus_rtu_gate}" -eq 0 ]]; then
  echo "transport gate: not triggered."
  exit 0
fi

if [[ "${requires_modbus_rtu_gate}" -eq 1 ]]; then
  run_modbus_rtu_transport_gate
fi
