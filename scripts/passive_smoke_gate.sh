#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${repo_root}"

base_ref="${PASSIVE_SMOKE_GATE_BASE_REF:-origin/main}"
if ! git rev-parse --verify "${base_ref}" >/dev/null 2>&1; then
  base_ref="main"
fi
if ! git rev-parse --verify "${base_ref}" >/dev/null 2>&1; then
  echo "passive smoke gate: base ref not found, skipping."
  exit 0
fi

changed_files="$(
  {
    git diff --name-only "${base_ref}...HEAD"
    git diff --name-only
    git diff --name-only --cached
    git ls-files --others --exclude-standard
  } | awk 'NF { print }' | sort -u
)"
if [[ -z "${changed_files}" ]]; then
  echo "passive smoke gate: no changes against ${base_ref}."
  exit 0
fi

requires_passive_smoke_gate() {
  local file="$1"
  case "${file}" in
    active_passive_deduplicator.go|\
    broadcast_listener.go|\
    bus_observability_store.go|\
    config.go|\
    cmd/gateway/startup_scan*.go|\
    gateway.go|\
    passive_*.go|\
    cmd/matrix-runner/*|\
    internal/matrix/*|\
    scripts/passive_*.sh)
      return 0
      ;;
  esac
  return 1
}

# SemReg public M2M listener configuration is public API configuration.
# It neither opens a passive source nor changes passive capture behavior.
semreg_public_config_only() {
  local changes line trimmed
  changes="$({
    git diff --unified=0 "${base_ref}...HEAD" -- config.go
    git diff --cached --unified=0 -- config.go
    git diff --unified=0 -- config.go
  } | awk '/^[+-][^+-]/ { print substr($0, 2) }')"
  [[ -n "${changes}" ]] || return 1
	if grep -Fq "PortalStorage" <<< "${changes}"; then
		python3 scripts/semreg_public_config_classifier.py "${base_ref}"
		return
	fi
	while IFS= read -r line; do
		trimmed="${line#"${line%%[![:space:]]*}"}"
		trimmed="${trimmed%"${trimmed##*[![:space:]]}"}"
		if [[ "${trimmed}" == "}" ]]; then
			continue
		fi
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

# Documentation-only edits to config.go cannot open, select, or mutate a
# passive source. Keep this exemption lexical and fail closed: every changed
# source line must remain a Go line comment.
config_comment_only() {
	local changes line trimmed
	changes="$({
		git diff --unified=0 "${base_ref}...HEAD" -- config.go
		git diff --cached --unified=0 -- config.go
		git diff --unified=0 -- config.go
	} | awk '/^[+-][^+-]/ { print substr($0, 2) }')"
	[[ -n "${changes}" ]] || return 1
	while IFS= read -r line; do
		trimmed="${line#"${line%%[![:space:]]*}"}"
		[[ "${trimmed}" == //* ]] || return 1
	done <<< "${changes}"
	return 0
}

# #1137 carries the operator's original eBUS-configured fact to the baud
# metrics through one unexported, nil-by-default pointer field. It selects no
# source and opens nothing. Accept exactly that one added line, nothing else.
config_ebus_presence_only() {
	local changes
	changes="$({
		git diff --unified=0 "${base_ref}...HEAD" -- config.go
		git diff --cached --unified=0 -- config.go
		git diff --unified=0 -- config.go
	} | awk '/^[+-][^+-]/ { print $0 }' | sed -E 's/^([+-])[[:space:]]*/\1/; s/[[:space:]]+/ /g')"
	[[ "${changes}" == "+ebusConfigurationPresence *bool" ]]
}

# A detached /metrics append is not a passive-capture behavior change. Keep
# this exception deliberately narrow: it accepts only the pre-existing SemReg
# hunk or #1137's immutable configured-eBUS fact for baud metrics. Any passive
# state, lock, counter, or unrelated RenderPrometheus change still requires the
# ordinary deterministic passive-smoke report.
bus_observability_metrics_only() {
	python3 - "$base_ref" <<'PY'
import subprocess, sys
base = sys.argv[1]
semreg_expected = [
 "// semanticMetricsProvider returns detached, already-evaluated SemReg views.",
 "// It is invoked after the store snapshot is released: a /metrics request must",
 "// never take the store lock across a driver or publication lock.",
 "semanticMetricsProvider func(time.Time) []SemanticMetricsDomain",
 "// SetSemanticMetricsProvider installs the read-only PV/Storage SemReg view",
 "// supplier used by the existing /metrics renderer. The supplier must neither",
 "// acquire native data nor publish; nil removes the optional semantic section.",
 "func (store *BusObservabilityStore) SetSemanticMetricsProvider(provider func(time.Time) []SemanticMetricsDomain) {",
 "if store == nil {", "return", "}", "store.mu.Lock()", "store.semanticMetricsProvider = provider", "store.mu.Unlock()", "}",
 "semanticMetricsProvider := store.semanticMetricsProvider",
 "var semanticDomains []SemanticMetricsDomain",
 "haveSemanticMetricsProvider := semanticMetricsProvider != nil",
 "if semanticMetricsProvider != nil {", "semanticDomains = semanticMetricsProvider(now)", "}",
 "if haveSemanticMetricsProvider {", "writeSemanticMetrics(writer, semanticDomains, now)",
 "}",
]
# Configuration presence changes only the detached baud metric family.
baud_presence_field = [
 "// Captured before defaults; independent of readiness and transport counters.",
 "ebusConfigured bool",
]
baud_presence_capture = [
 "ebusConfigured := cfg.Transport != nil || cfg.PassiveTransport != nil ||",
 'cfg.TransportConfig.Protocol != "" || cfg.TransportConfig.Address != ""',
]
baud_presence_init = [
 "cfg:            cfg,", "now:            time.Now,",
 "ebusConfigured: ebusConfigured,",
]
baud_presence_render = "writeTransportRuntimeMetrics(writer, transportRuntimeStatus, store.ebusConfigured)"
# The daemon captures the operator's original eBUS configuration before the
# managed transport wrapper is injected, then carries it to the store. These are
# the exact lines of that follow-up, as a delta over the first #1137 commit and
# as the combined branch diff; no other added or reordered line is accepted.
baud_preserve_block = [
 "// PreserveEBusConfigurationPresence captures operator configuration before runtime",
 "// wrappers or defaults are injected. Repeated calls retain the original fact.",
 "func (cfg *Config) PreserveEBusConfigurationPresence() {",
 "if cfg.ebusConfigurationPresence == nil {",
 "present := cfg.ebusConfigured()",
 "cfg.ebusConfigurationPresence = &present",
 "}", "}",
 "func (cfg Config) ebusConfigured() bool {",
 "if cfg.ebusConfigurationPresence != nil {",
 "return *cfg.ebusConfigurationPresence",
 "}",
 "return cfg.Transport != nil || cfg.PassiveTransport != nil ||",
 'cfg.TransportConfig.Protocol != "" || cfg.TransportConfig.Address != ""',
 "}",
]
baud_preserve_capture = ["ebusConfigured := cfg.ebusConfigured()"]
baud_preserve_final_capture = baud_preserve_block + baud_preserve_capture
baud_preserve_delta = (
 ["func NewBusObservabilityStore(cfg Config) *BusObservabilityStore {",
  "ebusConfigured := cfg.Transport != nil || cfg.PassiveTransport != nil ||"]
 + baud_preserve_block[:-2]
 + ["}", "func NewBusObservabilityStore(cfg Config) *BusObservabilityStore {", "ebusConfigured := cfg.ebusConfigured()"]
)
baud_preserve_final_expected = (
    baud_presence_field + baud_preserve_final_capture
    + ["cfg: cfg,", "now: time.Now,"] + baud_presence_init
    + ["writeTransportRuntimeMetrics(writer, transportRuntimeStatus)", baud_presence_render]
)
baud_presence_expected = (
    baud_presence_field + baud_presence_capture
    + ["cfg: cfg,", "now: time.Now,"] + baud_presence_init
    + ["writeTransportRuntimeMetrics(writer, transportRuntimeStatus)", baud_presence_render]
)
diffs = []
for args in (("git","diff","--unified=0",f"{base}...HEAD","--","bus_observability_store.go"),
             ("git","diff","--unified=0","--","bus_observability_store.go"),
             ("git","diff","--cached","--unified=0","--","bus_observability_store.go")):
    r = subprocess.run(args, text=True, capture_output=True, check=False)
    diffs.extend(line[1:].strip() for line in r.stdout.splitlines() if line[:1] in "+-" and not line.startswith(("+++", "---")))
if not diffs:
    raise SystemExit(1)
diffs = [line for line in diffs if line]
if diffs == semreg_expected:
    required = {"semanticMetricsProvider func(time.Time) []SemanticMetricsDomain", "func (store *BusObservabilityStore) SetSemanticMetricsProvider(provider func(time.Time) []SemanticMetricsDomain) {", "semanticDomains = semanticMetricsProvider(now)", "writeSemanticMetrics(writer, semanticDomains, now)"}
elif diffs in (baud_presence_expected, baud_presence_expected + baud_preserve_delta,
               baud_preserve_final_expected):
    required = {"ebusConfigured bool", "ebusConfigured: ebusConfigured,", baud_presence_render}
else:
    raise SystemExit(1)
if not required.issubset(diffs):
    raise SystemExit(1)
raise SystemExit(0)
PY
}

cmd_gateway_main_requires_passive_smoke_gate() {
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
    print("passive smoke gate: cannot read base cmd/gateway/main.go", file=sys.stderr)
    raise SystemExit(1)

current_text = Path("cmd/gateway/main.go").read_text(encoding="utf-8")
removed = normalize_text(base_result.stdout)
added = normalize_text(current_text)

if removed != added:
    print("passive smoke gate: cmd/gateway/main.go contains non-rename runtime diff", file=sys.stderr)
    print(f"passive smoke gate: removed={removed}", file=sys.stderr)
    print(f"passive smoke gate: added={added}", file=sys.stderr)
    raise SystemExit(1)

raise SystemExit(0)
PY
}

requires_gate=0
while IFS= read -r file; do
  [[ -z "${file}" ]] && continue
  if [[ "${file}" == "scripts/passive_smoke_gate.sh" ]]; then
    continue
  fi
  if [[ "${file}" == "cmd/gateway/main.go" ]]; then
    if cmd_gateway_main_requires_passive_smoke_gate; then
      continue
    fi
    requires_gate=1
    break
  fi
  if [[ "${file}" == "config.go" ]] && semreg_public_config_only; then
    continue
  fi
  if [[ "${file}" == "config.go" ]] && config_comment_only; then
    continue
  fi
  if [[ "${file}" == "config.go" ]] && config_ebus_presence_only; then
    continue
  fi
  if [[ "${file}" == "bus_observability_store.go" ]] && bus_observability_metrics_only; then
    continue
  fi
  if requires_passive_smoke_gate "${file}"; then
    requires_gate=1
    break
  fi
done <<< "${changed_files}"

if [[ "${requires_gate}" -eq 0 ]]; then
  echo "passive smoke gate: not triggered."
  exit 0
fi

if [[ "${PASSIVE_SMOKE_GATE_OWNER_OVERRIDE:-}" == "OVERRIDE_PASSIVE_SMOKE_GATE_BY_OWNER" ]]; then
  if [[ -z "${PASSIVE_SMOKE_GATE_OWNER_REASON:-}" ]]; then
    echo "passive smoke gate override requires PASSIVE_SMOKE_GATE_OWNER_REASON."
    exit 1
  fi
  echo "passive smoke gate: owner override active (${PASSIVE_SMOKE_GATE_OWNER_REASON})."
  exit 0
fi

report_path="${PASSIVE_SMOKE_REPORT:-}"
if [[ -z "${report_path}" ]]; then
  echo "passive smoke gate: PASSIVE_SMOKE_REPORT is required when passive smoke coverage changes."
  exit 1
fi
if [[ ! -f "${report_path}" ]]; then
  echo "passive smoke gate: report not found at ${report_path}."
  exit 1
fi

python3 - "${report_path}" <<'PY'
import json
import sys

path = sys.argv[1]
with open(path, "r", encoding="utf-8") as handle:
    payload = json.load(handle)

suite = payload.get("suite")
cases = payload.get("cases")
if suite not in ("passive", None):
    print(f"passive smoke gate: expected suite 'passive', got {suite!r}.")
    raise SystemExit(1)
if not isinstance(cases, list):
    print("passive smoke gate: invalid passive report (missing cases list).")
    raise SystemExit(1)

expected = {
    "P01": "unsupported_or_misconfigured",
    "P02": "unsupported_or_misconfigured",
    "P06": "unsupported_or_misconfigured",
}

def case_id_of(case):
    if isinstance(case, dict):
        return str(case.get("case_id", "")).strip()
    return ""

ids = [case_id_of(case) for case in cases]
id_set = set(ids)
retired_ids = {"P03", "P04", "P05"}
if retired_ids.intersection(id_set) or id_set == {"P01", "P02", "P03", "P04", "P05", "P06"}:
    print(
        "passive smoke gate: the retired six-case form is not accepted. "
        "The passive suite is P01, P02 and P06."
    )
    raise SystemExit(1)

seen = set()
unexpected = []
for case in cases:
    case_id = case_id_of(case)
    if case_id not in expected:
        unexpected.append(case_id or "?")
        continue
    seen.add(case_id)
    passive_mode = str(case.get("passive_mode", "")).strip()
    if passive_mode != expected[case_id]:
        print(
            f"passive smoke gate: {case_id} passive_mode={passive_mode!r}; want {expected[case_id]!r}."
        )
        raise SystemExit(1)
    outcome = str(case.get("outcome", "")).strip()
    if outcome != "pass":
        print(f"passive smoke gate: {case_id} outcome={outcome!r}; want 'pass'.")
        raise SystemExit(1)

missing = sorted(set(expected) - seen)
if unexpected:
    print(f"passive smoke gate: unexpected case ids present: {','.join(unexpected[:10])}")
    raise SystemExit(1)
if missing:
    print(f"passive smoke gate: missing required cases: {','.join(missing)}")
    raise SystemExit(1)
if len(cases) != len(expected):
    print(f"passive smoke gate: expected {len(expected)} cases, got {len(cases)}.")
    raise SystemExit(1)

print("passive smoke gate: PASS (P01, P02 and P06, all pass).")
PY
