#!/usr/bin/env bash
set -euo pipefail

# The selected registry module owns the mapping and executable vectors. Its CI
# declares the immutable references required by the validator.
if [[ $# -ne 0 ]]; then
  echo "usage: bash ${BASH_SOURCE[0]} (no arguments)" >&2
  exit 2
fi
cd "$(dirname "${BASH_SOURCE[0]}")/.."

selected_version() {
  local module="$1" label="$2" selected required
  selected="$(GOWORK=off go list -m -f '{{if .Replace}}replaced{{else}}{{.Version}}{{end}}' "$module")" || return
  if [[ "$selected" == replaced ]]; then
    echo "$label must not be replaced" >&2
    return 1
  fi
  required="$(awk -v module="$module" '
    $1 == module { print $2 }
    $1 == "require" && $2 == module { print $3 }
  ' go.mod)"
  if [[ -z "$required" || "$selected" != "$required" ]]; then
    echo "pinned $label is not selected" >&2
    return 1
  fi
  printf '%s\n' "$selected"
}

semreg_module="github.com/Project-Helianthus/helianthus-semreg"
driver_module="github.com/Project-Helianthus/helianthus-modbusreg"
selected_version "$semreg_module" "SemReg PV runtime" >/dev/null
driver_version="$(selected_version "$driver_module" "PV driver")"
download="$(GOWORK=off go mod download -json "$driver_module@$driver_version")"
tmp_dir="$(mktemp -d "${TMPDIR:-/tmp}/helianthus-huawei-pv-semreg.XXXXXX")"
trap 'rm -rf "$tmp_dir"' EXIT
validator="validate_huawei_sun2000_pv_mapping.py"

python3 - "$download" "$tmp_dir" "$validator" <<'PY'
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys

metadata, staging, validator = sys.argv[1:]
root = Path(json.loads(metadata)['Dir'])
staging = Path(staging)
mapping = Path('driverdata/families/mapping-gates/huawei-sun2000-pv-v1.json')
contract = json.loads((root / mapping).read_text())
identity = contract['identity']
if identity['asset_id']['source'] != 'gateway_allocated_asset_id' or identity['source_id']['source'] != 'gateway_managed_instance_source_id':
    raise SystemExit('Huawei resource identity companion required')
if identity['binding_id']['stable_inputs'] != ['asset_id', 'source_id', 'profile_id']:
    raise SystemExit('Huawei binding inputs differ')
resources = identity['resources']
string_kind, string_dimension, string_relation = 'resource.pv_string', 'pv.dimension.string', 'pv.relation.inverter_string'
allocated = 'gateway_allocated_resource_id'
for role, dimension in (('system', 'pv.dimension.system'), ('inverter', 'pv.dimension.inverter'), ('inputs', 'pv.dimension.input')):
    if resources[role]['dimension'] != dimension or resources[role]['source'] != allocated:
        raise SystemExit('Huawei resource identity companion required')
if resources['phases']['source'].startswith('gateway_allocated') or resources.get('strings') != {
    'dimension': string_dimension, 'source': allocated, 'required': True, 'slots': 8,
}:
    raise SystemExit('Huawei resource identity companion required')
anchors = {(entry['kind'], entry['anchor_class'], entry['anchor_basis'], entry['anchor_source'], entry['parent_kind']) for entry in contract['graph']['resources']}
for anchor in (('resource.pv_system', 'function', 'operator_slot', 'operator_label', None),
               ('resource.inverter', 'equipment', 'operator_slot', 'operator_label', None),
               ('resource.dc_input', 'component', 'native_slot', 'native_position', 'resource.inverter'),
               (string_kind, 'component', 'native_slot', 'native_position', 'resource.inverter')):
    if anchor not in anchors:
        raise SystemExit('Huawei resource anchors differ')
relations = {(entry['definition'], entry['basis_class'], entry['from_kind'], entry['to_kind']) for entry in contract['graph']['relations']}
for relation in (('pv.relation.system_inverter', 'gate_rule', 'resource.pv_system', 'resource.inverter'),
                 ('pv.relation.inverter_input', 'gate_rule', 'resource.inverter', 'resource.dc_input'),
                 (string_relation, 'gate_rule', 'resource.inverter', string_kind)):
    if relation not in relations:
        raise SystemExit('Huawei resource relations differ')

strings = contract.get('strings', {})
if strings.get('resource') != {
    'kind': string_kind, 'dimension': string_dimension, 'positions': 'native_string_index_1_to_8',
    'parent_kind': 'resource.inverter', 'parent_relation': string_relation,
    'present_when': 'voltage_and_current_words_with_at_least_one_nonzero',
}:
    raise SystemExit('PV string resource declaration differs')
quantities = strings.get('quantities', [])
voltage, current = 'pv_string_voltage', 'pv_string_current'
expected_facts = [
    ('string_voltage', voltage, string_kind, string_dimension, 'unit.volt', 'pv.string.voltage'),
    ('string_current', current, string_kind, string_dimension, 'unit.ampere', 'pv.string.current'),
    ('string_power', 'none', string_kind, string_dimension, 'unit.watt', 'pv.string.power'),
]
fields = ('quantity', 'native_id', 'subject_kind', 'dimension', 'unit', 'element')
if [tuple(quantity.get(field) for field in fields) for quantity in quantities] != expected_facts:
    raise SystemExit('PV string fact declarations differ')
power = quantities[2]
if (power.get('grade_ceiling') != 'hypothesis' or power.get('disposition', {}).get('outcome') != 'transformed'
        or power.get('transform') != {'operation': 'product', 'operands': [voltage, current], 'scope': 'same_read_and_index'}):
    raise SystemExit('PV string power declaration differs')

# Stage the validator unchanged with the same reference layout used by its owner.
for path in (mapping, mapping.with_suffix('.md'), Path('scripts/mapping') / validator,
             Path('scripts/mapping/mapping_gate_graph_rules.py')):
    (staging / path).parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(root / path, staging / path)
workflow = (root / '.github/workflows/ci.yml').read_text()
references = re.findall(
    r'^ +repository: (Project-Helianthus/helianthus-(docs-[a-z]+))\n'
    r'^ +ref: ([0-9a-f]{40})\n'
    r'^ +path: (\.tmp/references/\2)$', workflow, re.MULTILINE,
)
if len(references) != 2 or sum(name == 'docs-semantic' for _, name, _, _ in references) != 1:
    raise SystemExit('PV mapping: pinned semantic and native references required')
for repository, name, ref, destination in references:
    if name == 'docs-semantic':
        paths = ('api/v1/element-catalog-v1.json', 'api/v1/packs/pv-inverter-acceptance-vectors.json')
    else:
        paths = ('protocols/huawei/sun2000-semreg-relations-v1.md',)
    for path in paths:
        target = staging / destination / path
        target.parent.mkdir(parents=True, exist_ok=True)
        subprocess.run(['curl', '--fail', '--silent', '--show-error',
                        f'https://raw.githubusercontent.com/{repository}/{ref}/{path}',
                        '--output', str(target)], check=True)
PY
python3 "$tmp_dir/scripts/mapping/$validator"

echo '==> PV string publication at the host'
GOWORK=off go test -race -v "$driver_module/driver" -run '^TestTheStringsOfAHuaweiInverterReachTheHost$' -count=1 -timeout=10m

echo '==> PV native register reads and instance status'
GOWORK=off go test -race -v "$driver_module/driver" -run '^(TestReadInstanceStatus|TestReadRegisters)' -count=1 -timeout=10m
