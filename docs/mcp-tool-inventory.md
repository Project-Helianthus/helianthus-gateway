# MCP tool inventory

The JSON below is the committed registration snapshot, generated from actual
`tools/list` responses by [the inventory test](../mcp/tool_inventory_test.go).
It contains no tool-call results. Schema version 1 identifies each row by
`surface`, `registration_profile`, and `name`; rows are sorted by that key.
Duplicate keys are rejected, including identical duplicates. Conditions and
implementation sources are also checked against the committed snapshot.

Run from the repository root with cached dependencies and a local scratch directory:

```sh
mkdir -p "$PWD/.tmp/pt" "$PWD/.tmp/gocache" "$PWD/.tmp/lint"
export TMPDIR="$PWD/.tmp" GOCACHE="$PWD/.tmp/gocache" GOWORK=off
export GOPROXY=off GOSUMDB=off GOTOOLCHAIN=local GOFLAGS=-buildvcs=false
export GOLANGCI_LINT_CACHE="$PWD/.tmp/lint" npm_config_cache="$PWD/.tmp/npm"
export PYTHONDONTWRITEBYTECODE=1 PIP_NO_INDEX=1 RUFF_CACHE_DIR="$PWD/.tmp/ruff"
export PYTEST_ADDOPTS="--basetemp=\"$PWD/.tmp/pt\""
HELIANTHUS_MCP_INVENTORY_OUT="$PWD/.tmp/mcp-tools.json" go test ./mcp -run "^TestMCPToolInventory" -count=1 -timeout=120s
go test ./cmd/gateway -run "^TestMCPInventoryRegistrationCoverage" -count=1 -timeout=120s
python3 -m json.tool .tmp/mcp-tools.json
```

Without the output variable the test checks the committed snapshot without
writing an artifact. When explicitly requested, output is restricted to a JSON
file beneath this worktree's real scratch directory; symlink redirection is
rejected. A changed registration produces the candidate artifact before failing
the snapshot comparison. Review that difference, then deliberately replace this
JSON block with the generated JSON. There is no automatic baseline update flag.
The command and schema are the interface for the companion docs parity check.

The constructor profile includes `defaultServerTools`, which is the one tool
`helianthus_runtime_status_get`: the state of the gateway process and of its
adapter link. Independent profiles cover shared semantic snapshots and runtime
control, including absent providers. A combined profile checks for registration
collisions across enabled surfaces. Both runtime profiles retain all five
`helianthus.runtime` lifecycle tools. The semantic snapshot helper is composed
by the gateway's ordinary HTTP control plane.

The server presents itself as `helianthus-gateway`. It has no tool of its own
for one protocol's values and calls: those are read and called through the
`driver_` tools, or through the shared `semantic_v1_` tools.

The gateway composes no provider for the `modbus_v1_` tools, so the ordinary
production surface lists none of them. Modbus data is served by the driver's
own namespace through the `driver_` tools and by the shared semantic tools.
The [gateway coverage test](../cmd/gateway/mcp_tool_inventory_test.go) checks
the production registration construction points. The `target_outback` profile
registers the OutBack status tool with a fixture provider. A target row
establishes helper registration coverage, not production availability.

`ordinary` means the public MCP handler, the only surface. The owner-only operator
socket of a driver serves the same handler and the same tools; what a driver
answers there is decided in the driver. These profiles execute handlers in
memory; they open no listeners and perform no native acquisition.

Enumerated means the named tools appeared in a synthetic profile's discovery
response. Configured means the running gateway has composed the corresponding
providers and route. Physically qualified means the owning native protocol
contract and required device evidence have established qualification. Enumeration
proves neither live configuration nor physical qualification. Proven registration
coverage, Hypothesis about deployment and Unknown physical state remain separate
from qualification. A listed tool can report unavailable when its service is
absent; a withheld tool is not silently treated as enabled. Native evidence,
last-known-good state, MCP compatibility and GraphQL parity are unchanged.

Completeness negative controls remove a whole profile, remove a tool, duplicate
a key and omit runtime registration. Field controls vary name, surface,
registration profile, availability condition and implementation source separately;
they catch a renamed tool, moved surface, moved profile, changed availability
claim or changed source attribution respectively. The production composition
comparator additionally rejects omission of runtime registration.

```json
{
  "schema_version": 1,
  "tools": [
    {"name":"helianthus_runtime_status_get","surface":"ordinary","registration_profile":"constructor","availability_condition":"always: NewServer","implementation_source":"mcp/server_tools.go"},
    {"name":"driver_member_get","surface":"ordinary","registration_profile":"ordinary_composed","availability_condition":"shared runtime tree present","implementation_source":"mcp/driver_members.go"},
    {"name":"driver_members_list","surface":"ordinary","registration_profile":"ordinary_composed","availability_condition":"shared runtime tree present","implementation_source":"mcp/driver_members.go"},
    {"name":"driver_method_call","surface":"ordinary","registration_profile":"ordinary_composed","availability_condition":"shared runtime tree present","implementation_source":"mcp/driver_members.go"},
    {"name":"driver_namespaces_list","surface":"ordinary","registration_profile":"ordinary_composed","availability_condition":"shared runtime tree present","implementation_source":"mcp/driver_members.go"},
    {"name":"helianthus_runtime_get","surface":"ordinary","registration_profile":"ordinary_composed","availability_condition":"all composed ordinary optional providers present","implementation_source":"mcp/runtime_control.go"},
    {"name":"helianthus_runtime_list","surface":"ordinary","registration_profile":"ordinary_composed","availability_condition":"all composed ordinary optional providers present","implementation_source":"mcp/runtime_control.go"},
    {"name":"helianthus_runtime_restart","surface":"ordinary","registration_profile":"ordinary_composed","availability_condition":"all composed ordinary optional providers present","implementation_source":"mcp/runtime_control.go"},
    {"name":"helianthus_runtime_start","surface":"ordinary","registration_profile":"ordinary_composed","availability_condition":"all composed ordinary optional providers present","implementation_source":"mcp/runtime_control.go"},
    {"name":"helianthus_runtime_status_get","surface":"ordinary","registration_profile":"ordinary_composed","availability_condition":"always: NewServer","implementation_source":"mcp/server_tools.go"},
    {"name":"helianthus_runtime_stop","surface":"ordinary","registration_profile":"ordinary_composed","availability_condition":"all composed ordinary optional providers present","implementation_source":"mcp/runtime_control.go"},
    {"name":"semantic_v1_catalog_get","surface":"ordinary","registration_profile":"ordinary_composed","availability_condition":"shared runtime tree present","implementation_source":"mcp/semantic_graph.go"},
    {"name":"semantic_v1_lens_get","surface":"ordinary","registration_profile":"ordinary_composed","availability_condition":"shared runtime tree present","implementation_source":"mcp/semantic_graph.go"},
    {"name":"semantic_v1_resources_list","surface":"ordinary","registration_profile":"ordinary_composed","availability_condition":"shared runtime tree present","implementation_source":"mcp/semantic_graph.go"},
    {"name":"semantic_v1_snapshot_get","surface":"ordinary","registration_profile":"ordinary_composed","availability_condition":"all composed ordinary optional providers present","implementation_source":"mcp/semantic_snapshot.go"},
    {"name":"semantic_v1_traverse","surface":"ordinary","registration_profile":"ordinary_composed","availability_condition":"shared runtime tree present","implementation_source":"mcp/semantic_graph.go"},
    {"name":"helianthus_runtime_get","surface":"ordinary","registration_profile":"runtime_disabled","availability_condition":"runtime service absent","implementation_source":"mcp/runtime_control.go"},
    {"name":"helianthus_runtime_list","surface":"ordinary","registration_profile":"runtime_disabled","availability_condition":"runtime service absent","implementation_source":"mcp/runtime_control.go"},
    {"name":"helianthus_runtime_restart","surface":"ordinary","registration_profile":"runtime_disabled","availability_condition":"runtime service absent","implementation_source":"mcp/runtime_control.go"},
    {"name":"helianthus_runtime_start","surface":"ordinary","registration_profile":"runtime_disabled","availability_condition":"runtime service absent","implementation_source":"mcp/runtime_control.go"},
    {"name":"helianthus_runtime_status_get","surface":"ordinary","registration_profile":"runtime_disabled","availability_condition":"always: NewServer","implementation_source":"mcp/server_tools.go"},
    {"name":"helianthus_runtime_stop","surface":"ordinary","registration_profile":"runtime_disabled","availability_condition":"runtime service absent","implementation_source":"mcp/runtime_control.go"},
    {"name":"helianthus_runtime_get","surface":"ordinary","registration_profile":"runtime_enabled","availability_condition":"runtime service present","implementation_source":"mcp/runtime_control.go"},
    {"name":"helianthus_runtime_list","surface":"ordinary","registration_profile":"runtime_enabled","availability_condition":"runtime service present","implementation_source":"mcp/runtime_control.go"},
    {"name":"helianthus_runtime_restart","surface":"ordinary","registration_profile":"runtime_enabled","availability_condition":"runtime service present","implementation_source":"mcp/runtime_control.go"},
    {"name":"helianthus_runtime_start","surface":"ordinary","registration_profile":"runtime_enabled","availability_condition":"runtime service present","implementation_source":"mcp/runtime_control.go"},
    {"name":"helianthus_runtime_status_get","surface":"ordinary","registration_profile":"runtime_enabled","availability_condition":"always: NewServer","implementation_source":"mcp/server_tools.go"},
    {"name":"helianthus_runtime_stop","surface":"ordinary","registration_profile":"runtime_enabled","availability_condition":"runtime service present","implementation_source":"mcp/runtime_control.go"},
    {"name":"helianthus_runtime_status_get","surface":"ordinary","registration_profile":"semantic_disabled","availability_condition":"always: NewServer","implementation_source":"mcp/server_tools.go"},
    {"name":"semantic_v1_snapshot_get","surface":"ordinary","registration_profile":"semantic_disabled","availability_condition":"shared semantic provider absent; discovery remains configured","implementation_source":"mcp/semantic_snapshot.go"},
    {"name":"helianthus_runtime_status_get","surface":"ordinary","registration_profile":"semantic_enabled","availability_condition":"always: NewServer","implementation_source":"mcp/server_tools.go"},
    {"name":"semantic_v1_snapshot_get","surface":"ordinary","registration_profile":"semantic_enabled","availability_condition":"shared semantic provider present","implementation_source":"mcp/semantic_snapshot.go"},
    {"name":"helianthus_runtime_status_get","surface":"ordinary","registration_profile":"target_outback","availability_condition":"always: NewServer","implementation_source":"mcp/server_tools.go"},
    {"name":"modbus_v1_outback_axs_status_get","surface":"ordinary","registration_profile":"target_outback","availability_condition":"target/uncomposed structural provider; not a production enablement claim","implementation_source":"mcp/outback_axs_v1.go"}
  ]
}
```

## Current default registration contract

This emitted snapshot covers default registration. Optional driver registrations retain their separately scoped contracts.

```json
[
  {
    "name": "helianthus_runtime_status_get",
    "description": "Get the status of the gateway process and of its adapter link.",
    "inputSchema": {
      "additionalProperties": false,
      "type": "object"
    }
  }
]
```
