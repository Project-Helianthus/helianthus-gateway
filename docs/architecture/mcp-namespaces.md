# MCP namespaces

Every MCP tool the gateway registers belongs to exactly one namespace, and every
namespace has one owner. A tool name is the namespace prefix followed by
snake_case tokens that describe the behaviour of the tool. Before 1.0 no name is
stable, so there is no separate namespace for unfinished tools: a tool is
registered under its owner's namespace or not at all.

Renames are applied directly in one wave with every caller. There is no alias,
forwarding name or deprecation window: a previous name is an unknown tool.

## Namespaces

| Prefix | Owner | Contents |
| --- | --- | --- |
| `driver_` | shared runtime tree | generic driver member reads and method calls |
| `modbus_v1_` | protocol-native: Modbus | device-family status reads that the gateway composes no provider for |
| `semantic_v1_` | protocol-neutral semantic | semantic reads that do not depend on the transport that produced the data |
| `helianthus_v1_` | host | gateway-owned operator tools; none is registered |
| `helianthus_runtime_` | host: runtime control | driver lifecycle reads and requests, and the status of the gateway and of its adapter link |

No other prefix is admitted, and no tool name contains `experimental`.
[The namespace plan test](../../mcp/tool_namespace_plan_test.go) enforces both
rules over every tool registered by any profile of
[the inventory test](../../mcp/tool_inventory_test.go), checks that this page
lists exactly that set, and checks that every tool name the gateway dispatches
on is a registered tool.

## Operation identifiers are not tool names

An evidence contract may name the native operation that produced a sample, for
example `eebus.v1.features.data.get`. That string is an operation identifier
inside the contract, not a tool name, and keeps its dotted spelling. A caller
reads the sample through the driver namespace that serves the operation, here
the method `features_data_get` of `eebusreg`, called with `driver_method_call`.

## One way to each eBUS value and call

No namespace belongs to eBUS. An eBUS value or call is a member of the eBUS
driver namespace `ebusreg`, reached with the `driver_` tools:

- Values are `query.*` attributes, read with `driver_member_get`: for example
  `query.system`, `query.devices` with its planes and methods,
  `query.boiler_status`, `query.schedules`, `query.bus_summary`,
  `query.bus_messages`, `query.bus_periodicity`,
  `query.bus_identification_evidence`, `query.bus_protocol_specimens`,
  `query.watch_summary` and `query.vaillant_regulator_capability`.
- Calls are methods of the controller node, called with `driver_method_call`:
  `invoke` for one method of one device, the `set_*` writes, the `standard_*`
  standard-service methods and the `vaillant_*` service and live-monitor
  methods.

Manual `invoke` requires explicit `intent` and a boolean `allow_dangerous`.
`READ_ONLY` accepts only known methods classified as read-only. `MUTATE`
requires `allow_dangerous=true` and a non-empty `idempotency_key`. An
identical mutation under the same key replays the prior result without another
dispatch. Reusing the key for a different mutation is refused.

No tool captures several `query.*` values as one snapshot. See
[Driver members](#driver-members) for what a `cut` holds.
`helianthus_runtime_status_get` reports the gateway process and adapter link.

## Semantic reads

The protocol-neutral reads are the `semantic_v1_*` tools. When a shared SemReg
runtime tree is attached, the MCP graph reads serve resource listings,
traversal, lens results and the element catalog. They use SemReg graph rules
ENT-2, TRV-1 through TRV-7 and API-1 through API-5; native registry data is not
part of these graph reads.

## Driver members

With a shared SemReg runtime tree attached, `driver_namespaces_list` lists
every namespace a driver declares in namespace-key order, each with all its
instances in instance-key order, including instances with no members. It takes
no arguments. The response includes the capture's installation node ID as
`root`, even when the roster is empty. To start listing an instance's members,
pass `root` as `node` to `driver_members_list` with that namespace and instance.

`driver_members_list` lists the members of one namespace by `instance` and
`node`, optionally by `kind`, with the member `key`, kind, access mode and typed
descriptor, in stable order. An entry of kind `node` includes the child node ID
as `node`. Pass it to `driver_members_list` to continue walking the tree.
`page_size` is the caller's. Each answer carries
the `cut` it is pinned to and a `next` token while more remain; send both back
as `cut` and `page_token` to continue. The cut is released with the last page.
Instances of several namespaces share a node, so a page holds only the
requested namespace's members and may hold fewer than `page_size`, or none, while
`next` is set. A token from another cut is refused, and an undeclared namespace instance is a
dangling reference. Listing starts no bus request.

`driver_member_get` reads the
published value and typed tree descriptor without issuing a bus request.
The `key` is the shared `MemberKey` object: `namespace`, `instance`, `node`
(the canonical tree node ID), and `local`.

`driver_method_call` takes the same `key` for native methods and accepts the
optional base64-encoded `input` defined by the declaring method. The outcome
preserves the method's encoded result and any rejection reason. For a semantic
operation, supply the canonical tree `method` key and its SemReg operation
`request` instead. The operation result is returned unchanged, including
`compound_execution` when present.

Both tools accept an open listing `cut`. Without it, each request captures
its own cut. Finish the listing to release the shared cut.

A shared cut holds a native value only when the driver reports a revision with
it. The `ebusreg` `query.*` members report none: `driver_member_get` reads each
from the driver at call time and answers with `pinned` false, also on a shared
cut. Separate reads can therefore come from different polling cycles. The
`status` `changed` says that the value differs from the one seen when the cut
was opened.

GraphQL serves the same members under names derived from each namespace; see
[the control-plane composition](http-control-plane-composition.md#driver-namespaces-in-graphql).
Event streams are served there only.

## Registered tools

The target name equals the current name unless the row says otherwise.

| Tool | Namespace | Target name |
| --- | --- | --- |
| `driver_namespaces_list` | `driver_` | `driver_namespaces_list` |
| `driver_members_list` | `driver_` | `driver_members_list` |
| `driver_member_get` | `driver_` | `driver_member_get` |
| `driver_method_call` | `driver_` | `driver_method_call` |
| `helianthus_runtime_get` | `helianthus_runtime_` | `helianthus_runtime_get` |
| `helianthus_runtime_list` | `helianthus_runtime_` | `helianthus_runtime_list` |
| `helianthus_runtime_restart` | `helianthus_runtime_` | `helianthus_runtime_restart` |
| `helianthus_runtime_start` | `helianthus_runtime_` | `helianthus_runtime_start` |
| `helianthus_runtime_status_get` | `helianthus_runtime_` | `helianthus_runtime_status_get` |
| `helianthus_runtime_stop` | `helianthus_runtime_` | `helianthus_runtime_stop` |
| `modbus_v1_outback_axs_status_get` | `modbus_v1_` | `modbus_v1_outback_axs_status_get` |
| `semantic_v1_catalog_get` | `semantic_v1_` | `semantic_v1_catalog_get` |
| `semantic_v1_lens_get` | `semantic_v1_` | `semantic_v1_lens_get` |
| `semantic_v1_resources_list` | `semantic_v1_` | `semantic_v1_resources_list` |
| `semantic_v1_snapshot_get` | `semantic_v1_` | `semantic_v1_snapshot_get` |
| `semantic_v1_traverse` | `semantic_v1_` | `semantic_v1_traverse` |
