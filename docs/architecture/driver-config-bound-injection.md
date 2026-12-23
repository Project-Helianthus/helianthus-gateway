# Driver-owned configuration-bound injection

Status: application contract for issue
[#1101](https://github.com/Project-Helianthus/helianthus-gateway/issues/1101),
a partial slice of
merged PR [#1033](https://github.com/Project-Helianthus/helianthus-gateway/pull/1033)
following review of
merged PR [#1088](https://github.com/Project-Helianthus/helianthus-gateway/pull/1088).
This specifies the seam; it does not claim that every existing mutation path
implements it or expose a public lifecycle/configuration service.

## Native contract and scope

The public native contracts remain authoritative:

- [B524 protocol](https://github.com/Project-Helianthus/helianthus-docs-ebus/blob/main/protocols/vaillant/ebus-vaillant-b524.md)
- [B524 register map](https://github.com/Project-Helianthus/helianthus-docs-ebus/blob/main/protocols/vaillant/ebus-vaillant-b524-register-map.md)
- [B524 namespace invariants](https://github.com/Project-Helianthus/helianthus-docs-ebus/blob/main/architecture/b524-namespace-invariants.md)

This application seam adds no protocol interpretation, register, public bound
value, or native write authority. The Vaillant driver owns identity, native
bound resolution, encoding, qualification and admission. GraphQL projects the
resolved result. Protocol-neutral promotion remains owned by SemReg.

## Resolution and application inputs

The J18 native seam is
`internal/vaillant/systemconfig.ResolveDHWBivalenceBound(ControllerIdentity)`.
Its identity input contains `EID`, `SoftwareRaw`, `HardwareRaw`, `APIVersion`
and `Revision`. The driver obtains identity from already-held atomic registry
snapshots. `ControllerIdentityFromSnapshot` trims the raw software/hardware
fields and trims and uppercases the EID; it does not supply API qualifiers.
The existing poller likewise leaves API qualifiers absent. Resolution must
never acquire or refresh identity on the bus, guess missing qualifiers, or
substitute another controller family's profile.

The application composition passes the driver's resolved `ConfigBound` in
`SystemStatus.Config.DhwBivalenceBound` through the semantic provider:

1. The eBUS driver module resolves the bound from the identity of the discovered
   controller and publishes it in its system view. It retains the discovered
   controller address and selects its registry snapshot through that address;
   it must not switch to regulator-priority selection.
2. `LiveSemanticProvider.SetSystem` (or `SetSystemFromCache`) receives that
   snapshot. Its config retains `MinC`, `MaxC`, `Source`, `Reason`, `Profile`
   and `NarrowedOnly`, plus the internal `ControllerAddress` and
   `ControllerRegistryIdentity` for compatibility
   mutation routing; cloning preserves the optional bound by value.
3. The `system` field of the driver's `ebusreg` view projects the bound that
   the driver published. The gateway has no GraphQL resolver for it.
   `Builder.SetSemanticProvider` installs the provider for the shared graph
   and its snapshot.

The existing provider input is a complete `SystemStatus` snapshot with an
optional bound, not a raw identity or an instruction to resolve one. This
contract introduces no additional exported provider method. Without an
installed semantic provider, the builder uses `staticSemanticProvider`, whose
`System()` is nil. With a system snapshot but no bound, both bound aliases
return null in GraphQL; MCP omits the bound field, including before first
resolution. Absence must not be replaced by a zero-valued bound or interpreted
as unrestricted writes. A missing provider is distinct from a driver-resolved
unmatched-controller policy bound.

A GraphQL write is a call of the driver's `set_system_config` method through
`ebusreg_call`, with the field name and the raw value as arguments. The driver
resolves the bound against its current retained identity and validates before
native I/O; a previously displayed bound is not write authorization. The
gateway's GraphQL package holds no write path of its own, so it neither
resolves an identity nor validates a bound. The driver captures the controller
address and the raw registry identity with the bound as internal metadata,
without adding a public projection field.

## Sole regulator-address owner

`internal/vaillant/systemconfig` is the sole application owner of the canonical
regulator target priority used for registry-based identity selection and config
routing. This priority does not replace the driver's discovered-controller
selection described above.
The current priority is `0x15`, `0x35`, `0x75`, `0xF5`, `0x76`, `0xF6`.
Consumers must obtain this policy from that owner without a second literal
list, independent reordering, or identifier-prefix scan. The owner must not
expose mutable shared storage. Address selection does not qualify a controller
or permit cross-domain register access.

`ControllerIdentityFromRegistry` consumes an object implementing
`LookupEntrySnapshot(byte) (registry.DeviceEntrySnapshot, bool)` and takes the
first snapshot in this priority order. No snapshot interface or no matching
entry yields an empty identity and the native unmatched policy. This identity
fallback must not be confused with the missing resolved-bound input described
above. Native routing and admission checks still apply independently.

## Value types

GraphQL keeps no second representation of the native
`systemconfig.ValueType` and no table of field specs. The specs and their
encoding belong to `systemconfig` and the driver.

## Decision-D and compatibility invariants

The released unmatched-controller policy remains the inclusive `[-20, 50]`
window for the `set_system_config` field `dhw_outdoor_bivalence_temperature_limit`
(OP02 GG00 RR0001). Only a found, qualified, finite, ordered native
profile bound may narrow that window through intersection. An empty
intersection, invalid or unqualified bound, unknown register or unmatched
identity retains the conservative policy with its existing reason. A profile
match alone never qualifies an installation. `NarrowedOnly` remains true for
accepted profile evidence even when intersection leaves the endpoints unchanged.
Other fields retain their existing bounds and codecs.

Preserve the G03 projection aliases and their null behavior:

| Public fields | Shared supplied value |
| --- | --- |
| `dhwBivalencePointBound`, `dhw_outdoor_bivalence_temperature_limit_bound` | `DhwBivalenceBound` |
| `minC`, `min_c` | `MinC` |
| `maxC`, `max_c` | `MaxC` |
| `narrowedOnly`, `narrowed_only` | `NarrowedOnly` |
| `source`, `reason`, `profile` | corresponding bound metadata |
| `dhwBivalencePoint`, `dhw_outdoor_bivalence_temperature_limit` | existing measured/configured value |

Empty reason/profile strings project as null in GraphQL and are omitted in MCP.
The whole bound is likewise null in GraphQL and omitted in MCP when absent,
including before first resolution. MCP conversion preserves bound values with
these surface-specific absence rules and existing executable MCP/GraphQL parity,
as documented in the public [GraphQL contract](https://github.com/Project-Helianthus/helianthus-docs/blob/main/api/graphql.md)
and [MCP contract](https://github.com/Project-Helianthus/helianthus-docs/blob/main/api/mcp.md).
All MCP namespaces remain pre-stable; this document grants no stability promise
or new namespace.

Native source admission, qualification, domain isolation, payload validation,
write/readback verification and replay protections remain unchanged. Retain
native evidence alongside projected fields. Partial failures must preserve
unaffected last-known-good state. Evidence labels Proven, Hypothesis and Unknown
describe evidence confidence separately from qualification; a projected bound
is neither physical evidence nor an admission decision.

## Provisioned implementation boundary

The query publication path carries a resolved bound, and the GraphQL package
has no field specs, no regulator-address list and no native resolver call. It
keeps `ConfigBound` as an alias of the native type for the system snapshot.
`cmd/gateway` still composes GraphQL writers that no schema field reads; their
removal is a separate change.
