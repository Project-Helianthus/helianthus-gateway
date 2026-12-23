# eBUS raw-evidence ownership inventory

Status: current-code inventory after the native stores left the gateway.
The [original inventory #1097](https://github.com/Project-Helianthus/helianthus-gateway/issues/1097)
is historical context.
Refs [parent #1021](https://github.com/Project-Helianthus/helianthus-gateway/issues/1021);
this partial slice does not close the parent or complete driver-owned writers.

## Evidence boundary and entry points

The [runtime/driver contract](runtime-driver-provider-contract-v1.md) assigns
native evidence to the driver. The stores, their construction and their observer
wiring live in the eBUS driver module. The gateway hosts drivers; eBUS is a
southbound driver.

The delivered public contract from docs #639 is
[runtime-driver-lifecycle.md, S7: retained eBUS evidence and deferred store move](https://github.com/Project-Helianthus/helianthus-docs/blob/main/architecture/runtime-driver-lifecycle.md#s7-retained-ebus-evidence-and-deferred-store-move).
It requires process-scoped retained evidence, capture paused while unadmitted,
and original identity, provenance and age across STOP/START/RESTART. S7's
reserved `evidence` hook clause says the hook remains unimplemented and declaring
it fails registration. This is not an available descriptor evidence hook.
The later #1021 move must preserve that contract. This inventory adds no
lifecycle API, recovery design, protocol interpretation, retention policy or
namespace.

Current entry is [main.go](../../cmd/gateway/main.go): `main` calls `run`, which
delegates to `runGatewayLifecycle` in
[gateway_run_lifecycle.go](../../cmd/gateway/gateway_run_lifecycle.go).
`runGatewayLifecycle` is the entry over the owners whose contracts are stated
in [gateway composition owners](https://github.com/Project-Helianthus/helianthus-gateway/blob/main/docs/architecture/gateway-composition-owners.md).

The process shell `gatewayProcessShell` in
[gateway_process_shell.go](../../cmd/gateway/gateway_process_shell.go) acquires
the run configuration, the runtime state, the
managed sidecars, the SemReg host with the eBUS driver instance and the runtime
control, and registers each release in one named shutdown sequence that runs
last in, first out. The API composition `gatewayAPIComposition` in
[gateway_api_composition.go](https://github.com/Project-Helianthus/helianthus-gateway/blob/main/cmd/gateway/gateway_api_composition.go)
takes the bus observability of that instance from the shell, installs the
read providers and starts the HTTP control plane. Driver unavailability can
leave the shell available.

The driver module constructs the bus, its transport generations, its observers
and its retained stores. The gateway process constructs only the host view:
`newOwnedHeatingObservability` in
[gateway_ebusreg_driver_connection.go](https://github.com/Project-Helianthus/helianthus-gateway/blob/main/cmd/gateway/gateway_ebusreg_driver_connection.go)
calls `NewOwnedBusObservabilityStore`, which holds gateway-owned state and
reads the native evidence from the driver instance.

## Current stores

The eBUS driver module owns every native store. The gateway holds
`BusObservabilityStore`, a host view without a collector: it keeps gateway-owned
state (transport runtime status, admission transitions, metric providers) and
reads the native evidence through `OwnedBusReadSource` in
[bus_observability_host.go](../../bus_observability_host.go).

Retention below describes current code, not a new STOP contract. In-memory data
has no implied process-restart durability.

| Store and owner | Retention / lifetime | Gateway read and public projection |
| --- | --- | --- |
| Raw identification exchanges: [the identification store](https://github.com/Project-Helianthus/helianthus-ebusgo/blob/main/engine/evidence/identification/store.go) of the engine. | Eight exchanges per target, at most 256 targets; the oldest exchange of a target is replaced. No TTL and no disk persistence. | `IdentificationEvidence` in [identification_evidence.go](../../identification_evidence.go) reads `BusIdentificationEvidence`; [identification_evidence_wiring.go](../../cmd/gateway/identification_evidence_wiring.go) feeds [MCP](../../mcp/identification_evidence.go) and [GraphQL](../../graphql/identification_evidence.go), raw and without qualification. |
| Recent messages, periodicity, busy time, warmup and the other aggregates: [the engine's store](https://github.com/Project-Helianthus/helianthus-ebusgo/blob/main/engine/bus_observability_store.go). | Configured capacities; the oldest message is overwritten. Metadata and length records, not a byte archive. | `Snapshot`, `RecentMessages` and `PeriodicitySnapshot` read `BusSnapshot`, `BusMessages` and `BusPeriodicity`; [bus_observability_provider.go](../../cmd/gateway/bus_observability_provider.go) maps them to [MCP bus tools](../../mcp/bus.go) and [GraphQL bus fields](../../graphql/bus_observability.go). `RenderPrometheus` appends the `BusMetrics` text. |
| Protocol specimen rings: [the specimen store](https://github.com/Project-Helianthus/helianthus-ebusgo/blob/main/engine/evidence/specimens/store.go) of the engine. | 32 specimens per family, 64 families maximum. No TTL and no disk persistence. | `ProtocolSpecimens` in [bus_observability_api.go](../../bus_observability_api.go) reads `BusProtocolSpecimens` for MCP. |
| Discovery evidence: [the discovery buffer](https://github.com/Project-Helianthus/helianthus-ebusgo/blob/main/engine/evidence/discovery/buffer.go) of the engine. | Bounded address entries with observation counts, not frame bytes. | No direct raw-byte export. Promotion here is discovery candidacy, not semantic qualification. |
| Watch values and read scheduling: [the shadow cache](https://github.com/Project-Helianthus/helianthus-ebusgo/blob/main/engine/shadow_cache.go) and [the read scheduler](https://github.com/Project-Helianthus/helianthus-ebusgo/blob/main/engine/semantic_read_scheduler.go) of the engine. | Bounded entries with generation, age, source and confidence. | Detached watch summaries through [watch_summary_provider.go](../../cmd/gateway/watch_summary_provider.go). |

The repository also keeps
[passive_transaction_reconstructor.go](../../passive_transaction_reconstructor.go)
and [active_passive_deduplicator.go](../../active_passive_deduplicator.go) for the
smoke runner in [smoke.go](../../smoke.go). The gateway command constructs
neither of them. Their windows and queues are transient and hold no evidence
history.

## STOP, retained age and provenance

The driver module fences withdrawal, stops its transport and replaces its
generations. The gateway neither constructs, clears, persists nor swaps the
native stores when the driver stops or restarts.
The host view has no worker and no close step; the gateway's shutdown sequence
closes no eBUS observer.

Pause means no further admitted capture, not destruction. Existing observation
times, specimen first/last seen, exchange session/sequence and raw bytes must
remain historical facts; a STOP timestamp or a later read cannot replace capture
time or imply qualification. Periodicity may age out on a read, and availability
may degrade as time passes. Thus a retained view need not be byte-identical in
all derived status fields while stopped. Never reset age by serving a snapshot.

| Delivered lifecycle decision | Constraint on remaining ownership migration |
| --- | --- |
| D1 | RESTART and START-after-STOP allocate a successor epoch after retirement/close proof. Retained old observer session IDs and per-key/cache epochs are not evidence of fresh source admission. Resolve their explicit mapping before enabling resumed writers. |
| D2 | One-time RUNNING seed only when control state is absent; disabled configuration wins. Corrupt/unreadable/unsupported control state keeps shell up and eBUS FAILED pending explicit repair. Retained raw data or a runtime-state hint cannot reopen acquisition. |
| D3 | START/STOP are idempotent by desired state; RESTART executes. Accepted desired state/revision is separate from observed completion. No lifecycle receipts, idempotency keys or completed-operation ledger; this does not delete native evidence or D5 recovery material. |
| D4 | No G5 principal/authority checks before 0.9; ordinary MCP control is planned. Preserve unrelated native-write/invoke/session safeguards. Raw evidence ownership conveys no write authority. |
| D5 | Gateway service writes ahead and uses gateway-owned semhub export/restore hooks for service-routed state. This does not make raw rings durable, invent a lifecycle-only eBUS asset, or redesign SemReg recovery. Restored history cannot authorize current capture; unresolved recovery/admission fails closed. |

Evidence grades Proven/Hypothesis/Unknown describe support for a claim;
qualification/admission is a separate axis. Raw capture and discovery promotion
alone establish neither. Public native contracts remain authoritative, including
[runtime-state hint versus current admission](https://github.com/Project-Helianthus/helianthus-docs/blob/main/architecture/runtime-state.md).
The public [native identification contract](https://github.com/Project-Helianthus/helianthus-docs-ebus/blob/main/architecture/ebus-standard/03-identification.md)
requires preservation of raw bytes and diagnostics. Byte layouts in the table
describe current observer storage, not new wire or decoding requirements.

## Boundary after the move

The eBUS driver creates and mutates its identification, message, specimen,
periodicity, discovery and passive-window state; gateway shell consumers keep
detached read access across unavailability. Durable runtime-state persistence
remains a gateway facility. The accepted [S7 evidence-hook clause](https://github.com/Project-Helianthus/helianthus-docs/blob/main/architecture/runtime-driver-lifecycle.md#s7-retained-ebus-evidence-and-deferred-store-move)
reserves `evidence` and rejects its declaration; it does not provide a usable
read-view or capture hook.

B503 has a separate session owner and request-time history reads in
[mcp/vaillant_b503.go](../../mcp/vaillant_b503.go); it is not an additional
generic retained raw ring. Native registry evidence, semantic caches and
source-selection or runtime state are adjacent owners.

## Checks

The [host tests](../../bus_observability_host_test.go), the
[bus parity tests](../../cmd/gateway/bus_graphql_parity_test.go) and the
[bus view parity tests](../../cmd/gateway/gateway_bus_view_parity_test.go)
compare the gateway's read surface with an independent
[synthetic reference](../../cmd/gateway/synthetic_bus_reference_test.go). The
engine's store tests live in `helianthus-ebusgo`. None of them is hardware
evidence.
