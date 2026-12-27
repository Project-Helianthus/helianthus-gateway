# Bidirectional driver registration and northbound hooks

This page covers [issue #1230](https://github.com/Project-Helianthus/helianthus-gateway/issues/1230),
part of [parent #1125](https://github.com/Project-Helianthus/helianthus-gateway/issues/1125):
how a driver declares its direction and hooks, what the gateway binds for them
and how an output reads SemReg. It supersedes the **M39 planning entry** for
bidirectional registration. Nothing is stable before Helianthus 1.0.

The registry and hook surfaces described here are implemented in
`internal/runtimecontrol` and `cmd/gateway/gateway_driver_hooks.go`. They are
not an operation router, and they do not decide who persists Portal selection.

## Authoritative boundaries

Read this extension with the final amendments in the public
[runtime driver lifecycle contract](https://github.com/Project-Helianthus/helianthus-docs/blob/main/architecture/runtime-driver-lifecycle.md)
and the gateway
[driver/provider contract](https://github.com/Project-Helianthus/helianthus-gateway/blob/main/docs/architecture/runtime-driver-provider-contract-v1.md).
The final G5 D1–D5 decisions take precedence over superseded examples in the
provider contract. G5 D1–D5/O8 remain unchanged and retain their existing owners;
this page defines no alternative recovery, control or storage service.

| Owner | Responsibility retained |
| --- | --- |
| Native driver/adapter | Acquisition, discovery, qualification, decoding, native endpoint lifecycle, native retry, ACK/readback and raw evidence beside interpretation. |
| SemReg and its public contracts | Protocol-neutral identity, publication, evaluation, selection, conflict, causal context and projection loss. |
| Gateway G5 composition | Frozen catalog, existing desired/observed lifecycle, source ownership, admission fencing, bounded cleanup and recovery. |
| Output implementation | Target contract validation, endpoint resources, projection/reporting and close proof; eeBUS output remains in `helianthus-eebusreg`. |
| Portal | Presentation and explicit selection intent, without defining native meaning or target eligibility. |

Native protocol facts require the public native owner's contract before semantic
mapping. This design introduces no wire facts or new family mappings. Proven,
Hypothesis and Unknown are evidence labels, separate from qualification,
promotion, freshness, runtime admission and physical acceptance. A connected
peer, readable candidate or accepted descriptor cannot upgrade any of them.
A family-local provider port is not the common production Provider interface
and is not a live gateway integration.

## Descriptor, registration and hooks

A descriptor states its direction: exactly `southbound`, `northbound` or
`both`. Direction describes supported roles; it grants no publication,
forwarding or native-write authority. Disposition, durable desired state,
observed lifecycle and effective capabilities remain separate.

| Direction | Permitted declaration | Must remain absent or withheld |
| --- | --- | --- |
| `southbound` | Native acquisition and explicitly owned semantic sources; empty owned-source sets remain legal for lifecycle-only drivers. | The `output` hook and target-publication claims. |
| `northbound` | Output declarations consuming detached SemReg reads. | Acquisition publisher or invented source ownership merely to satisfy a nonempty-source assumption. An empty owned-source set is valid. |
| `both` | Independently declared acquisition sources and outputs with explicit provenance and conflict rules. | Implicit input-to-output forwarding, reflected input promotion, self-selected native routes and the `output` hook. |

A descriptor retains its canonical `DriverID`, configured disposition, exact
sanitized `NativeContractRef`, typed lifecycle adapter and exclusively owned
`SourceID` set. Source identity comes from configured ownership, not source
count, array position, display ID, family label, endpoint location or discovery
order. Driver identity, source identity, epoch, driver generation, native
connection generation, asset, binding and capability identity are distinct.

### Hook declarations

A hook declaration is a name and a version.

| Name | Admitted | Gateway surface |
| --- | --- | --- |
| `semantic` | version `1`, once, any direction | The host runtime the driver publishes through. It is not a second publication hub. |
| `mcp` | version `1`, once, any direction | The namespaces of the host tree that the MCP tools and GraphQL read. |
| `setup` | version `1`, once, any direction | Calls one native procedure on an instance or transport node. A device node is refused before the procedure is prepared. |
| `portal` | version `1`, once, any direction | Publishes, withdraws and reads contribution manifests of one driver generation. |
| `evidence` | version `1`, once, any direction | Reads one native attribute of the host tree. |
| `output` | version `1`, alone, northbound only | None. Admitting it publishes nothing; start, stop and health stay with the driver manager. |

A descriptor may declare any subset of the first five names, or none. An unknown
name, another version, a repeated name, `output` on `southbound` or `both`, and
`output` beside another name reject the registration. A rejection installs no
partial catalog, invokes no factory and preserves the existing valid catalog and
last-known-good state. Caller mutation cannot change the frozen registry.
List/get return coherent detached reads sorted by DriverID, without acquisition.

Declaring a name binds nothing by itself. The host binds the surfaces with
`BindHookSurfaces`, which refuses `output`, an unknown name and a surface that
answers to another name, and then keeps the previous surfaces. `ResolveHook`
returns a bound surface only for a reserved name that the driver declared.
`bindGatewayDriverHooks` builds the gateway's surfaces; without a Portal
contribution registry the `portal` name stays unbound. The running gateway also
publishes the Portal page of each running hosted instance whose driver describes
one, and withdraws it when the instance stops.

### Semantic outputs

SemReg defines an output as `SemanticOutput`:
`StartOutput(ctx, SemanticInput, ScopedOperations)`. An output takes its
semantic data from SemReg only. Qualification alone never keeps otherwise
eligible input from `StartOutput`; the target's own guards, including freshness
and availability, still govern what it delivers.

The peer driver of `helianthus-eebusreg` starts its output this way
(`driver/output/base/output.go`). The output captures one read cut and then
resumes from its cursor until its context ends, and captures again when the
resume asks for a resync. Each committed cut is applied on its own. A lens read
failure records a loss and applies nothing from that cut; a capture failure ends
the output.

## Outputs within the existing lifecycle

| Lifecycle transition | Required output behavior |
| --- | --- |
| Registered, disabled or desired STOPPED | No allocation, subscription, reporting or forwarding from registration/list/get alone. Existing G5 bootstrap policy is unchanged. |
| STARTING | Complete recovery before effects; stage output without public eligibility. A late preparation result is discarded and its resources aborted, not installed. |
| RUNNING | Only selected, explicitly published and admitted target projections may report; source capabilities need their own qualification and admission. |
| DEGRADED/BACKOFF | Withhold affected publication, report truthful reasons and retain valid sibling/last-known-good data under original aging; retry never grants authority. |
| STOPPING or failure fence | Reject queued callbacks immediately. Independently retire semantic source paths, if any, and cancel/drain/close output/native resources. Neither obligation waits for the other's success. |
| STOPPED | Require settled retirement/control and proven close. No callback from the stopped generation can publish or reactivate an endpoint. |
| RESTART or START after completed STOP | Final D1 requires old-epoch retirement, settled control and proven close, then exactly one new epoch/reservation. Do not reuse the retired epoch or infer succession from a larger generation. |
| Unconfirmed close or cleanup exhaustion | Retain separate obligations and budgets, withhold the affected path, quarantine uncertain ownership and block successor admission. Never claim STOPPED or erase pending work. |

Keep D2 fail-closed bootstrap/load/repair behavior and its sole durable writer.
D3 keeps desired RUNNING/STOPPED, the eight observed states, optimistic revision
checks, finite in-flight work and list/get readback; no lifecycle receipts,
client idempotency store or completion claim is added. D4 keeps ordinary MCP
lifecycle access without a new principal/kernel-operator authorization gate.
No new authorization gate is introduced before 0.9. Native-write and existing
eeBUS safeguards remain. D5 restores exact accepted/pending recovery material
before admission and retains verified compaction, independent obligations and
original bounded budgets. Output hooks cannot bypass or duplicate that path.

## Sole semantic read and truthful projection loss

Every semantic output reads accepted SemReg snapshots through the
[shared snapshot-read contract](https://github.com/Project-Helianthus/helianthus-docs/blob/main/api/semantic-snapshot-read.md).
Native diagnostics may retain native evidence but are never an alternative
semantic read source. No native registry fallback, shadow semantic cache,
on-demand acquisition or target-specific reinterpretation may fill missing data.

Capture selected assets once at a coherent read point, with the pack catalog
and one evaluation context. Preserve per-asset snapshot IDs and all revision
components; there is no global SemReg revision. Snapshot, evaluation, selection
and projection for one asset must bind exactly the same revisions and exact
candidate revisions. Mixed revisions fail the read with conflict; a later
publication cannot mutate the detached view. Preserve public-safe provenance,
source/epoch/generation, fences, retired tombstones and evidence access markers;
raw evidence bodies stay native-owned.

A missing/withheld asset carries an explicit disposition; it does not erase a
readable sibling. Unsafe source snapshots are withheld as whole asset entries,
not edited and relabeled as intact snapshots. Preserve exact zero, false and
absent values distinctly. Partial publication retains omitted valid fields and
their original age; retained history never becomes current admission evidence.
Unsupported target fields, ambiguity, stale/unavailable candidates and unknown
mappings produce explicit losses or withholding under the owning projection
contract. Do not invent loss/error codes, select a substitute source or silently
truncate. An eeBUS inbound Unknown cannot become qualified support by reflecting
it through an output.

## Source/sink conflicts and echo prevention

A source may own acquisition while a sink owns a target endpoint. Neither role
owns the other's semantics. Evaluate conflicts before forwarding or exposure:

| Situation | Decision and expected rejection/loss |
| --- | --- |
| Two drivers claim one SourceID, or conflict with hub ownership | Refuse the entire registration before effects; no ownership transfer. A contributor source that the asset's owner declares with the asset is not a conflict; an undeclared claimant still is. |
| Two outputs claim one output binding | Refuse the second claim; no last-writer-wins endpoint. A descriptor names no output binding, so the registry does not check this: the output implementation does. |
| Several candidates describe one fact | Preserve alternatives/conflict and SemReg presentation policy; an unresolved projection is withheld with explicit loss, not selected by source count or display ID. |
| Multiple possible native operation routes | Keep operation routing outside this slice; existing admission fails closed on ambiguity. Presentation selection never chooses a route. |
| Bidirectional output returns as an acquisition observation | Preserve genuine native evidence and ancestry; do not relabel the output as independent qualified evidence or automatically derive another command. |
| Incoming causal path re-enters the receiver | `echo_suppressed`, no I/O and unchanged incoming context. This check precedes hop-capacity rejection when both apply. |
| New receiver would exceed causal budget, or context expires | No derived intent; preserve truthful observations with their quality. Keep the owning causal validation result. |
| Same correlation/operation already admitted, throughout its tombstone lifetime | `echo_suppressed`, no duplicate output, including after the echo window ends and before the operation deadline. Only ancestry echo suppression is window-bounded. |
| Same value in a separate admitted intent with new identity/correlation | Value equality alone is no rejection; existing authority, preconditions, route and deadline still apply. |

Use the provider contract's SemReg `CausalContext`: preserve Origin, correlation,
optional parent, expiry and ordered entered-receiver Path. Internal A starts
`[A]/1`; external ingress starts `[]/0`. Egress does not increment. On ingress,
validate the context, check receiver re-entry, check budget, then append the
receiver and increment atomically before processing. Rejection changes neither
path nor correlation. The maximum is eight hops; operation echo windows must be
positive and at most 300 seconds. Retain correlation tombstones through the later
of operation deadline or dispatch plus echo window, with clock uncertainty.
An already-admitted correlation/operation remains rejected as `echo_suppressed`
with no I/O throughout that tombstone lifetime, including after the echo window
ends. Only the ancestry clause for the output binding and operation definition
is bounded by the echo window; duplicate suppression is not.
Unknown/missing ancestry cannot be reset into a new origin to enable forwarding;
withhold derived output until the existing causal contract can validate it.

This specifies boundary behavior only. There is no operation router, automatic
feedback controller, new authority decision or new native write path here.

## Portal selection versus explicit publication

Follow the
[Portal endpoint lifecycle](https://github.com/Project-Helianthus/helianthus-matterreg/blob/main/docs/PORTAL_ENDPOINT_LIFECYCLE.md).
Discovery and direction declarations only expose options. Portal selection
records publication intent, separately from endpoint/fabric state. Selection
alone must not allocate, commission, report, choose a native route or make
Unknown evidence eligible. An explicit publication transition must verify that
intent, target eligibility, current lifecycle admission and valid endpoint
restoration/allocation before exposure. This is an admission condition, not a
new authorization gate or a public publish API.

Keep unselected, withheld, eligible and published as target design states,
separate from G5 desired/observed state. Restart, UI refresh and incoming values
do not promote withheld to published. Deselection stops active publication and
reporting while retaining native evidence and inactive endpoint identity where
the target contract permits. Re-selection requires renewed admission; no
substitute target is silently selected. Missing/corrupt/conflicting identity
state withholds affected publication without guessing a replacement. Existing
valid siblings and legitimate shared node state survive. Endpoint/fabric
identity and commissioning remain target-owned; a selection flag never proves
commissioning. This page chooses no persistence owner, store or operation
router. The Matter binding's readiness denial is its own.

Existing eBUS MCP envelopes, deterministic ordering/hashes, schema/output goldens,
invoke intent/safety/idempotency checks and executable MCP/GraphQL parity remain
unchanged. No new namespace or lifecycle GraphQL surface is created. Existing
`core_stable` classifications do not promise namespace stability before 1.0.

## Synthetic-peer acceptance specification

These are manual design vectors and future implementation-test obligations,
not executed runtime tests. Use in-memory synthetic acquisition and output peers
with independent expected traces and counters; never listeners or real peers.
Each rejected case must assert zero endpoint exposure, no forwarding and no
unrelated-state mutation as applicable. Target losses use the owning projection
report rather than successful fabricated values.

| ID | Synthetic stimulus | Expected trace, rejection or loss |
| --- | --- | --- |
| BR-01 | Source-only thermal-family peer with no hooks | Descriptor is role-consistent; only qualified admitted source publication is possible. Output attempts are refused; no endpoint exists. Registration acceptance requires all S0 prerequisites. |
| BR-02 | Sink-only infrastructure-family peer with empty source set | Empty source set is valid; no invented semantic source. A declared `output` hook is admitted alone and publishes nothing; the output stays unexposed until explicit publication and admission. |
| BR-03 | Bidirectional energy-family peer with disjoint owned source and output binding | Role consistency permits the registration, not forwarding authority. The output consumes only a detached snapshot; reflected ancestry is suppressed rather than republished as fresh independent evidence. |
| BR-04 | Source-only plus output hook; separately sink-only plus acquisition claim | Each contradictory descriptor rejects the batch before factories, declarations or endpoint calls; valid prior catalog remains. |
| BR-05 | Duplicate source owner; separately a repeated `output` hook | Each rejects the whole batch with zero effects; no display-ID/count tie-break. |
| BR-06 | Unknown direction, hook name or version; disabled invalid descriptor | Each rejects before effects, including disabled entries; no partial install. |
| BR-07 | Mutate caller descriptor after freeze; permute registration order | Frozen list/get unchanged, sorted and coherent; no factory calls. |
| BR-08 | STOP while a callback is queued, then deliver it after STOP and after successor START | Fence precedes drain; callback remains rejected in both deliveries. Old output cannot report or revive; history and healthy sibling remain. |
| BR-09 | Late prepare or activation result from a canceled correlation | Reject installation, abort its exact resource owner and record truthful close; no exposed endpoint. |
| BR-10 | Block semantic cleanup while close can progress; reverse the block | Each independent obligation progresses. STOPPED appears only when both settle; no sibling loss or overlapping successor. |
| BR-11 | Close timeout, then repeated wake/recovery | Unconfirmed close retains quarantine and original budget; no guessed proof, renewed budget or successor endpoint. |
| BR-12 | Completed STOP then START, or RESTART with duplicate wakes | One new epoch/reservation after retirement and close. Old callbacks remain invalid, new-epoch cursors follow G5, and desired state follows the final D1/D3 rules. |
| BR-13 | Publication changes after read capture; separately splice one revision | Captured output remains detached; spliced snapshot/evaluation/projection is rejected, not repaired by native acquisition. |
| BR-14 | Partial source update, unavailable sibling and retained old observation | Keep unaffected fields with original age; unavailable/lost items are explicit. No unknown-to-zero conversion or historical admission. |
| BR-15 | A to B to C to A, with receiver re-entry and full budget together | Path evolves only on ingress; A rejects `echo_suppressed` first with no I/O or mutation. |
| BR-16 | Expired/over-budget context; missing ancestry; separately redeliver an already-admitted correlation/operation after the echo window ends but before its later operation deadline, and again through tombstone expiry including clock uncertainty | No derived command for invalid context or missing ancestry. Keep truthful observation; each duplicate during the full tombstone lifetime returns `echo_suppressed` with no I/O or redispatch. Only ancestry echo suppression is window-bounded. A separate same-valued newly admitted intent is not rejected merely by value. |
| BR-17 | Discover/select while target evidence is Unknown, then refresh/restart | Withheld reason remains visible; zero endpoint allocation/publication/commissioning. Selection does not supply evidence. |
| BR-18 | Future admitted target deselects/reselects; identity restore is corrupt | Withdraw active reporting, retain permitted inactive identity and sibling state; corrupt restore withholds rather than reallocates or commissions. |

Future identity tests must independently vary DriverID, output-binding identity,
source epoch, driver generation and lifecycle correlation, using the active
reference as an independent oracle: each variant catches production removal of
that exact callback comparison. Acquisition ownership tests independently vary
SourceID and its configured owner; each catches the corresponding ownership-check
removal. Snapshot tests independently vary AssetID, capability instance,
SnapshotID, each of semantic/identity/facts/services/capabilities revision
components, and candidate ID/revision; each catches omission of that exact
binding comparison. Vary native connection generation separately from driver
generation to catch their conflation. Source count and display-ID changes must
leave identity unchanged. These are reasoned mutant mappings only; no mutant
kills or implemented test coverage are claimed here.

## Review

Manual acceptance reviews capability declarations, hook effects, every state
transition, conflict/echo ordering, source/read ownership, selection/publication
separation, losses and all BR examples against the contracts linked above.
Public links identify owner files on `main`; they are not frozen dependency
references. No sibling output is a build dependency. Synthetic-peer execution of
the BR vectors, native qualification, transport, passive and live smoke and
physical acceptance are separate work.
