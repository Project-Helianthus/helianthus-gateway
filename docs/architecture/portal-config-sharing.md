# Portal configuration persistence and sharing state

Status: application design contract for [#1299](https://github.com/Project-Helianthus/helianthus-gateway/issues/1299),
a partial slice of [#1000](https://github.com/Project-Helianthus/helianthus-gateway/issues/1000),
[#1001](https://github.com/Project-Helianthus/helianthus-gateway/issues/1001)
and [#1002](https://github.com/Project-Helianthus/helianthus-gateway/issues/1002).
This defines the application contract. The bounded desired-record persistence
and Portal GET/PUT API are implemented. The listener-plan companion for
[#1307](https://github.com/Project-Helianthus/helianthus-gateway/issues/1307)
adds detached planning and pre-save validation.
[#1335](https://github.com/Project-Helianthus/helianthus-gateway/issues/1335)
applies accepted driver selections at gateway startup; sharing, proxy and output
application, authorization changes and plugin loading remain outside these slices.

## Owners and precedence

[M01: managed sidecar composition](managed-sidecar-composition.md) owns compiled
driver registration, configured disablement, lifecycle reconciliation and shell
survival. [M21: Portal contributions](portal-contributions.md) owns read-only
contributions, coherent reads, host-composed paths and embedding. This record
neither replaces those contracts nor makes reserved driver hooks available.
The host retains listener, TLS, origin, path and native trust configuration.
Portal renders supplied state; it does not acquire evidence or define semantics.

**Proven**: the source anchors below exist. **Hypothesis**: the bounded record
and its application behavior specified here, until implemented and accepted.
**Unknown**: effective operation without current owner readback, managed
attachment or accepted native evidence. These evidence labels are independent
of candidate, qualified, promoted, unsupported and unknown native states.
Protocol facts require the public native documentation contract first; this
page introduces none. [SemReg](https://github.com/Project-Helianthus/helianthus-semreg)
continues to own protocol-neutral evaluation and publication.

| Record option | Current configuration/runtime owner | M01/M21 constraint on implementation |
| --- | --- | --- |
| `drivers[].enabled` | Compiled `Descriptor.Disposition` in [runtimecontrol types](../../internal/runtimecontrol/types.go), `Registry.Register` in [registry](../../internal/runtimecontrol/registry.go), `gatewayPortalConfigRuntime.configure` in [composition](../../cmd/gateway/managed_sidecar_composition.go); family settings remain in [Config](../../config.go) | M01 validates disabled descriptors too; disabled wins over durable RUNNING without rewriting lifecycle intent. Construct only enabled, supported, configured bindings through the shared manager/service. A sidecar not yet managed is unavailable for editing. |
| `sharing.graphql` | `Config.HTTPAddr`, `GraphQLPath` and handlers built by `newHTTPControlPlaneProviders` and mounted by `startHTTPServer` | Proposed local data-sharing selection within host-provisioned routes. M21 bootstrap reflects operation availability; selection cannot create a listener, change a path, expose native routes or remove shell status. |
| `sharing.mcp` | `Config.MCPPath`, MCP server/tool registration by `newHTTPControlPlaneProviders` and `installGatewayHTTPMCPSurface` | Proposed local data-sharing selection; preserve M01 shell lifecycle/status tools even with failed drivers. M21 supplies no browser MCP fallback. |
| `adapter_proxy` | `Config.ProxyListenAddr`, proxy readiness of the eBUS driver instance through [driver connection](../../cmd/gateway/gateway_ebusreg_driver_connection.go) | Independent native adapter exposure, never implied by GraphQL/MCP selection. M01 generation admission, withdrawal and close proof still apply. |
| `output_bindings.matter` | Registration of the [Matter bridge driver](runtime-driver-provider-contract-v1.md#driver-of-the-build-profile) in [composition](../../cmd/gateway/managed_sidecar_composition.go), with the choice applied by [the Portal configuration runtime](../../cmd/gateway/portal_config_runtime.go) | Applied at the next start only. It selects whether the driver is registered; the edit is no START, STOP or RESTART. The next start sends one START to a bridge that the previous start left off. M01 current generation and evidence admission remain prerequisites; M21 catalog presence supplies neither native qualification nor effective output publication. |

These are application field names proposed here, not current CLI flags or new
public GraphQL/MCP members. An enablement edit is configured eligibility, not
START/STOP/RESTART; the existing service alone owns durable desired lifecycle
state and revision. The one exception is the START of a
[turned-on bridge](#matter-output-choice) at startup. M01 D1/D2/D3/D5, expected desired revision, explicit repair,
retry ownership and restore-before-open remain unchanged. If a configured
enablement cannot be applied dynamically, report restart required and leave its
effective state truthful; never invoke another manager or force RESTART.

Passive observation and cache are always-on application facilities: there are
no switches for either in this record. Turning sharing off changes exposure,
not observation, cache retention or native evidence. Driver disablement still
obeys M01 and opens nothing; always-on does not mean observing an unavailable
source, constructing a disabled driver or bypassing native trust. Existing
observations retain provenance and age; partial failures preserve unaffected
last-known-good fields. Cache contents never become fresh or qualified because
a sharing selection changed. Existing observe-first policy and cache settings
remain owned by [Config](../../config.go).

Remaining migration work: host flags outside this record still switch or tune
passive observation and cache behavior: `-broadcast`, `-observe-first-enabled`,
`-passive-state-direct-apply`, `-passive-config-direct-apply`,
`-external-write-policy` and `-semantic-cache-path`. The record neither reads
nor writes them, and a record that adds a passive or cache member is rejected as
`invalid_record`. Removing those ordinary toggles is separate work.

## Bounded desired record

The host owns one local application record, separate from lifecycle control
and recovery material. It stores only format, application revision, configured
driver IDs with boolean enablement, and the four sharing selections above.
There is no user-supplied factory, executable, route, protocol configuration,
asset selector, generic option map or extension payload. No secrets, endpoints,
credentials, paths, private observations or native identity belong here.

Synthetic desired record (a design example, not a supported import API):

```json
{
  "format": "helianthus.portal-config/v1",
  "revision": "1",
  "drivers": [{"driver_id": "ebus.primary", "enabled": false}],
  "sharing": {"graphql": false, "mcp": false},
  "adapter_proxy": false,
  "output_bindings": {"matter": true}
}
```

The closed shape requires every listed member, exact booleans and no nulls or
unknown members. Reject duplicate JSON object keys, duplicate driver IDs,
trailing content and unsupported formats. Revision is a canonical unsigned
decimal string, without leading zeros except `0`, bounded to unsigned 64-bit;
reject overflow instead of rounding or wrapping. IDs must match the existing
compiled, host-configured registry exactly; they never select a model or infer
an endpoint. Require an entry for every editable driver and no others. Sort
entries bytewise by ID when saving. A disabled entry still needs a valid
descriptor and native configuration under M01.

Limit the UTF-8 document to 64 KiB and 64 driver entries. Validate the complete
record, host constraints and supported selections before replacing anything;
do not silently discard an unknown field or partially apply a malformed batch.
An absent file is distinct from a failed read: use a host-supplied initial
record with all sharing/proxy/output selections false and only explicitly
provisioned driver enablement. Do not silently import legacy listener settings
as consent to broader sharing. Existing installations require explicit local
adoption; this contract does not change today's defaults by itself.

## Gateway persistence composition

**Proven**: gateway startup opens one host-owned store before any driver is
registered, and the production HTTP composition supplies the Portal config
callbacks from that store whenever Portal is mounted. `-portal-config-root`
selects an existing, trusted local directory (default `/data`); the store uses
`portal-config.json` and a separate writer lock there. It never accepts a path
from the browser or desired record and does not create a missing directory.
The writer is released on HTTP listener exit, startup failure or process exit.

The editable drivers are the compiled managed set: `ebus.primary`,
`eebus.primary`, `growatt.bms.rs485` and `modbus.sunspec`. The set does not
depend on registration outcomes, so a refused registration never invalidates an
accepted record; changing the set requires a supported record migration. The
host-supplied initial record copies their host-configured enablement;
unmanaged sidecars are excluded. All initial sharing/proxy/output choices are
false. Desired GraphQL and MCP selections require their respective
host-provisioned routes, and proxy requires host proxy configuration. Matter
requires only a build that contains the bridge, with or without M2M GraphQL.
None of these checks proves effective operation.

A failed load retains the store's sanitized error view in GET and PUT while
the Portal shell and bootstrap stay mounted. No failed load is replaced with
defaults. Saves persist desired choices only; while the gateway runs they do
not change driver lifecycle, listeners, sharing or output publication. The
sharing and adapter proxy choices are planned and not applied: their effective
state stays false and they use the plan statuses below. Existing
host-controlled operation remains outside this record's control.

### Matter output choice

The Matter choice is applied at startup, when the gateway decides whether to
register the bridge driver:

| Record at startup | Bridge |
| --- | --- |
| Saved choice (revision other than `0`) | The saved `output_bindings.matter` value decides; it wins over `-matter-library-enabled`. |
| No saved choice (revision `0`, or no record file) | The flag decides. |
| A record file that exists but did not load | Off. The view shows the load error. |

While no choice is saved, GET and PUT show the flag's value as
`desired.output_bindings.matter`. Saving another setting therefore saves that
value and does not switch the bridge. The first saved edit that changes only
this choice is kept even when the new value equals what the revision `0` record
held: the shown record is saved first and the edit after it, so the revision
advances by two.

The store directory stays a command-line option (`-matter-endpoint-store`). A
bridge that is selected without it is refused with `CONFIG_INVALID`.

`state.output_bindings.matter` and the `matter` surface of `listener_plan` are
one value, read from the running bridge instance:

| Condition | Status | Reason |
| --- | --- | --- |
| Shown choice differs from the one applied at startup | `restart_required` | `restart_required` |
| Off and shown off | `disabled` | `not_selected` |
| On, instance quarantined | `error` | `safety_quarantined` |
| On, instance `RUNNING` | `effective` | `running` |
| On, instance `FAILED` | `error` | The instance's reason, for example `config_invalid` |
| On, desired state `STOPPED` | `withheld` | `lifecycle_stopped` |
| On, instance in another state | `pending` | That state |
| On, no readback | `withheld` | `evidence_unavailable` |

`effective` is true only for an enabled, `RUNNING`, unquarantined instance,
also in a `restart_required` row. Without a shown record, `desired` is null,
status and reason report the load error, and `effective` still reports the
running instance.

The host keeps a desired `RUNNING` or `STOPPED` state only for declared
instances. So a start that leaves the bridge off notes this in the runtime-state
directory, and the next start that registers it sends one lifecycle START: a
bridge turned on runs at that start, and a later STOP stays. A start whose
record did not load leaves no note, and the host drops the bridge's lifecycle
state at that start; after repair the bridge is shown
`withheld`/`lifecycle_stopped` until a lifecycle START. See
[Driver of the build profile](runtime-driver-provider-contract-v1.md#driver-of-the-build-profile).

### Startup driver application

**Proven**: the [startup composition](../../cmd/gateway/portal_config_runtime.go)
applies driver selections once, before registration, as configured eligibility
through the existing registry and runtime control service. Selections are never
START, STOP or RESTART decisions; durable lifecycle intent and its revision are
not rewritten. No discovery read is added.

- Revision `0` is the host-supplied initial record and records no local
  adoption, so host-configured enablement stays in force.
- After an accepted local edit (revision `1` or later), a false selection
  registers its driver disabled: it is neither constructed nor started. A
  retained durable `RUNNING` intent resumes once the driver is selected again
  and the gateway restarts. A true selection never widens host configuration.
- Each selected, host-enabled driver is constructed and reconciled once by the
  existing service.
- A record file that exists but does not load (corrupt, unsupported, invalid
  selection, unreadable or locked) withholds every host-enabled driver: it stays
  registered with a failing executor, is presented as failed and is never
  constructed or opened. HTTP, health, Portal, MCP, GraphQL and status stay
  available, and the record is never rewritten. Without any record file, for
  example under an unprovisioned root, nothing was adopted: host configuration
  applies and the API reports the load error.
- An edit saved while running applies at the next start.

Each editable driver's `state.drivers` row has `driver_id`, `desired` (null without a valid
record), `effective`, `status` and `reason`. `effective` is true only with a
current runtime control readback that is enabled, `RUNNING` and not
safety-quarantined; an unstarted, starting, stopped or failed driver is never
reported effective. Without a valid record every row has status `error` and the
load error code as reason. Otherwise the first matching row applies:

| Condition | Status | Reason |
| --- | --- | --- |
| Startup withheld the driver | `error` | load error code |
| Configured eligibility differs from what startup applied | `restart_required` | `restart_required` |
| Selected, host-disabled | `withheld` | `unsupported_selection` |
| Revision `0` choice differs from host configuration | `withheld` | `record_not_adopted` |
| Not applied at startup, or no readback | `withheld` | `evidence_unavailable` |
| Configured disabled, readback disabled | `disabled` | `not_selected` |
| Configured enabled, safety-quarantined | `error` | `safety_quarantined` |
| Configured enabled, readback `RUNNING` | `effective` | `running` |
| Configured enabled, readback failed | `error` | lower-case lifecycle reason |
| Configured enabled, desired `STOPPED` | `withheld` | `lifecycle_stopped` |
| Configured enabled, otherwise | `pending` | lower-case observed state |

A configured-disabled driver with an enabled readback, or a configured-enabled
driver with a disabled readback, reports `withheld`/`evidence_unavailable`.

Each hosted driver outside the editable driver set with recovery or failure
details appears in `state.drivers` as a read-only diagnostic row, including
when the editable record is unavailable.
Its `desired` is null, and its status and reason come from lifecycle readback.
The Portal shows the diagnostic beside the editable selections. Only drivers
in `desired.drivers` are sent in a configuration update.

A row also carries an optional `recovery` object while the readback is a
`BACKOFF` with a published schedule, and no `recovery` member in every other
state (never `null`, never empty). Its members are the ones of the MCP runtime
tools' `recovery` member, projected from the same cached readback:
`attempt` (the one-based number of the attempt scheduled), `next_attempt_at`
(when it is due, RFC 3339 UTC with the `Z` designator), `last_failure_class`
(`DIAL_FAILED`, `TIMEOUT`, `TRANSPORT_CLOSED` or `OTHER`) and
`last_failure_cause` (display text of at most 160 printable ASCII characters
with every address removed). The Portal shows when the next attempt is due, the
attempt number and the last failure beside the row's status and reason; it
parses none of the text. The member changes no status, reason or `effective`
value.

A row carries an optional `failure` object while the readback is `FAILED` with a
described failure, and no `failure` member otherwise. It is the MCP runtime
tools' `failure` member: `class` (one of the four classes above) and `cause`
(display text of at most 160 printable ASCII characters with every address
removed). The Portal shows both beside the row's status and reason. The member
changes no status, reason or `effective` value. The public contract of both
members is the
[MCP page](https://github.com/Project-Helianthus/helianthus-docs/blob/main/api/mcp.md).

## Detached listener plan and API validation

**Proven**: the [planner](https://github.com/Project-Helianthus/helianthus-gateway/blob/main/internal/portalconfig/sharing.go)
and [configuration API](https://github.com/Project-Helianthus/helianthus-gateway/blob/main/portal/config_api.go)
derive a bounded plan from desired selections and a snapshot supplied by the
host-owned `ConfigCallbacks.Bindings` callback. Browser input cannot provide or
override bindings. Production composition snapshots host-configured endpoints:
local, GraphQL and MCP routes share the HTTP listener owner; the proxy has a
separate owner. Only provisioned routes receive bindings. Numeric IP endpoints
with fixed ports supply planning evidence; hostnames, unresolved endpoints and
unassigned ephemeral ports remain unavailable without DNS or socket probing.
An omitted HTTP host (including the default `HTTPAddr=":8080"`) binds and is
planned as a wildcard on the configured port for all provisioned HTTP routes:
network-exposed with scope `shared`. Explicit unspecified IPv4 and IPv6 hosts
also remain wildcard binds. An explicit numeric host in `HTTPAddr` preserves
that address; only an explicit loopback host gives the local surface scope
`local_only`. The plan and listener use the same address mapping, preserving the
configured listener address byte-for-byte. This pull request changes no listener
bind or default, and requires no new setting.
An empty proxy host is conservatively treated as an IPv6 wildcard. This snapshot describes
configuration, not live readiness. A nil callback supplies no available bindings.
The plan does not open sockets, change routes, apply selections, admit native access or
publish outputs. **Unknown**: listener readiness and effective publication;
planned bindings do not establish either.

Successful `GET /api/v1/config` and `PUT /api/v1/config` responses include:

- `desired`: the accepted desired record.
- `listener_application`: always `pending` in this slice.
- `listener_plan`: `status` (always `pending`), `surfaces` and `conflicts`.
  Both arrays are present even when empty. Surfaces have fixed order: `local`,
  `graphql`, `mcp`, `adapter_proxy`, `matter`. Conflicts follow pair order within
  the first four surfaces and contain `first`, `second` and `reason`.
- Each surface has `surface`, `desired`, `scope`, `effective`, `status`, `reason`
  and an optional `binding`. A binding contains host-owned `owner`, normalized
  `address` and `port`; availability is not serialized. These operational fields
  must not be copied into diagnostic exports.
- `state.sharing.graphql`, `state.sharing.mcp`, `state.adapter_proxy` and
  `state.output_bindings.matter` mirror their corresponding planned surfaces.
  Driver rows follow the startup driver application above, and the Matter
  surface follows the [Matter output choice](#matter-output-choice).

The local surface is always desired; a valid host-reported loopback binding
gives it scope `local_only`, and a wildcard or non-loopback binding gives it
scope `shared`. Without binding evidence its scope remains `local_only`. GraphQL and MCP have scope
`shared` when selected and `local_only` otherwise; proxy has scope `shared` and
Matter has scope `output`. The local, GraphQL, MCP and proxy surfaces remain
`effective: false`.

| Condition | Surface status | Reason | Binding |
| --- | --- | --- | --- |
| Unselected | `withheld` | `not_selected` | Omitted |
| Selected, no available host binding | `withheld` | `evidence_unavailable` | Omitted |
| Selected, available valid host binding | `pending` | `listener_application_pending` | Present |
| Selected, available invalid host binding | `withheld` | `invalid_binding` | Omitted |
| Planned bindings conflict | `withheld` for both participants | `listener_collision` or `inconsistent_listener_owner` | Present |

Matter has no listener binding in this planner. Its effective value, status and
reason come from the [running bridge instance](#matter-output-choice); selection
alone supplies no output evidence. A build without the bridge, or a process that
composed no drivers, keeps the planner's result: `withheld`, with
`not_selected` or `evidence_unavailable`.
Bindings require an owner of 1–64 lowercase ASCII letters, digits, dots,
underscores or hyphens, a valid non-multicast IP address without a zone and a
nonzero port. A host-reported local binding is a fact, including wildcard and
non-loopback binds; browser selections cannot override it. All bindings retain
the same validation and conflict checks. IPv4-mapped addresses
normalize to IPv4 before comparison. No socket options are inferred.

Equal owner, address and port can cohost local, GraphQL and MCP HTTP routes.
One owner describing different endpoints yields `inconsistent_listener_owner`.
Adapter proxy cannot cohost an overlapping endpoint even with the same owner.
For distinct listeners on the same port, equal addresses collide; an IPv4
wildcard overlaps only IPv4 addresses, while an IPv6 wildcard conservatively
overlaps both families because dual-stack socket behavior is unspecified.
Distinct ports do not collide. Distinct owners with an IPv4 wildcard and an
IPv6 loopback on the same port therefore remain separate planned listeners.

PUT decodes the complete desired record, then validates its plan before calling
the persistence callback. Any conflict rejects the edit with HTTP 400 and
`error.code: listener_conflict`; otherwise an `invalid_binding` surface rejects
it with HTTP 400 and `error.code: invalid_binding`. Both use `error.field: record`.
Their safe next steps are respectively `choose non-conflicting host bindings`
and `repair host listener configuration`. Rejected edits never call Update or
replace accepted desired choices. Missing binding evidence alone does not
reject an edit; the existing persistence constraints still apply.

GET recomputes the plan from current host bindings without saving or applying
anything. Evidence loss or conflicts change the returned plan without changing
desired choices or unaffected sibling surfaces. On an error, a valid retained
record is returned as `desired` with `historical: true` and the sanitized error;
its plan is derived without host bindings and does not describe the rejected
candidate. Without a valid retained record, `desired` is null, selection states
report the error and listener-plan/application fields are absent.

## Desired, effective and error views

Persist desired choices only. Derive effective state and errors from current
owners after load/apply; never trust effective flags recovered from disk.
Application revision is not a lifecycle desired revision, source epoch, driver
generation, SemReg revision or evidence identity. A successful save means
durable desired selection, never completed driver start or publication.

For every selection, show desired value (or unavailable when no valid record
loaded), effective boolean, status and sanitized reason. Status vocabulary is
`disabled`, `pending`, `effective`, `withheld`, `error`, or `restart_required`.
Effective true requires current positive readback from that option's owner;
unknown or absent readback yields false. After deselection, fence new use
immediately; report pending withdrawal and any still-active owner readback
until withdrawal is confirmed. Never label an unconfirmed native close disabled.

Synthetic detached status fragment, after a running bridge was turned off and
before the next start; this is not persisted:

```json
{
  "revision": "1",
  "output_bindings": {
    "matter": {
      "desired": false,
      "effective": true,
      "status": "restart_required",
      "reason": "restart_required"
    }
  }
}
```

GraphQL and MCP are ordinary application sharing, not an authorization policy
or native proxy. A selection cannot broaden the host's existing mounts, TLS,
origin policy, M2M asset filter or embedding allowlist. A host-disabled route
stays unavailable. An unavailable data operation must not remove the shell's
health, status, configuration-error display or M01 lifecycle tools. Keep M21's
operation-level unavailable metadata and host-composed URLs; invent no fallback.

Proxy enablement separately requires provisioned native configuration and an
admitted generation with positive listener readiness. An ordinary sharing
toggle neither binds a proxy nor grants raw reads or writes. Output binding
selection separately requires a build that contains the output's driver.
`effective` for the Matter output is the host's readback of the running bridge
instance. It states that the driver is `RUNNING`. It does not state that a
controller is commissioned or that any resource is published: publication,
per-resource withholding, commissioning and fabric state belong to the bridge. A
running listener, catalog card or selected checkbox proves none of these.
Evidence loss, withdrawal or a generation conflict fences publication in the
owner of the publication, even while the desired value remains true. Retained
native history stays historical and cannot reactivate a binding.

All MCP namespaces remain pre-stable before 1.0. Preserve eBUS envelopes,
deterministic ordering/hashes and golden snapshots, explicit invoke intent,
dangerous-operation and replay safeguards, and executable MCP-to-GraphQL
graduation/parity. Add no namespace or authorization gate before 0.9. Native
trust, qualification, read admission and write safeguards remain mandatory.

## Atomic persistence and recovery

One host-owned writer serializes complete-record replacements. Edits carry the
expected application revision; stale edits fail before persistence or runtime
effects, including for no-op requests. The server alone owns revision allocation;
the host-supplied initial record starts at `0`. Under the same writer lock,
validate the complete edit and compare desired selections with the accepted
record. A no-op returns the current accepted revision without writing, advancing
the revision or reapplying runtime effects. For a changing edit, allocate exactly
the accepted revision plus one and persist it with the complete replacement;
publish that revision in memory and return it only after durable acceptance.
Never accept a caller-selected successor or reuse a revision for different
accepted selections. At the unsigned 64-bit maximum, reject changing edits with
`revision_exhausted` before writing or applying; never wrap or reset the counter.
No-ops at the maximum still return that revision. Write a restrictive-permission
temporary file in the same directory, flush its contents, atomically rename over the destination
and flush the parent directory. Do not truncate the destination in place, copy
across filesystems as a fallback, follow an untrusted symlink or report success
before durable completion. Use a host-controlled storage location, never one
supplied by a descriptor, browser or this record. Existing
[runtime state persistence](../../internal/runtimestate/runtimestate.go) is a
source reference for storage mechanics, not the storage format or load policy
for this record. Preserve the separate lifecycle and recovery stores.

Apply only after durable acceptance. Runtime application is reconciled and
generation-fenced, not falsely atomic across independent native drivers. On a
failed write/flush/rename keep the last accepted in-memory desired record and
report persistence failure. If rename succeeded but directory flush failed,
durability is uncertain: do not apply new exposure, do not claim the old disk
record survived, and block further edits and new record-controlled admission.
Before resuming, the serialized writer must validate the destination and
successfully flush its parent directory, or complete an explicit repair through
the full durable replacement sequence, including a successful parent-directory
flush. Reread alone is insufficient. Reconcile the recovered durable record and
its revision before reopening admission; report failure while durability remains
uncertain and never reuse an uncertain successor for different selections.
On restart, ignore incomplete temporary files and validate the destination
before reconciliation. Recovery must never seed over an unreadable, corrupt,
unsupported or locked record.

At cold-start load failure, keep shell/error/status available; withhold the
record-controlled drivers and data/proxy/output exposure. Do not fall back to
permissive defaults or interpret missing effective state as enabled. During a
failed edit, keep the previous valid desired state and its already-admitted
effects, subject to current native evidence; never install any part of the
rejected edit. An external invalid replacement is not an accepted edit: keep
the last accepted desired view visibly historical and fence record-controlled
exposure until explicit repair. Unrelated shell state, caches and evidence
remain intact. No automatic rewrite, migration or retry may erase the bad
record; offer explicit local repair and revalidation without showing its body.

Errors contain a closed code, allowlisted field location and safe next step:
`invalid_record` (repair structure), `unsupported_format` (use supported format),
`unsupported_selection` (choose a provisioned option), `revision_conflict`
(reload), `persistence_failed` (check local storage), or `evidence_unavailable`
(inspect the owning driver's sanitized status); `revision_exhausted` requires a
future supported format migration, not a counter reset. Listener validation adds
`listener_conflict` and `invalid_binding` with the rejection semantics above.
Never echo supplied
values,
unknown key text, parser snippets, paths or underlying errors. Diagnostic
exports are built from an allowlist of format, safe state booleans, statuses
and closed codes; omit driver IDs, record bytes, revisions, raw errors, native
evidence, endpoints, secrets, private runtime data and caller context. Do not
export this record or a generic runtime/configuration dump as a diagnostic.

## Operator-record section

**Proven**: the store holds one optional section of operator declarations
next to the record, implemented in
[`internal/portalconfig/operator_records.go`](../../internal/portalconfig/operator_records.go).
It is persisted as `portal-config-operator-records.json` in the same root,
under the same exclusive writer and with the same atomic replacement as the
record. The file is absent until the first non-empty section is accepted, so a
stored record without operator records loads unchanged and `portal-config.json`
keeps its exact bytes. The section has its own expected revision, independent
of the record's. A failed directory flush after the rename blocks the whole
store, record included, until restart.

The section lists at most 128 records, in the operator's order, in four
forms:

- `anchor`: a resource that only configuration knows (`home`, `resource_id`,
  `kind`, `slot`, optional `parent`), anchored by an operator slot;
- `relation`: a configured relation instance (`home`, `definition`, `from`,
  `to`, `basis_class`) whose starting end is homed in `home`;
- `pairing`: two views of one unit (`kind`, `slot`, optional `parent`, exactly
  two `views` of `home` and `resource_id`), which become two operator-slot
  resources with one anchor key in two different home assets;
- `identity_link`: an identity link of one home (`home`, `native`,
  `resource_id`, `basis_class`). `native` is the native resource a binding
  observes (`owner`, `kind`, `digest`, `contract`, `access`, `redaction`).
  The provider does not publish this form. It declares the link for the
  source whose binding observes `native`, and that source publishes it.

Synthetic section (a design example):

```json
{
  "format": "helianthus.portal-config.operator-records/v1",
  "revision": "1",
  "records": [
    {"form": "anchor", "home": "asset:configuration-1", "resource_id": "resource:array-1", "kind": "resource.pv_array", "slot": "array-south"},
    {"form": "relation", "home": "asset:inverter-1", "definition": {"pack": {"id": "helianthus.pack.pv", "version": "1.0.0"}, "id": "pv.relation.inverter_array", "version": "1.0.0"}, "from": "resource:inverter-1", "to": "resource:array-1", "basis_class": "configuration"},
    {"form": "identity_link", "home": "asset:inverter-1", "native": {"owner": "helianthus.gateway.configuration", "kind": "configuration.native_resource", "digest": "sha256:f61759952f8b3f219fe1c4990e0b0e049cbed1f378ef5acc8da09e2f6ef004a4", "contract": "helianthus.semantic.kernel/v1", "access": "authorized", "redaction": "metadata_only"}, "resource_id": "resource:inverter-1", "basis_class": "configuration"}
  ]
}
```

The shape is closed per form, as the record's is. Every replacement is
validated against the element catalog compiled into the SemReg graph package
before anything is written. A refusal returns the first failing record's field
(for example `records[1].definition`) with one closed code:
`relation_definition_unknown` (not a member definition of the catalog),
`basis_class_not_admitted` (anything but `configuration`, or a definition that
does not admit it), `starting_end_invalid` (a starting end that is not a
resource identifier, or a declared resource of another home or of a kind the
definition does not admit), `far_end_invalid`, `resource_kind_unknown` (not a
member resource kind), `anchor_invalid` (a component without a parent, or an
episode kind), `pairing_invalid` (two views in one home), `duplicate_key` (one
resource identifier declared twice; one anchor key of home, kind, parent and
slot declared twice; one relation key of definition, starting end and far end
declared twice; one identity-link key of home and native resource declared
twice), `bounds_exceeded`, or the record's structural codes.

The API serves the section under the existing configuration route:
`GET ?section=operator_records` reads it with the status of every record,
`PUT ?section=operator_records` replaces it whole with the expected revision,
and the plain configuration view carries it as `operator_records` only when it
holds records. A refused replacement keeps the accepted section visible as
historical.

The [runtime](../../cmd/gateway/portal_config_runtime.go) feeds the accepted
section to the gateway's configuration provider (see
[operator records](operator-records.md)) once the Portal is mounted on the
runtime control's publication hub, and again after every accepted replacement.
Records are grouped by home asset; each home is published as one set with the
digest of its declarations as audit evidence, and a home that no longer holds
a record is withdrawn. Each record shows one status:

- `published`: its home sets were accepted;
- `waiting`: a home asset is not declared (`home_not_declared`), not open to
  the provider (`home_not_admitted`), a starting end is not yet published
  by its owner (`starting_end_unresolved`), or an identity link names a
  native resource no binding of the home observes yet (`native_unobserved`).
  The runtime retries after every later hub event of another source, except
  for a home declared without the provider: declarations are static, so that
  home is applied again only by the next accepted replacement, and the
  provider is never admitted and withdrawn in a loop. Before the hub is
  bound every record waits with `publisher_unavailable`. An identity link
  that has been declared stays waiting with `identity_link_pending`, also
  when the other records of its home were published. A set that waits
  leaves the home's published records as they were: a replacement that is
  still waiting does not withdraw them;
- `refused`: with the kernel's stable error, such as `identity_drift`, or the
  provider's refusal reason. A refused set leaves what was published as it
  was.

The runtime declares no home asset itself: the asset's owner names the
provider as a contributor. Startup loads the configured record set through
the same provider, including an identity link, and publishes a home when its
owner has admitted the provider. An empty section still admits no source and
publishes nothing. A section that is malformed, of an unsupported format or
unreadable is unavailable: startup logs the closed code, publishes nothing
and does not abort semantic preflight, so the shell stays available. Startup
declares a configuration-only home for the configuration provider and publishes
its anchor or pairing. A home a driver already owns is not declared again. A
home the record set does not mark configuration-only stays undeclared, so a
driver that discovers it can claim it. The identifier's shape is not ownership.

## Subsequent implementation acceptance

Offline tests must cover valid load/save, server-owned successor persistence and
returned revision, concurrent stale-edit conflict, no-op revision preservation
and revision exhaustion without wrap/reset;
duplicate keys/IDs, wrong types, unknown fields/format, size limits and overflow;
cold-start corrupt/unreadable/locked data with shell survival and no expanded
exposure; each persistence failure point and restart after incomplete writes,
including refusal to resume after rename until parent-directory sync succeeds;
disabled-driver precedence without rewriting lifecycle intent; independent
GraphQL/MCP/proxy/output selections; withheld and later revoked evidence without
effective publication; stale generation callbacks; and diagnostic redaction
using synthetic secret/endpoint/unknown-key markers. Preserve valid siblings
and retained evidence through partial runtime failures. These are future runtime
acceptance cases, not tests established by this documentation change.

Focused documentation validation checks JSON examples, repository links and
the option-to-owner trace above. Public docs acceptance, full committed-head
CI, independent review and any applicable transport/offline RTU gates remain
separate requirements. This page claims no physical smoke, qualification,
effective installation, parent closure or release readiness.
