# Consolidated candidate hardware acceptance handoff

Refs [#1118](https://github.com/Project-Helianthus/helianthus-gateway/issues/1118) /
[#1099](https://github.com/Project-Helianthus/helianthus-gateway/issues/1099).
This is a partial preparation slice for the **0.7 candidate**, not parent closure,
a hardware verdict, a release decision, or permission to operate equipment.
One consolidated operator session is planned; preparing this document needed no device.

## Order and candidate identity

Follow **INT-17 → INT-20 → INT-19 → INT-21**, downstream of INT-16. INT-12 and
INT-13 sit upstream of INT-16 and are therefore gated through INT-17:

1. **INT-17**: complete offline acceptance and hardware-test preparation against
   the frozen INT-16 BOM; establish `HARDWARE_TEST_READY` using integrated
   composition, fixture/replay, consumer, degraded/restart/reconnect/cleanup,
   exact-BOM CI/review and operator-procedure evidence.
2. **INT-20**: run the single consolidated, separately authorized operator
   hardware session below against that same candidate, including retained live
   obligations, before the independent review.
3. **INT-19**: independently review that candidate and the hardware-session results.
4. **INT-21**: publish only the BOM covered by the hardware session and that
   independent review.

All four packages are pending. They are package IDs, not issue numbers,
and no package is defined between them. The order above is the rule of this page.
The open work is tracked in [#1099][issue-1099], [#1118][issue-1118] and the
[release Project][project].

The candidate is bound through the **M44 association**: bundle, association,
component/output artifact IDs, complete architecture inventory and exact-BOM
attestation must refer to the same privately verified input/output inventory.
Use [M44 candidate metadata][m44] and [K25 cohort validation][k25]; labels or
matching cohorts alone do not establish equality. Missing, stale, partial or
mismatched associations withhold readiness. M44 acceptance does not imply
hardware qualification. Keep exact source/build coordinates in the orchestrator's
private verification record; public entries contain only permitted opaque IDs
and public-safe evidence references.

## Preconditions and pending prerequisites

- [ ] Confirm the frozen INT-16 candidate, complete M44 association and all
  owning acceptance records and full required gates. The independent review
  follows the hardware session. Candidate readiness remains unverified here.
- [ ] Resolve each pending prerequisite below with its owner before its affected
  session segment; missing procedures, contracts or equipment leave results
  Not run / Unknown and prevent complete candidate acceptance.
- [ ] Agree one bounded session plan: family/topology/firmware scope, selected
  manifest cases, normal/degraded paths, observation bounds, recovery and
  cleanup, operator and reviewer roles. Retain exact installation details privately.
- [ ] Obtain action-time operator confirmation immediately before credentials,
  installation/configuration writes, restarts, live mutation, destructive actions
  or safety-relevant control. This checklist supplies no such authority.
- [ ] Read the public native [ENH][enh], [ENS][ens] and applicable native mapping
  contracts before interpreting protocol evidence. Follow K05/K06 obligations;
  do not derive wire facts from UI labels or implementation coverage.
- [ ] Preserve native evidence separately from decoded/promoted views. Publish
  only synthetic examples explicitly labelled synthetic and public-safe reports;
  no observed captures or excerpts, private coordinates, credentials, serials,
  contributor identities, capture times or source revision identifiers.

| Pending prerequisite | Owner and reference | Result | Evidence grade |
|---|---|---|---|
| Frozen INT-16 candidate and complete M44 association | Add-on candidate owner; [M44][m44], [release Project][project] | Not run | Unknown |
| INT-12 eeBUS output-binding acceptance | Gateway integration owner with native eeBUS owners; [installation-type steps][installation-types], [participation owner][eebus-owner] | Not run | Unknown |
| INT-13 Matter output-binding acceptance | Gateway binding owner; [installation-type steps][installation-types], [native binding owner][matter-owner] | Not run | Unknown |
| Explorer Pi operator procedure not found | Public procedure owner undefined; [Explorer repository][explorer-repo] / [offline card][explorer] require owner assignment | Not run | Unknown |
| HA/Ingress physical checks and implementation procedure | Add-on and gateway Portal owners; [offline checklist][ha]; Portal scope in [#1099][issue-1099] and the [release Project][project] | Not run | Unknown |
| ESERA passive capture remains pending | FOLLOWUP-01 owners; [K05 worksheet][k05] and its parent links | Not run | Unknown |

The K05, K06 and M44 preparation dependencies are merged. Their documents
are references, not completed physical evidence. These pending prerequisites do
not prevent finishing this handoff; they remain visible for operator readiness.

## One operator session

1. **Entry review:** confirm INT-17 completion and an unchanged candidate
   association; select family-specific procedures and private evidence retention.
   The hardware session (INT-20) precedes the independent review (INT-19).
2. **Passive baseline:** assess P01, P02 and P06 and the ESERA boundary without borrowing
   authority from active cases. K05 observes only an independently authorized
   passive stream; injected negative controls remain synthetic offline replay.
3. **Transport:** execute the `adaptermux-v2` cells named by the
   [hardware session run sheet](hardware-session-run-sheet.md) with
   [`cmd/matrix-runner`](https://github.com/Project-Helianthus/helianthus-ebusgo/blob/main/cmd/matrix-runner/README.md)
   of `helianthus-ebusgo` and its smoke command
   [`scripts/adaptermux_v2_smoke.py`](https://github.com/Project-Helianthus/helianthus-ebusgo/blob/main/scripts/adaptermux_v2_smoke.py).
   Record one report form, `adaptermux-v2`. That sheet asks for no `full88`
   report: its former `T13` and `T14` invocations, the proxy-side baseline of
   those cases and its former rows A-13 and B-07 are removed and stay unrun;
   do not assemble that retired form. Account for every cell and expected-failure
   reason; infrastructure-blocked, unexpected fail or xpass cannot become a
   passing acceptance.
4. **Retained product behavior:** use the
   [retained acceptance assertions](#retained-acceptance-assertions) for the exact
   LEGACY P/N criteria and mux disposition; record each named row below. Reuse
   shared transport observations only with traceable scope, never by implication.
5. **Consumers and outputs:** collect HA/Ingress, Explorer Pi and output-binding
   evidence under their owners' accepted procedures. Use the
   [installation-type run sheet][installation-types] for INT-12 and INT-13.
   Cover normal and degraded behavior, restart/reconnect, freshness, identity,
   indeterminate outcomes and recovery for each claimed family/profile/firmware
   and operation. A missing device remains an acceptance blocker.
6. **Exit review:** verify cleanup and restored intended state; reconcile every
   result to the same association, record omissions and stop reasons, and return
   unresolved work to #1099 and owning contracts. INT-21 remains pending until
   every required result and the independent review cover the unchanged BOM.

This session adds no executable device commands. The [add-on smoke runbook][smoke]
is context, not installation authority. The [transport gate](../../scripts/transport_gate.sh)
of this repository covers only Modbus RTU; the passive gate and the matrix runner
left the gateway, and the runner and its smoke command are in
`helianthus-ebusgo`. This document does not change the expected-failure inventory.
The session assesses P01, P02 and P06 and records one report form, `adaptermux-v2`,
for the `adaptermux-v2` cells named by the
[hardware session run sheet](hardware-session-run-sheet.md).
The retired form's rows stay not run.
No gate override is requested; an override never authorizes live writes and never
bypasses a triggered offline Modbus RTU gate.

## Stop conditions and post-fix revalidation

Stop the affected segment on uncertain authorization/isolation, unexpected
observer-originated traffic, observation-bound expiry, evidence loss, unsafe or
indeterminate control outcome, failed cleanup, missing device/procedure, identity
or association mismatch, unexpected fail/xpass, or lost freshness/provenance.
Record the stop reason and unexecuted cases. Withhold new semantic admission for
missing, contradictory, stale, malformed or unqualified evidence. Preserve partial
last-known-good fields with original lineage and freshness; never promote old
observations or fabricated defaults. Native qualification, invalidation and trust
rules continue to apply independently of the public evidence grade.

**Any code, configuration, dependency or package fix during INT-20 or INT-19
invalidates earlier candidate evidence and restarts the chain for the changed BOM.**
Create the new M44 association, return to INT-17 offline acceptance/preparation,
perform the affected INT-20 hardware session, then obtain a fresh INT-19
independent review before INT-21. Owners must document the impact-based
case selection; unchanged evidence may remain historical but is not silently
carried forward as changed-candidate acceptance. A later RTU pin change triggers
the offline RTU composition and pinned endpoint gate plus this revalidation rule.

All MCP namespaces remain pre-stable before 1.0. Existing eBUS invoke safety,
deterministic envelopes/goldens and MCP-to-GraphQL graduation/parity remain owner
contracts; visibility through HA, Portal or an output does not grant write authority.

## Blank candidate result template

Every candidate result below starts **Not run**, with evidence **Unknown** and
qualification and admission **Unassessed**. Evidence grades are
**Proven / Hypothesis / Unknown**; qualification and admission are separate
decisions. Proven for one bounded observation does not qualify a family, codec,
profile, write or binding.

For each later result, record the M44 association, family/topology/firmware and
operation scope, procedure/case reference, expected versus actual observation,
public-safe evidence link and section, omissions/stop reason, independent review,
qualification and admission separately. Every AD, passive, retained and consumer
row that leaves **Not run** links its own per-row evidence record carrying exactly
these fields; the Result cell cites that record, and a row without one stays
**Not run**, whatever the observation. Keep raw native evidence outside the public
package alongside its interpretation. A family summary requires per-case accounting;
it cannot conceal an unexecuted or blocked case. Failed or unverified rows stay
unaccepted. The tables below do not duplicate K05/K06 evidence indexes.

For every individual AD, passive, ESERA, retained, consumer, output and prior-evidence
applicability row below, attach a public-safe per-row evidence record and link its
exact section in that row's governing-reference cell. The record must identify the
row and include every field required above, including the M44 association, actual
observation, evidence link, omissions/stop reason and independent review. Keep the
row Not run / Unknown / Unassessed / Unassessed until its record is complete and
independently reviewed; failed or unverified results remain unaccepted.

The T01–T04, T05–T08, T09–T24, T25–T88, PX01–PX12 and AD01–AD12 rows below are
the published history of the retired form. They are not run. Their result column
stays Not run.

| Case / family | Governing reference and scope | Result | Evidence grade | Qualification | Admission |
|---|---|---|---|---|---|
| T01–T04 | Published history of the retired form; this row is not run | Not run | Unknown | Unassessed | Unassessed |
| T05–T08 | Published history of the retired form; this row is not run | Not run | Unknown | Unassessed | Unassessed |
| T09–T24 | Published history of the retired form; this row is not run | Not run | Unknown | Unassessed | Unassessed |
| T25–T88 | Published history of the retired form; this row is not run | Not run | Unknown | Unassessed | Unassessed |
| PX01–PX12 | Published history of the retired form; this row is not run | Not run | Unknown | Unassessed | Unassessed |
| AD01 | Published history of the retired form; this row is not run | Not run | Unknown | Unassessed | Unassessed |
| AD02 | Published history of the retired form; this row is not run | Not run | Unknown | Unassessed | Unassessed |
| AD03 | Published history of the retired form; this row is not run | Not run | Unknown | Unassessed | Unassessed |
| AD04 | Published history of the retired form; this row is not run | Not run | Unknown | Unassessed | Unassessed |
| AD05 | Published history of the retired form; this row is not run | Not run | Unknown | Unassessed | Unassessed |
| AD06 | Published history of the retired form; this row is not run | Not run | Unknown | Unassessed | Unassessed |
| AD07 | Published history of the retired form; this row is not run | Not run | Unknown | Unassessed | Unassessed |
| AD08 | Published history of the retired form; this row is not run | Not run | Unknown | Unassessed | Unassessed |
| AD09 | Published history of the retired form; this row is not run | Not run | Unknown | Unassessed | Unassessed |
| AD10 | Published history of the retired form; this row is not run | Not run | Unknown | Unassessed | Unassessed |
| AD11 | Published history of the retired form; this row is not run | Not run | Unknown | Unassessed | Unassessed |
| AD12 | Published history of the retired form; this row is not run | Not run | Unknown | Unassessed | Unassessed |
| P01 | Passive gate: unsupported_or_misconfigured rejection, not passive receipt proof | Not run | Unknown | Unassessed | Unassessed |
| P02 | Passive gate: unsupported_or_misconfigured rejection, not passive receipt proof | Not run | Unknown | Unassessed | Unassessed |
| P03 | Carried in part by `ENS-AD02` and `ENS-AD03`; the required discovery check is not carried by a cell | Not run | Unknown | Unassessed | Unassessed |
| P04 | Carried in part by `ENS-CX01`; the passive path and the required discovery check are not carried by a cell | Not run | Unknown | Unassessed | Unassessed |
| P05 | Carried in part by `ENH-CX01`; the passive path and the required discovery check are not carried by a cell | Not run | Unknown | Unassessed | Unassessed |
| P06 | Passive gate: unsupported_or_misconfigured rejection, not passive receipt proof | Not run | Unknown | Unassessed | Unassessed |
| ESERA / FOLLOWUP-01 | [K05][k05]: boundary, four independent decisions and negative controls; capture remains pending | Not run | Unknown | Unassessed | Unassessed |

P03, P04 and P05 stay in this template and are not a session procedure. The
cells named on those rows carry part of them. The former P03
[bounded observe-first proof][p03] was specific to its proxy-backed ENS
family; it does not supply ESERA proof or universal passive capability.

Each LEGACY ID below links its assertion on this page. P/N namespaces are local
to each retained family. LEGACY-MUX has no P/N IDs:
use its existing ID and complete the owning disposition,
positive/negative, live-observable and transport obligations without inventing IDs.

| Retained ID | Governing reference | Result | Evidence grade | Qualification | Admission |
|---|---|---|---|---|---|
| LEGACY-PERSIST P1 | [Assertion](#legacy-persist-p1) | Not run | Unknown | Unassessed | Unassessed |
| LEGACY-PERSIST P2 | [Assertion](#legacy-persist-p2) | Not run | Unknown | Unassessed | Unassessed |
| LEGACY-PERSIST P3 | [Assertion](#legacy-persist-p3) | Not run | Unknown | Unassessed | Unassessed |
| LEGACY-PERSIST P4 | [Assertion](#legacy-persist-p4) | Not run | Unknown | Unassessed | Unassessed |
| LEGACY-PERSIST P5 | [Assertion](#legacy-persist-p5) | Not run | Unknown | Unassessed | Unassessed |
| LEGACY-PERSIST P6 | [Assertion](#legacy-persist-p6) | Not run | Unknown | Unassessed | Unassessed |
| LEGACY-PERSIST N1 | [Assertion](#legacy-persist-n1) | Not run | Unknown | Unassessed | Unassessed |
| LEGACY-PERSIST N2 | [Assertion](#legacy-persist-n2) | Not run | Unknown | Unassessed | Unassessed |
| LEGACY-PERSIST N3 | [Assertion](#legacy-persist-n3) | Not run | Unknown | Unassessed | Unassessed |
| LEGACY-PERSIST N4 | [Assertion](#legacy-persist-n4) | Not run | Unknown | Unassessed | Unassessed |
| LEGACY-IDENTITY P1 | [Assertion](#legacy-identity-p1) | Not run | Unknown | Unassessed | Unassessed |
| LEGACY-IDENTITY P2 | [Assertion](#legacy-identity-p2) | Not run | Unknown | Unassessed | Unassessed |
| LEGACY-IDENTITY P3 | [Assertion](#legacy-identity-p3) | Not run | Unknown | Unassessed | Unassessed |
| LEGACY-IDENTITY P4 | [Assertion](#legacy-identity-p4) | Not run | Unknown | Unassessed | Unassessed |
| LEGACY-IDENTITY P5 | [Assertion](#legacy-identity-p5) | Not run | Unknown | Unassessed | Unassessed |
| LEGACY-IDENTITY P6 | [Assertion](#legacy-identity-p6) | Not run | Unknown | Unassessed | Unassessed |
| LEGACY-IDENTITY N1 | [Assertion](#legacy-identity-n1) | Not run | Unknown | Unassessed | Unassessed |
| LEGACY-IDENTITY N2 | [Assertion](#legacy-identity-n2) | Not run | Unknown | Unassessed | Unassessed |
| LEGACY-IDENTITY N3 | [Assertion](#legacy-identity-n3) | Not run | Unknown | Unassessed | Unassessed |
| LEGACY-IDENTITY N4 | [Assertion](#legacy-identity-n4) | Not run | Unknown | Unassessed | Unassessed |
| LEGACY-IDENTITY N5 | [Assertion](#legacy-identity-n5) | Not run | Unknown | Unassessed | Unassessed |
| LEGACY-MUX | [Assertion](#legacy-mux) | Not run | Unknown | Unassessed | Unassessed |

| Consumer / output / prior evidence | Governing reference and candidate scope | Result | Evidence grade | Qualification | Admission |
|---|---|---|---|---|---|
| HA/Ingress routing | [HA checklist][ha]: root/prefix navigation, assets, bootstrap, GraphQL, websocket and SSE, reconnect and session expiry | Not run | Unknown | Unassessed | Unassessed |
| HA/Ingress trust | [HA checklist][ha]: denied untrusted/direct access and spoofed headers; selective publication independently checked | Not run | Unknown | Unassessed | Unassessed |
| HA/Ingress lifecycle and identity | [HA checklist][ha], [smoke runbook][smoke]: onboarding, restart/update, preserved configuration/instance identity, fresh defaults and consumer compatibility | Not run | Unknown | Unassessed | Unassessed |
| Explorer Pi | [Offline card][explorer] is fixture/build evidence only; Pi procedure pending owner assignment | Not run | Unknown | Unassessed | Unassessed |
| INT-12 eeBUS output binding | [Installation-type run sheet][installation-types] and [native participation owner][eebus-owner]; inspect each applicable peer or empty output | Not run | Unknown | Unassessed | Unassessed |
| INT-13 Matter output binding | [Installation-type run sheet][installation-types] and [native binding owner][matter-owner]; inspect the running bridge and record mapping gaps | Not run | Unknown | Unassessed | Unassessed |
| Prior RTU evidence applicability | [R01 upstream PR][rtu], [J19 gateway PR][rtu-pin]; historical evidence only, no repeated hardware session scheduled | Not run | Unknown | Unassessed | Unassessed |

The Huawei Modbus TCP rows below cover each gateway family of the
[multi-endpoint contract][modbus-multi]. The gateway composes the admitted SmartLogger/S-Dongle read-only PV slice;
EMMA remains withheld (`NO_ADMITTED_CHILD_PROFILE`) until its native contract
admits acquisition. Every physical row remains **Not run** until the separately
authorized hardware session supplies evidence. The
per-row evidence record rule above applies to each row; a family summary
cannot replace its four rows. Each row names its governing references: the
[PV composition][huawei-pv-composition], the [PV mapping][huawei-pv], the
withheld-only [storage][huawei-storage] and [gateway-meter][huawei-meter]
gates, and the [storage, meter and Portal composition][huawei-h11] with its
offline composed fixture. Those references govern the procedure only. Offline
fixtures fill no result cell.

| Case / family | Governing reference and scope | Result | Evidence grade | Qualification | Admission |
|---|---|---|---|---|---|
| HUAWEI-SMARTLOGGER identity | [Multi-endpoint contract][modbus-multi] and [PV composition][huawei-pv-composition], family `huawei.smartlogger`: the declared family's own bounded identity reads on one configured instance; no other family's reads | Not run | Unknown | Unassessed | Unassessed |
| HUAWEI-SMARTLOGGER monitoring publication | [Multi-endpoint contract][modbus-multi], [PV mapping][huawei-pv], [storage gate][huawei-storage], [gateway-meter gate][huawei-meter] and [Portal contribution][huawei-h11], family `huawei.smartlogger`: per-instance publication under the instance source and asset rule; withheld instances publish nothing; no storage or meter fact is published while both gates are withheld-only | Not run | Unknown | Unassessed | Unassessed |
| HUAWEI-SMARTLOGGER degraded and reconnect | [Multi-endpoint contract][modbus-multi] and [PV composition][huawei-pv-composition], family `huawei.smartlogger`: per-instance failure isolation, one request in flight with the configured gap and settle wait, reconnect backoff; other instances, eBUS, HTTP and MCP unaffected | Not run | Unknown | Unassessed | Unassessed |
| HUAWEI-SMARTLOGGER negative cross-family | [Multi-endpoint contract][modbus-multi] and [composed fixture][huawei-h11], family `huawei.smartlogger`: an instance facing another family's identity is withheld and never switches family | Not run | Unknown | Unassessed | Unassessed |
| HUAWEI-EMMA identity | [Multi-endpoint contract][modbus-multi] and [registry issue 199][registry-199] (withheld `NO_ADMITTED_CHILD_PROFILE`), family `huawei.emma`: the declared family's own bounded identity reads on one configured instance; no other family's reads | Not run | Unknown | Unassessed | Unassessed |
| HUAWEI-EMMA monitoring publication | [Multi-endpoint contract][modbus-multi] and [registry issue 199][registry-199] (withheld `NO_ADMITTED_CHILD_PROFILE`), family `huawei.emma`: per-instance publication under the instance source and asset rule; withheld instances publish nothing | Not run | Unknown | Unassessed | Unassessed |
| HUAWEI-EMMA degraded and reconnect | [Multi-endpoint contract][modbus-multi] and [registry issue 199][registry-199] (withheld `NO_ADMITTED_CHILD_PROFILE`), family `huawei.emma`: per-instance failure isolation, one request in flight with the configured gap and settle wait, reconnect backoff; other instances, eBUS, HTTP and MCP unaffected | Not run | Unknown | Unassessed | Unassessed |
| HUAWEI-EMMA negative cross-family | [Multi-endpoint contract][modbus-multi] and [registry issue 199][registry-199] (withheld `NO_ADMITTED_CHILD_PROFILE`), family `huawei.emma`: an instance facing another family's identity is withheld and never switches family | Not run | Unknown | Unassessed | Unassessed |
| HUAWEI-SDONGLE identity | [Multi-endpoint contract][modbus-multi] and [PV composition][huawei-pv-composition], family `huawei.sdongle`: the declared family's own bounded identity reads on one configured instance; no other family's reads | Not run | Unknown | Unassessed | Unassessed |
| HUAWEI-SDONGLE monitoring publication | [Multi-endpoint contract][modbus-multi], [PV mapping][huawei-pv], [storage gate][huawei-storage], [gateway-meter gate][huawei-meter] and [Portal contribution][huawei-h11], family `huawei.sdongle`: per-instance publication under the instance source and asset rule; withheld instances publish nothing; no storage or meter fact is published while both gates are withheld-only | Not run | Unknown | Unassessed | Unassessed |
| HUAWEI-SDONGLE degraded and reconnect | [Multi-endpoint contract][modbus-multi] and [PV composition][huawei-pv-composition], family `huawei.sdongle`: per-instance failure isolation, one request in flight with the configured gap and settle wait, reconnect backoff; other instances, eBUS, HTTP and MCP unaffected | Not run | Unknown | Unassessed | Unassessed |
| HUAWEI-SDONGLE negative cross-family | [Multi-endpoint contract][modbus-multi] and [composed fixture][huawei-h11], family `huawei.sdongle`: an instance facing another family's identity is withheld and never switches family | Not run | Unknown | Unassessed | Unassessed |

### Prior RTU evidence and its limits

The R01/J19 record (modbus PR #40) reports all checks passing in a one-time read-only
run of function codes 03 and 04 against a standard Modbus RTU server device through a
USB-to-RS-485 adapter family on Linux aarch64, using 8N1 and a deliberately stale
starting speed. Scope covered open/speed inheritance, a long chunked FC03 response,
200 back-to-back reads, absent-unit timeout and recovery, two concurrent callers,
close/reopen and an unsupported-function exception. It is recorded on
[helianthus-modbus PR #40][rtu] and consumed by [gateway PR #1092][rtu-pin]
for the dependency pin only.

This is prior upstream PR-head evidence for one adapter family and read-only
operations; qualification stays fixture-only. It is not a gateway candidate PASS
and is not scheduled for repeat. The blank applicability row above remains
Not run / Unknown for this candidate. Retain the historical result with its scope;
do not convert it into a new live acceptance claim or use it to bypass a triggered
offline RTU gate.

## Retained acceptance assertions

These are the assertions of the 22 retained rows above, and this page is their
rule. Each entry gives what the check **demands** and what holds **today** for
the gateway and for the `ebusreg`
([helianthus-ebusreg](https://github.com/Project-Helianthus/helianthus-ebusreg))
and `ebusgo`
([helianthus-ebusgo](https://github.com/Project-Helianthus/helianthus-ebusgo))
versions it pins in `go.mod`. A code path without a repository name is in this
repository. Addresses and timing values identify controlled scenarios; they are
not defaults for every installation. Stating an assertion is not running it:
every row stays **Not run** until its evidence record exists.

### LEGACY-PERSIST

The state file is `/data/runtime_state.json` unless `-runtime-state-path` names
another one. The gateway writes it (`internal/runtimestate/`,
`cmd/gateway/gateway_runtime_state.go`).

#### LEGACY-PERSIST P1

- **Demands:** after a gateway restart, `meta.instance_guid` in the state file
  equals the Home Assistant integration's `config_entry.unique_id`; the GUID is
  not regenerated.
- **Today:** the gateway never generates a GUID. It keeps the one in the file
  unless `-instance-guid` supplies a different value, which replaces the saved
  one at startup. The mDNS TXT `instance_guid` carries the flag value, not the
  file's (`gatewayMDNSText`, `cmd/gateway/gateway_cli.go`). How the add-on
  supplies the flag and how the integration sets `unique_id` is not established
  by this repository.

#### LEGACY-PERSIST P2

- **Demands:** cached members `0x08`, `0x15` and `0x26` become `verified` with
  `last_source=directed_07_04` within 5 seconds after source selection warmup,
  and the responder count rises by at least 3.
- **Today:** `ebusreg` `driver/ebus_revalidate.go` probes cached members with a
  directed `07 04`, first right after source admission and then every 15
  minutes, at most 32 per cycle. No code bounds the cycle to 5 seconds, so the
  session measures it. The count is the key `responder` of
  `ebus_runtime_state_revalidate_total` on `/debug/vars`, not on `/metrics`. The
  state file shows the new confidence only after its next write (periodic, every
  15 minutes, or at shutdown), so the file cannot show the 5 seconds.

#### LEGACY-PERSIST P3

- **Demands:** a planted cached phantom `0x99` is removed after the first failed
  `07 04`, is absent from the registry and from the persisted state, and raises
  the no-reply count once.
- **Today:** this holds for a probe that ends without a reply (timeout, NACK or
  no such device): the member is evicted at once and the key `no_reply` of
  `ebus_runtime_state_revalidate_total` rises (`ebusreg`
  `driver/ebus_revalidate.go`). A collision, CRC or payload error counts as
  `inconclusive` and keeps the member, and so does passive traffic from it that
  is observed after the probe. The file drops the member at its next write.

#### LEGACY-PERSIST P4

- **Demands:** a truncated or corrupt state file is quarantined and startup
  continues with an empty cache, an error log and no panic or abnormal gateway
  exit. The add-on case of a corrupt state file beside a valid legacy state
  still follows N4.
- **Today:** the file is renamed to `<path>.corrupt-<YYYYMMDDTHHMMSSZ>` and the
  gateway starts with an empty state. The log line is a warning, not an error
  (`internal/runtimestate/runtimestate.go`). See N4 for the legacy case.

#### LEGACY-PERSIST P5

- **Demands:** the transport matrix run after the change has zero unexpected
  fail and zero unexpected xpass against its baseline.
- **Today:** the `T01` to `T88` matrix is retired. The `adaptermux-v2` cells
  named by the [hardware session run sheet](hardware-session-run-sheet.md) take
  its place, and a planned or infrastructure-blocked cell keeps its declared
  reason.

#### LEGACY-PERSIST P6

- **Demands:** killing the gateway during a write leaves a wholly old or wholly
  new file, never partial content, and the write-reason metric records the
  fault.
- **Today:** a write goes to `<path>.tmp`, is synced and is renamed over the
  file (`atomicWrite`, `internal/runtimestate/runtimestate.go`); the directory
  sync is best effort. The gateway connects no metrics hook to the store
  (`loadGatewayRuntimeState` sets no `Metrics`), so no write-reason metric is
  exported and that part cannot be observed. A write that fails while the
  process lives logs `runtime_state: persist failed; keeping dirty for retry`.

#### LEGACY-PERSIST N1

- **Demands:** a cached `unidentified` member cannot become `verified` without a
  `07 04` reply in the current session; passive corroboration stays a separate
  state.
- **Today:** only a directed reply sets `verified` (`ebusreg`
  `driver/ebus_revalidate.go`). Passive traffic keeps the existing confidence
  and adds an unknown member as `corroborated`
  (`RefreshKnownBusMemberPresence`, `internal/runtimestate/runtimestate.go`).

#### LEGACY-PERSIST N2

- **Demands:** later writes never change `meta.instance_guid` after its first
  persist, which happens within the first second.
- **Today:** later writes of a running gateway keep it
  (`EagerPersistInstanceGUID`, `internal/runtimestate/runtimestate.go`). A
  restart with a different `-instance-guid` replaces it, as P1 states.

#### LEGACY-PERSIST N3

- **Demands:** `ebus.schema_version=99` is ignored for that namespace; gateway
  startup and the other namespaces continue, with a warning.
- **Today:** this holds for any `ebus` schema version other than 1. The next
  write does not keep the ignored namespace, so copy the file before this check.

#### LEGACY-PERSIST N4

- **Demands:** a skipped manual migration yields the stable token
  `HELIANTHUS_MIGRATION_REQUIRED`, a marker, exit 1, no gateway start and no
  generated replacement GUID.
- **Today:** no migration of older state is planned before the first release.
  The gateway reads no legacy state and has neither the token nor the marker; it
  generates no GUID. Whether the add-on performs such a check is not established
  by this repository.

### LEGACY-IDENTITY

Static seeds are the `-enable-static-seed-table` option, off by default. Read
`discovery_source` and `verification_state` of an address from the
eBUS driver member `query.devices`. The passive address inserter (`ebusreg`
`driver/ebus_address_table.go`) runs after source admission on a configuration
with a passive lane.

#### LEGACY-IDENTITY P1

- **Demands:** with static seeds off, passive `0xF1` observations produce the
  companion `0xF6` as `passive_observed` / `corroborated` only after the
  required second corroboration.
- **Today:** the inserter counts only a positively acknowledged request or a
  broadcast. The second qualifying observation comes at least 5 seconds after
  the first (`passiveCompanionCorroborationInterval`). Two exceptions insert the
  companion at once: it is itself the target of a request, or its source has a
  current direct identity witness (`ebusreg`
  `registry/admit_passive_companion.go`).

#### LEGACY-IDENTITY P2

- **Demands:** with static seeds on, `0x04` appears as `static_seed` /
  `candidate`.
- **Today:** that is how the seed registers it (`ebusreg`
  `driver/ebus_static_seed.go`, `vaillant/productids/static_seeds.go`); one seed
  entry holds `0xF1`, `0xF6`, `0x04` and `0xFF`. Later observation can advance
  `verification_state` while `discovery_source` stays `static_seed`.

#### LEGACY-IDENTITY P3

- **Demands:** with static seeds on, `0xEC` appears as `static_seed` /
  `candidate`.
- **Today:** that is how the seed registers it (same code as P2); its seed entry
  also holds `0x15`. Later observation can advance `verification_state` while
  `discovery_source` stays `static_seed`.

#### LEGACY-IDENTITY P4

- **Demands:** existing `0x08`, `0x15` and `0x26` devices stay
  `identity_confirmed`; no regression.
- **Today:** the state is set when an identification response confirms the
  address (`confirmScanIdentity`, `ebusreg` `registry/registry_registration.go`).

#### LEGACY-IDENTITY P5

- **Demands:** bus admission stays active with selected source `0x7F`, companion
  target `0x84` and a successful active probe.
- **Today:** the source is selected, not fixed: the last admitted source is
  tried first, then the policy order, which starts `0xFF`, `0x7F` (`ebusgo`
  `protocol/source_address_selection.go`). `0x84` is the companion of `0x7F`.
  Read `bus_admission` in GraphQL `bus_summary { status }`. It reports
  `active_probe_passed` for any active state, even without a probe reason
  (`bus_observability_host.go`), and only the warmup method runs a probe
  (`ebusreg` `driver/ebus_admission_flow.go`), so the status alone does not show
  that a probe ran.

#### LEGACY-IDENTITY P6

- **Demands:** the transport matrix has zero unexpected fail or xpass deltas;
  infrastructure-blocked cases keep their declared reason.
- **Today:** the `T01` to `T88` matrix is retired; the `adaptermux-v2` cells of
  the run sheet take its place, as for LEGACY-PERSIST P5.

#### LEGACY-IDENTITY N1

- **Demands:** NACK-only traffic for a nonexistent `0x99` does not insert a
  device.
- **Today:** this holds: the inserter acts on a request only with a positive
  acknowledgement.

#### LEGACY-IDENTITY N2

- **Demands:** broadcast bytes `0xFE` / `0xFF` do not become device slots merely
  from their destination class.
- **Today:** this holds: a broadcast inserts at most its source and that
  source's companion, never its destination, and `0xFE` is never inserted.

#### LEGACY-IDENTITY N3

- **Demands:** an acknowledgement-position byte `0xFF` does not insert unless it
  is separately evidenced as a frame-start source or destination.
- **Today:** the inserter takes addresses only from the request source, its
  companion and the request target, never from the acknowledgement. `0xFF` is
  also a real source address (companion `0x04`), so its own traffic, an
  acknowledged request to it or a static seed can insert it.

#### LEGACY-IDENTITY N4

- **Demands:** the gateway's own source `0x7F` is not inserted as a device.
- **Today:** the excluded addresses are the admitted source and its companion,
  not a fixed `0x7F`. With another selected source, `0x7F` is an ordinary
  address.

#### LEGACY-IDENTITY N5

- **Demands:** one corroboration cannot insert the companion `0xF6`; the second
  qualifying observation after the window inserts it.
- **Today:** the window is 5 seconds, with the two exceptions that P1 states.

### LEGACY-MUX

**Demands**, as the minimum acceptance of a corrective successor:

1. Preserve or deliberately replace the narrow predicate: pending echo, zero
   matched bytes, first write byte, unexpected initiator-class symbol. The byte
   reaches the existing collision classifier; do not drop it or broaden the
   bypass to later or noise bytes.
2. Add deterministic positive and negative tests for first-byte arbitration
   loss, and separate tests or a disposition for the later missing echo and
   response-interleaving modes.
3. Keep the historical floor of 500 contention events per hour when reproducing
   that exact qualification claim; a quieter window cannot be relabelled as its
   GO. First inspect the current implementation and published contract. If the
   new acceptance uses a different controlled contention method, document how it
   covers the old failure mode and distinguish the new result from the
   historical qualification; do not infer a waiver.
4. Keep the observable targets: all 12 B524-backed MCP planes non-null within 60
   seconds of add-on startup; `discoverB524Root` resolves `0x15` within 60
   seconds of request start; the `round9_absorb_entered_total` slope is 0 per
   minute over 90 minutes; the post-grant ACK rate is at most 10 per hour; the
   collision rate is at most 1.5 times the recorded baseline (historically about
   825 per hour).
5. Rerun the applicable race, unit and integration tests and the transport
   matrix with no unexpected fail or xpass, and verify the exact gateway and
   add-on package and BOM used for the live result.
6. If the selected outcome is rollback, prove restoration against the same
   deterministic and live criteria. If it is waiver, record the exact
   unqualified mode, affected products, operational limit, expiry or revisit
   condition and an explicit Board decision.

**Today:**

- The predicate of item 1 is implemented as stated, in the multiplexer in
  `ebusgo` (`decideDataSymbol`, `adaptermux/received_symbol.go`), and the byte
  reaches `classifyEchoValue` (`protocol/bus_echo.go`). The multiplexer also
  releases gateway ownership at once on that loss and on a foreign initiator
  after the transaction has ended, and a failed escape-pair echo ends as a
  collision. Later and noise bytes are still dropped during a write.
- The offline tests of item 2 are in `ebusgo`:
  `adaptermux/f_new_29_arbitration_revalidate_test.go`,
  `protocol/bus_first_byte_collision_test.go` and
  `adaptermux/issue993_bus_integration_test.go`. The last one injects 500 offline
  events and claims no live rate or duration, so it does not meet the floor of
  item 3.
- Item 4: which 12 planes are meant is unknown. `discoverB524Root` is in
  `ebusreg` `driver/vaillant/owner/`. The absorb counter is served as
  `helianthus_round9_absorb_entered_total` on `/metrics`; it counts
  `absorbPayloadAaAutoSyn` (`ebusgo` `protocol/bus_echo.go`), which the code
  describes as the intended filter in direct-adapter mode. Post-grant ACK is
  `ebus_active_echo_mismatch_subclass_total{subclass="post_grant_ack"}` and
  collisions are
  `ebus_errors_total{class="collision",phase="request",scope="active"}`. The
  multiplexer's releases are
  `ebus_adaptermux_foreign_initiator_releases_total`.
- Item 5: the transport matrix is the `adaptermux-v2` cells of the run sheet, as
  for LEGACY-PERSIST P5.

[issue-1099]: https://github.com/Project-Helianthus/helianthus-gateway/issues/1099
[issue-1118]: https://github.com/Project-Helianthus/helianthus-gateway/issues/1118
[project]: https://github.com/orgs/Project-Helianthus/projects/2
[k05]: https://github.com/Project-Helianthus/helianthus-docs-ebus/blob/main/development/esera-passive-evidence-package.md
[k06]: https://github.com/Project-Helianthus/helianthus-docs-ebus/blob/main/development/ad01-ad12-evidence-index.md#retained-rows
[matrix]: https://github.com/Project-Helianthus/helianthus-docs-ebus/blob/main/development/smoke-matrix.md#matrix-coverage
[px]: https://github.com/Project-Helianthus/helianthus-docs-ebus/blob/main/development/smoke-matrix.md#proxy-semantics-adjunct-gate-px01px12
[p03]: https://github.com/Project-Helianthus/helianthus-docs-ebus/blob/main/development/smoke-matrix.md#observe-first-proof-note
[enh]: https://github.com/Project-Helianthus/helianthus-docs-ebus/blob/main/protocols/enh.md
[ens]: https://github.com/Project-Helianthus/helianthus-docs-ebus/blob/main/protocols/ens.md
[m44]: https://github.com/Project-Helianthus/helianthus-ha-addon/blob/main/docs/candidate-metadata-contract.md
[k25]: https://github.com/Project-Helianthus/helianthus-ha-addon/blob/main/RELEASE_COHORT.md
[ha]: https://github.com/Project-Helianthus/helianthus-ha-addon/blob/main/docs/portal-ingress-offline-acceptance.md
[smoke]: https://github.com/Project-Helianthus/helianthus-ha-addon/blob/main/SMOKE_RUNBOOK.md
[explorer]: https://github.com/Project-Helianthus/helianthus-vrc-explorer/blob/main/docs/offline-acceptance.md
[explorer-repo]: https://github.com/Project-Helianthus/helianthus-vrc-explorer
[eebus-owner]: https://github.com/Project-Helianthus/helianthus-eebusreg/issues/137
[matter-owner]: https://github.com/Project-Helianthus/helianthus-matterreg/issues/4
[rtu]: https://github.com/Project-Helianthus/helianthus-modbus/pull/40
[rtu-pin]: https://github.com/Project-Helianthus/helianthus-gateway/pull/1092
[modbus-multi]: https://github.com/Project-Helianthus/helianthus-docs-modbus/blob/main/api/modbus-multi-endpoint-runtime.md
[huawei-pv-composition]: ../architecture/managed-sidecar-composition.md#huawei-read-only-pv-composition
[huawei-h11]: ../architecture/managed-sidecar-composition.md#huawei-storage-meter-and-portal-contribution
[huawei-pv]: https://github.com/Project-Helianthus/helianthus-docs-semantic/blob/main/api/v1/mappings/huawei-sun2000-pv-v1.md
[huawei-storage]: https://github.com/Project-Helianthus/helianthus-docs-semantic/blob/main/api/v1/mappings/huawei-luna2000-storage-v1.md
[huawei-meter]: https://github.com/Project-Helianthus/helianthus-docs-semantic/blob/main/api/v1/mappings/huawei-gateway-meter-infrastructure-v1.md
[registry-199]: https://github.com/Project-Helianthus/helianthus-modbusreg/issues/199


## Huawei managed PV slice

Refs [gateway issue 1363](https://github.com/Project-Helianthus/helianthus-gateway/issues/1363).
SmartLogger/S-Dongle composition has synthetic TCP replay coverage under
`TestH10`, including identity admission, typed PV mapping, shared MCP/GraphQL
snapshots, child isolation, source withdrawal and successor fencing. These
fixtures establish no physical qualification. The focused mapping gate is
`bash scripts/huawei_pv_semreg_gate.sh`. From a standalone clone, it runs
the [Modbus Registry mapping](https://github.com/Project-Helianthus/helianthus-modbusreg/blob/main/driverdata/families/mapping-gates/huawei-sun2000-pv-v1.md)
vectors from the driver version selected by `go.mod`, using that revision's
pinned public references. The focused host test verifies inverter-linked string
resources and their voltage, current and derived power in one publication.
A completed focused/full gate result remains necessary before shipping.
EMMA stays withheld as `NO_ADMITTED_CHILD_PROFILE`, pending
[registry issue 199](https://github.com/Project-Helianthus/helianthus-modbusreg/issues/199).
Storage, meter, Portal and live-device acceptance remain outside this slice.

## Huawei storage, meter and Portal slice

Refs [gateway issue 1364](https://github.com/Project-Helianthus/helianthus-gateway/issues/1364).
`TestH11` covers one composed offline fixture through the managed setup
entrypoint and lifecycle. The fixture has synthetic SmartLogger and S-Dongle
instances, a withheld EMMA instance, two cross-family instances and the existing
SunSpec instance. The test covers lifecycle, publication, GraphQL, MCP, the
per-instance Portal contribution, STOP and RESTART. The storage and gateway-meter
gates are withheld-only, so no storage or meter fact is published, and the
instance status names both explicit native losses. These fixtures establish
this bounded software chain only, not family support, physical qualification or
hardware acceptance. Every physical row above remains **Not run**.

[installation-types]: installation-types-run-sheet.md
