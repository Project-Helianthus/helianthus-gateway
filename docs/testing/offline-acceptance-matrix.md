# Offline acceptance matrix

This matrix is the offline step of the release before the hardware session. It records which test of this
repository proves each device family on each surface, on the graph axis and under each condition, through the
composed gateway at the candidate's bill of materials. It is offline composition evidence only: it reports no
hardware result and qualifies no device. The hardware session follows the
[consolidated candidate handoff](consolidated-candidate-handoff.md) and the
[hardware acceptance catalog](hardware-acceptance-catalog.md).

The machine-readable source is [`offline-acceptance-matrix.json`](offline-acceptance-matrix.json), format
`helianthus-offline-acceptance-matrix/1`. The tables at the end of this page are generated from it by
`python3 scripts/offline_acceptance_matrix.py render`, and `python3 scripts/offline_acceptance_matrix.py check`
fails when they differ, so the page and the matrix cannot drift.

## Axes

1. **Family x surface.** Every device family by native MCP, semantic MCP, GraphQL, the Portal, the Home Assistant
   consumer contract, the Prometheus semantic families, the Prometheus native point families, the eeBUS output
   binding and the Matter output binding. Families are device families, never models.
2. **Family x graph.** Per family: canonical resources, relation instances, plane memberships, lens retrieval
   parity across GraphQL, semantic MCP and the Portal, and target reports that cite their lens.
3. **Family x condition.** Normal, degraded, reset, partial failure, stale generation, identity conflict, unknown
   capability and cleanup, each its own cell with its own explicit result; none is implied by a passing driver
   test.
4. **Graph negatives**, checked once across families: duplicate identity, false join, missing membership, stale
   relation, dangling endpoint, identity drift across planes and restart, unauthorized control.

## Cell states

A cell is `{state, test, reason, issue}`.

| State | Meaning | Rule |
|---|---|---|
| `not_run` | No evidence yet. | Names no test. Blocks closing the release's offline acceptance. |
| `pass` | A named test of this repository exercises the cell through the composed gateway (the managed setup entry point and lifecycle, with a replayed or synthetic source), not an injected provider alone. | `test` names a test that exists. |
| `not_applicable` | The cell cannot exist for this family. | Needs a one-line `reason`. Names no test. |
| `not_in_0_7` | The cell is recorded as outside the release. | Needs a one-line `reason` and the owner `issue` as `<repo>#<number>`. Names no test. |

Driver or module readiness alone never fills a cell. Missing real acquisition in the composition leaves the cell
`not_run`, and the candidate is software-incomplete.

A Go test is named as `<package directory> <TestName>` and exists when a `_test.go` file in that directory
declares the `go test` entry point `func <TestName>(t *testing.T)`, where `TestName` is `Test` or `Test` followed
by a character that is not a lower-case letter, and that file is part of the build of the release target: `linux`
on every release architecture (`amd64`, `arm64`, `arm`, `386`), with and without the race detector. A file that a
file-name suffix or a `//go:build` (or legacy `// +build`) constraint excludes from any of those builds, or whose
name starts with `_` or `.`, or that carries more than one `//go:build` line or `// +build` lines that differ from
its `//go:build` line, or a `// +build` line without a blank line after it before the package clause, is never
evidence; a custom build tag is unset. A Python test is named as
`<script path> <test_name>` and exists when `test_name` starts with `test` and the test runner collects it: a
module-level `def <test_name>(`, or a method of a module-level class the runner collects (a subclass of
`unittest.TestCase`, or a class named `Test...` that neither defines `__init__` or `__new__` nor inherits one from a
class of the same module), never of a class whose own or inherited `__test__` is `False`. A `test_` function nested inside another
function or inside an uncollected class is never a test. A helper declared in a test file is never a test, and a
declaration-like line inside a comment or a string literal is never a declaration. Test names describe behaviour;
normative conformance identifiers stay in the tests as traceability only and claim no certification.

A `pass` cell in this matrix names a test that starts the gateway through its lifecycle entry point (`run`) or
composes the managed drivers through the managed setup (`prepareManagedSidecars` with the driver manager), runs
the family's own acquisition against a replayed or synthetic source, and asserts that cell's surface or condition
itself. A test that composes the parts by hand, injects a factory that publishes facts, or reads a provider
without its surface leaves the cell `not_run`.

## How a cell is filled

The pull request that adds or names the proving test edits the cell (`state`, `test`) in the same change and
regenerates the tables below with the `render` command. The validator fails when an axis member has no cell, when
a cell names an unknown member, when a member or cell appears twice, when a `pass` cell names no test or a test
that does not exist, when a `not_applicable` or `not_in_0_7` cell has no one-line reason, when a `not_in_0_7` cell
has no owner issue, and when the tables below differ from the matrix. The local gate runs the validator and its
tests.

`python3 scripts/offline_acceptance_matrix.py check --require-complete` also fails on any `not_run` cell and
prints the count per axis. It is run once, by hand, against the frozen candidate when the release's offline
acceptance is closed; it is not part of the local gate.

## Recorded fieldbus tests

The Gree VRF and Growatt battery management, PCS and LINK family rows share the
managed host harness in [recorded_fieldbus_test.go](../../cmd/gateway/recorded_fieldbus_test.go).
It exercises the registered driver through its receive-only recorded input.
[Gateway #2017](https://github.com/Project-Helianthus/helianthus-gateway/issues/2017),
[Gateway #2024](https://github.com/Project-Helianthus/helianthus-gateway/issues/2024),
[Gateway #2025](https://github.com/Project-Helianthus/helianthus-gateway/issues/2025),
[Gateway #2026](https://github.com/Project-Helianthus/helianthus-gateway/issues/2026)

1. Prepare the ordinary instance configuration with `prepareManagedSidecars` and
   pass its host instances to `startRecordedFieldbusHost`. Supply a nonzero clock
   origin and the expected interface names with an input per open. Each input has
   a configured interface index and holds opaque records with a per-open
   sequence and a receipt offset from the origin.
2. Wait for the first receive, then use `deliver` to queue a record and wait for
   the next receive. Assert the family behavior through the surface or
   lifecycle condition the matrix cell names.
3. For a restart, arrange a second input on the same interface. Wait for
   cancellation and close on the original input and for the replacement to run.
   Use `enqueue` on the retired input to release a late record at that point.
   Drive the replacement on its own input and check the served result.

`TestManagedRecordedFieldbusLifecycle` covers the harness lifecycle. Family
surface and condition results are recorded by their respective tests.

## OutBack release scope

The existing SunSpec overlay is part of the 0.7 SunSpec path. Its composed acceptance evidence is tracked
under `sunspec_inverter`. The `outback_power` row covers the dedicated OutBack provider and its qualification,
scheduled for 0.8. The retained OutBack status tool has fixture coverage and is uncomposed in the production
gateway. [Gateway issue #1467](https://github.com/Project-Helianthus/helianthus-gateway/issues/1467#issuecomment-6959979102)

## Known gaps among the named tests

Cells that were named earlier and are `not_run` again, because the test at hand does not assert the cell:

- `growatt_bms_rs485` x `semantic_mcp` and `cleanup`: the test publishes the values of this family through an
  injected factory, so the family's own acquisition does not run.

## Generated tables

<!-- offline-acceptance-matrix:begin (generated by scripts/offline_acceptance_matrix.py render) -->
### Cell counts

| Axis | Cells | `not_run` | `pass` | `not_applicable` | `not_in_0_7` |
|---|---|---|---|---|---|
| `family_surface` | 135 | 33 | 84 | 0 | 18 |
| `family_graph` | 75 | 35 | 30 | 0 | 10 |
| `family_condition` | 120 | 13 | 91 | 0 | 16 |
| `graph_negative` | 7 | 7 | 0 | 0 | 0 |
| total | 337 | 88 | 205 | 0 | 44 |

### Families

| Family | Title | Release |
|---|---|---|
| `ebus_vaillant` | eBUS heating system with a vendor system controller | `in_0_7` |
| `ebus_heat_source_only` | eBUS heat source without a system controller | `in_0_7` |
| `eebus_energy_manager` | eeBUS peer (SHIP and SPINE) | `in_0_7` |
| `sunspec_inverter` | SunSpec inverter family over Modbus TCP | `in_0_7` |
| `huawei_smartlogger` | Huawei SmartLogger gateway over Modbus TCP | `in_0_7` |
| `huawei_sdongle` | Huawei S-Dongle gateway over Modbus TCP | `in_0_7` |
| `huawei_energy_manager` | Huawei energy manager over Modbus TCP | `withheld_by_contract` |
| `growatt_inverter_rtu` | Growatt inverter family over Modbus RTU | `in_0_7` |
| `growatt_bms_rs485` | Growatt battery management over RS-485 | `in_0_7` |
| `growatt_bms_can` | Growatt low-voltage battery management over CAN | `in_0_7` |
| `growatt_bms_pcs_can` | Growatt battery management PCS link over CAN | `in_0_7` |
| `growatt_bms_link_can` | Growatt battery management LINK link over CAN | `in_0_7` |
| `tesla_wall_connector` | Tesla wall connector family | `in_0_7` |
| `outback_power` | OutBack power system via the dedicated Modbus TCP provider | `not_in_0_7` |
| `gree_vrf_can` | Gree VRF over CAN, receive-only | `in_0_7` |

### Surfaces

| Surface | Title |
|---|---|
| `native_mcp` | Native MCP (raw and typed native points) |
| `semantic_mcp` | Semantic MCP |
| `graphql` | GraphQL |
| `portal` | Portal contribution and navigation |
| `home_assistant` | Home Assistant consumer contract (replayed against the gateway surface) |
| `prometheus_semantic` | Prometheus semantic families |
| `prometheus_native` | Prometheus native point families (always composed) |
| `eebus_output` | eeBUS output binding |
| `matter_output` | Matter output binding |

### Graph rows

| Graph row | Title |
|---|---|
| `resources` | Canonical resources published with stable identity |
| `relations` | Relation instances published with both endpoints |
| `plane_membership` | Plane memberships equal the catalog for the resource kind |
| `lens_parity` | Lens retrieval returns the same resources and relations through GraphQL, semantic MCP and the Portal |
| `target_reports` | Target reports cite the lens they were produced from |

### Conditions

| Condition | Title |
|---|---|
| `normal` | Normal acquisition and publication |
| `degraded` | Degraded source: explicit state, no invented value |
| `reset` | Source reset or reconnect: generation fenced, publication resumes |
| `partial_failure` | One instance fails, the others and the HTTP surfaces continue |
| `stale_generation` | A late result of a replaced generation is discarded |
| `identity_conflict` | Conflicting identity evidence withholds admission |
| `unknown_capability` | An unknown capability stays unknown on every surface |
| `cleanup` | Stop releases resources and leaves no publication behind |

### Family x surface

| Family | `native_mcp` | `semantic_mcp` | `graphql` | `portal` | `home_assistant` | `prometheus_semantic` | `prometheus_native` | `eebus_output` | `matter_output` |
|---|---|---|---|---|---|---|---|---|---|
| `ebus_vaillant` | `pass` | `pass` | `pass` | `not_run` | `pass` | `pass` | `pass` | `not_run` | `not_run` |
| `ebus_heat_source_only` | `pass` | `pass` | `pass` | `not_run` | `pass` | `pass` | `pass` | `not_run` | `not_run` |
| `eebus_energy_manager` | `pass` | `pass` | `pass` | `pass` | `pass` | `pass` | `pass` | `not_run` | `not_run` |
| `sunspec_inverter` | `pass` | `pass` | `pass` | `not_run` | `pass` | `pass` | `pass` | `not_run` | `not_run` |
| `huawei_smartlogger` | `pass` | `pass` | `pass` | `not_run` | `pass` | `pass` | `pass` | `not_run` | `not_run` |
| `huawei_sdongle` | `pass` | `pass` | `pass` | `not_run` | `pass` | `pass` | `pass` | `not_run` | `not_run` |
| `huawei_energy_manager` | `not_in_0_7` | `not_in_0_7` | `not_in_0_7` | `not_in_0_7` | `not_in_0_7` | `not_in_0_7` | `not_in_0_7` | `not_in_0_7` | `not_in_0_7` |
| `growatt_inverter_rtu` | `pass` | `pass` | `pass` | `not_run` | `pass` | `pass` | `pass` | `not_run` | `not_run` |
| `growatt_bms_rs485` | `pass` | `pass` | `pass` | `pass` | `pass` | `pass` | `pass` | `not_run` | `not_run` |
| `growatt_bms_can` | `pass` | `pass` | `pass` | `pass` | `pass` | `pass` | `pass` | `not_run` | `not_run` |
| `growatt_bms_pcs_can` | `pass` | `pass` | `pass` | `pass` | `pass` | `pass` | `pass` | `not_run` | `not_run` |
| `growatt_bms_link_can` | `pass` | `pass` | `pass` | `pass` | `pass` | `pass` | `pass` | `not_run` | `not_run` |
| `tesla_wall_connector` | `pass` | `pass` | `pass` | `pass` | `pass` | `pass` | `pass` | `not_run` | `not_run` |
| `outback_power` | `not_in_0_7` | `not_in_0_7` | `not_in_0_7` | `not_in_0_7` | `not_in_0_7` | `not_in_0_7` | `not_in_0_7` | `not_in_0_7` | `not_in_0_7` |
| `gree_vrf_can` | `pass` | `pass` | `pass` | `not_run` | `pass` | `pass` | `pass` | `not_run` | `not_run` |

### Family x graph

| Family | `resources` | `relations` | `plane_membership` | `lens_parity` | `target_reports` |
|---|---|---|---|---|---|
| `ebus_vaillant` | `not_run` | `not_run` | `not_run` | `not_run` | `not_run` |
| `ebus_heat_source_only` | `not_run` | `not_run` | `not_run` | `not_run` | `not_run` |
| `eebus_energy_manager` | `pass` | `pass` | `pass` | `pass` | `pass` |
| `sunspec_inverter` | `not_run` | `not_run` | `not_run` | `not_run` | `not_run` |
| `huawei_smartlogger` | `not_run` | `not_run` | `not_run` | `not_run` | `not_run` |
| `huawei_sdongle` | `not_run` | `not_run` | `not_run` | `not_run` | `not_run` |
| `huawei_energy_manager` | `not_in_0_7` | `not_in_0_7` | `not_in_0_7` | `not_in_0_7` | `not_in_0_7` |
| `growatt_inverter_rtu` | `not_run` | `not_run` | `not_run` | `not_run` | `not_run` |
| `growatt_bms_rs485` | `pass` | `pass` | `pass` | `pass` | `pass` |
| `growatt_bms_can` | `pass` | `pass` | `pass` | `pass` | `pass` |
| `growatt_bms_pcs_can` | `pass` | `pass` | `pass` | `pass` | `pass` |
| `growatt_bms_link_can` | `pass` | `pass` | `pass` | `pass` | `pass` |
| `tesla_wall_connector` | `pass` | `pass` | `pass` | `pass` | `pass` |
| `outback_power` | `not_in_0_7` | `not_in_0_7` | `not_in_0_7` | `not_in_0_7` | `not_in_0_7` |
| `gree_vrf_can` | `not_run` | `not_run` | `not_run` | `not_run` | `not_run` |

### Family x condition

| Family | `normal` | `degraded` | `reset` | `partial_failure` | `stale_generation` | `identity_conflict` | `unknown_capability` | `cleanup` |
|---|---|---|---|---|---|---|---|---|
| `ebus_vaillant` | `pass` | `pass` | `pass` | `pass` | `pass` | `pass` | `not_run` | `pass` |
| `ebus_heat_source_only` | `pass` | `pass` | `pass` | `pass` | `pass` | `pass` | `not_run` | `pass` |
| `eebus_energy_manager` | `pass` | `pass` | `pass` | `pass` | `pass` | `pass` | `not_run` | `pass` |
| `sunspec_inverter` | `pass` | `pass` | `pass` | `pass` | `pass` | `pass` | `not_run` | `pass` |
| `huawei_smartlogger` | `pass` | `pass` | `pass` | `pass` | `pass` | `pass` | `not_run` | `pass` |
| `huawei_sdongle` | `pass` | `pass` | `pass` | `pass` | `pass` | `pass` | `not_run` | `pass` |
| `huawei_energy_manager` | `not_in_0_7` | `not_in_0_7` | `not_in_0_7` | `not_in_0_7` | `not_in_0_7` | `not_in_0_7` | `not_in_0_7` | `not_in_0_7` |
| `growatt_inverter_rtu` | `pass` | `pass` | `pass` | `pass` | `pass` | `pass` | `not_run` | `pass` |
| `growatt_bms_rs485` | `pass` | `pass` | `pass` | `pass` | `pass` | `pass` | `not_run` | `pass` |
| `growatt_bms_can` | `pass` | `pass` | `pass` | `pass` | `pass` | `pass` | `not_run` | `pass` |
| `growatt_bms_pcs_can` | `pass` | `pass` | `pass` | `pass` | `pass` | `pass` | `not_run` | `pass` |
| `growatt_bms_link_can` | `pass` | `pass` | `pass` | `pass` | `pass` | `pass` | `not_run` | `pass` |
| `tesla_wall_connector` | `pass` | `pass` | `pass` | `pass` | `pass` | `pass` | `not_run` | `pass` |
| `outback_power` | `not_in_0_7` | `not_in_0_7` | `not_in_0_7` | `not_in_0_7` | `not_in_0_7` | `not_in_0_7` | `not_in_0_7` | `not_in_0_7` |
| `gree_vrf_can` | `pass` | `pass` | `pass` | `pass` | `pass` | `pass` | `not_run` | `pass` |

### Graph negatives

| Graph negative | Title | State |
|---|---|---|
| `duplicate_identity` | Two sources of one device do not produce two resources | `not_run` |
| `false_join` | Two devices are not joined into one resource | `not_run` |
| `missing_membership` | A resource without a plane membership is refused, not published | `not_run` |
| `stale_relation` | A relation from a retired generation is not served as current | `not_run` |
| `dangling_endpoint` | A relation whose endpoint is absent is not published | `not_run` |
| `identity_drift` | A resource keeps one identity across planes and across a restart | `not_run` |
| `unauthorized_control` | Visibility in a plane grants no operation: a write on a resource without an admitted operation is refused before the bus | `not_run` |

### Cells with a test, a reason or an owner issue

| Cell | State | Test | Reason | Owner issue |
|---|---|---|---|---|
| family_surface ebus_vaillant x native_mcp | `pass` | cmd/gateway TestPF02HostedRetainedRegisterReceipt |  |  |
| family_surface ebus_vaillant x semantic_mcp | `pass` | cmd/gateway TestComposedHeatingReads |  |  |
| family_surface ebus_vaillant x graphql | `pass` | cmd/gateway TestComposedHeatingReads |  |  |
| family_surface ebus_vaillant x home_assistant | `pass` | cmd/gateway TestComposedHomeAssistantFamilies |  |  |
| family_surface ebus_vaillant x prometheus_semantic | `pass` | cmd/gateway TestComposedSemanticMetricsFamilies |  |  |
| family_surface ebus_vaillant x prometheus_native | `pass` | cmd/gateway TestNativePointScrapeManagedDriverClasses |  |  |
| family_surface ebus_heat_source_only x native_mcp | `pass` | cmd/gateway TestPF02HostedRetainedRegisterReceipt |  |  |
| family_surface ebus_heat_source_only x semantic_mcp | `pass` | cmd/gateway TestComposedHeatingReads |  |  |
| family_surface ebus_heat_source_only x graphql | `pass` | cmd/gateway TestComposedHeatingReads |  |  |
| family_surface ebus_heat_source_only x home_assistant | `pass` | cmd/gateway TestComposedHomeAssistantFamilies |  |  |
| family_surface ebus_heat_source_only x prometheus_semantic | `pass` | cmd/gateway TestComposedSemanticMetricsFamilies |  |  |
| family_surface ebus_heat_source_only x prometheus_native | `pass` | cmd/gateway TestNativePointScrapeManagedDriverClasses |  |  |
| family_surface eebus_energy_manager x native_mcp | `pass` | cmd/gateway TestComposedEnergyPeerReads |  |  |
| family_surface eebus_energy_manager x semantic_mcp | `pass` | cmd/gateway TestComposedEnergyPeerReads |  |  |
| family_surface eebus_energy_manager x graphql | `pass` | cmd/gateway TestComposedEnergyPeerReads |  |  |
| family_surface eebus_energy_manager x portal | `pass` | cmd/gateway TestComposedPeerGraphAndPortal |  |  |
| family_surface eebus_energy_manager x home_assistant | `pass` | cmd/gateway TestComposedHomeAssistantFamilies |  |  |
| family_surface eebus_energy_manager x prometheus_semantic | `pass` | cmd/gateway TestComposedSemanticMetricsFamilies |  |  |
| family_surface eebus_energy_manager x prometheus_native | `pass` | cmd/gateway TestComposedNativeMetricsFamilies |  |  |
| family_surface sunspec_inverter x native_mcp | `pass` | cmd/gateway TestComposedSunSpecInverterReads |  |  |
| family_surface sunspec_inverter x semantic_mcp | `pass` | cmd/gateway TestHostPhotovoltaicReachesEveryConsumer |  |  |
| family_surface sunspec_inverter x graphql | `pass` | cmd/gateway TestRecordedCurrentsAreTheDriverHostReplies |  |  |
| family_surface sunspec_inverter x home_assistant | `pass` | cmd/gateway TestComposedHomeAssistantFamilies |  |  |
| family_surface sunspec_inverter x prometheus_semantic | `pass` | cmd/gateway TestComposedSemanticMetricsFamilies |  |  |
| family_surface sunspec_inverter x prometheus_native | `pass` | cmd/gateway TestComposedNativeMetricsFamilies |  |  |
| family_surface huawei_smartlogger x native_mcp | `pass` | cmd/gateway TestComposedPlantLoggerReads |  |  |
| family_surface huawei_smartlogger x semantic_mcp | `pass` | cmd/gateway TestComposedPlantLoggerReads |  |  |
| family_surface huawei_smartlogger x graphql | `pass` | cmd/gateway TestComposedPlantLoggerReads |  |  |
| family_surface huawei_smartlogger x home_assistant | `pass` | cmd/gateway TestComposedHomeAssistantFamilies |  |  |
| family_surface huawei_smartlogger x prometheus_semantic | `pass` | cmd/gateway TestComposedSemanticMetricsFamilies |  |  |
| family_surface huawei_smartlogger x prometheus_native | `pass` | cmd/gateway TestComposedNativeMetricsFamilies |  |  |
| family_surface huawei_sdongle x native_mcp | `pass` | cmd/gateway TestComposedInverterDongleReads |  |  |
| family_surface huawei_sdongle x semantic_mcp | `pass` | cmd/gateway TestComposedInverterDongleReads |  |  |
| family_surface huawei_sdongle x graphql | `pass` | cmd/gateway TestComposedInverterDongleReads |  |  |
| family_surface huawei_sdongle x home_assistant | `pass` | cmd/gateway TestComposedHomeAssistantFamilies |  |  |
| family_surface huawei_sdongle x prometheus_semantic | `pass` | cmd/gateway TestComposedSemanticMetricsFamilies |  |  |
| family_surface huawei_sdongle x prometheus_native | `pass` | cmd/gateway TestComposedNativeMetricsFamilies |  |  |
| family_surface huawei_energy_manager x native_mcp | `not_in_0_7` |  | Acquisition of this family is withheld by its native contract (NO_ADMITTED_CHILD_PROFILE) until that contract admits it; the composed instance is never dialled and publishes nothing, so the cell cannot be exercised in the release. | helianthus-modbusreg#199 |
| family_surface huawei_energy_manager x semantic_mcp | `not_in_0_7` |  | Semantic publication of this family is withheld by its native contract (NO_ADMITTED_CHILD_PROFILE) until that contract admits acquisition; the composed instance publishes nothing. | helianthus-modbusreg#199 |
| family_surface huawei_energy_manager x graphql | `not_in_0_7` |  | Acquisition of this family is withheld by its native contract (NO_ADMITTED_CHILD_PROFILE) until that contract admits it; the composed instance is never dialled and publishes nothing, so the cell cannot be exercised in the release. | helianthus-modbusreg#199 |
| family_surface huawei_energy_manager x portal | `not_in_0_7` |  | Acquisition of this family is withheld by its native contract (NO_ADMITTED_CHILD_PROFILE) until that contract admits it; the composed instance is never dialled and publishes nothing, so the cell cannot be exercised in the release. | helianthus-modbusreg#199 |
| family_surface huawei_energy_manager x home_assistant | `not_in_0_7` |  | Acquisition of this family is withheld by its native contract (NO_ADMITTED_CHILD_PROFILE) until that contract admits it; the composed instance is never dialled and publishes nothing, so the cell cannot be exercised in the release. | helianthus-modbusreg#199 |
| family_surface huawei_energy_manager x prometheus_semantic | `not_in_0_7` |  | Semantic publication of this family is withheld by its native contract (NO_ADMITTED_CHILD_PROFILE) until that contract admits acquisition; the composed instance publishes nothing. | helianthus-modbusreg#199 |
| family_surface huawei_energy_manager x prometheus_native | `not_in_0_7` |  | Acquisition of this family is withheld by its native contract (NO_ADMITTED_CHILD_PROFILE) until that contract admits it; the composed instance is never dialled and publishes nothing, so the cell cannot be exercised in the release. | helianthus-modbusreg#199 |
| family_surface huawei_energy_manager x eebus_output | `not_in_0_7` |  | Acquisition of this family is withheld by its native contract (NO_ADMITTED_CHILD_PROFILE) until that contract admits it; the composed instance is never dialled and publishes nothing, so the cell cannot be exercised in the release. | helianthus-modbusreg#199 |
| family_surface huawei_energy_manager x matter_output | `not_in_0_7` |  | Acquisition of this family is withheld by its native contract (NO_ADMITTED_CHILD_PROFILE) until that contract admits it; the composed instance is never dialled and publishes nothing, so the cell cannot be exercised in the release. | helianthus-modbusreg#199 |
| family_surface growatt_inverter_rtu x native_mcp | `pass` | cmd/gateway TestComposedInverterRegisterReads |  |  |
| family_surface growatt_inverter_rtu x semantic_mcp | `pass` | cmd/gateway TestComposedInverterRegisterReads |  |  |
| family_surface growatt_inverter_rtu x graphql | `pass` | cmd/gateway TestComposedInverterRegisterReads |  |  |
| family_surface growatt_inverter_rtu x home_assistant | `pass` | cmd/gateway TestComposedHomeAssistantFamilies |  |  |
| family_surface growatt_inverter_rtu x prometheus_semantic | `pass` | cmd/gateway TestComposedSemanticMetricsFamilies |  |  |
| family_surface growatt_inverter_rtu x prometheus_native | `pass` | cmd/gateway TestComposedNativeMetricsFamilies |  |  |
| family_surface growatt_bms_rs485 x native_mcp | `pass` | cmd/gateway TestComposedBatterySerialReads |  |  |
| family_surface growatt_bms_rs485 x semantic_mcp | `pass` | cmd/gateway TestComposedBatterySerialReads |  |  |
| family_surface growatt_bms_rs485 x graphql | `pass` | cmd/gateway TestRecordedCurrentsAreTheDriverHostReplies |  |  |
| family_surface growatt_bms_rs485 x portal | `pass` | cmd/gateway TestComposedBatteryGraphAndPortal |  |  |
| family_surface growatt_bms_rs485 x home_assistant | `pass` | cmd/gateway TestComposedHomeAssistantFamilies |  |  |
| family_surface growatt_bms_rs485 x prometheus_semantic | `pass` | cmd/gateway TestComposedSemanticMetricsFamilies |  |  |
| family_surface growatt_bms_rs485 x prometheus_native | `pass` | cmd/gateway TestComposedNativeMetricsFamilies |  |  |
| family_surface growatt_bms_can x native_mcp | `pass` | cmd/gateway TestComposedBatteryModulesReads |  |  |
| family_surface growatt_bms_can x semantic_mcp | `pass` | cmd/gateway TestComposedBatteryModulesReads |  |  |
| family_surface growatt_bms_can x graphql | `pass` | cmd/gateway TestComposedBatteryModulesReads |  |  |
| family_surface growatt_bms_can x portal | `pass` | cmd/gateway TestComposedBatteryGraphAndPortal |  |  |
| family_surface growatt_bms_can x home_assistant | `pass` | cmd/gateway TestComposedHomeAssistantFamilies |  |  |
| family_surface growatt_bms_can x prometheus_semantic | `pass` | cmd/gateway TestComposedSemanticMetricsFamilies |  |  |
| family_surface growatt_bms_can x prometheus_native | `pass` | cmd/gateway TestComposedNativeMetricsFamilies |  |  |
| family_surface growatt_bms_pcs_can x native_mcp | `pass` | cmd/gateway TestComposedPowerConversionReads |  |  |
| family_surface growatt_bms_pcs_can x semantic_mcp | `pass` | cmd/gateway TestComposedPowerConversionReads |  |  |
| family_surface growatt_bms_pcs_can x graphql | `pass` | cmd/gateway TestComposedPowerConversionReads |  |  |
| family_surface growatt_bms_pcs_can x portal | `pass` | cmd/gateway TestComposedBatteryGraphAndPortal |  |  |
| family_surface growatt_bms_pcs_can x home_assistant | `pass` | cmd/gateway TestComposedHomeAssistantFamilies |  |  |
| family_surface growatt_bms_pcs_can x prometheus_semantic | `pass` | cmd/gateway TestComposedSemanticMetricsFamilies |  |  |
| family_surface growatt_bms_pcs_can x prometheus_native | `pass` | cmd/gateway TestComposedNativeMetricsFamilies |  |  |
| family_surface growatt_bms_link_can x native_mcp | `pass` | cmd/gateway TestComposedBatteryLinkReads |  |  |
| family_surface growatt_bms_link_can x semantic_mcp | `pass` | cmd/gateway TestComposedBatteryLinkReads |  |  |
| family_surface growatt_bms_link_can x graphql | `pass` | cmd/gateway TestComposedBatteryLinkReads |  |  |
| family_surface growatt_bms_link_can x portal | `pass` | cmd/gateway TestComposedBatteryGraphAndPortal |  |  |
| family_surface growatt_bms_link_can x home_assistant | `pass` | cmd/gateway TestComposedHomeAssistantFamilies |  |  |
| family_surface growatt_bms_link_can x prometheus_semantic | `pass` | cmd/gateway TestComposedSemanticMetricsFamilies |  |  |
| family_surface growatt_bms_link_can x prometheus_native | `pass` | cmd/gateway TestComposedNativeMetricsFamilies |  |  |
| family_surface tesla_wall_connector x native_mcp | `pass` | cmd/gateway TestComposedWallConnectorReads |  |  |
| family_surface tesla_wall_connector x semantic_mcp | `pass` | cmd/gateway TestComposedWallConnectorReads |  |  |
| family_surface tesla_wall_connector x graphql | `pass` | cmd/gateway TestRecordedCurrentsAreTheDriverHostReplies |  |  |
| family_surface tesla_wall_connector x portal | `pass` | cmd/gateway TestComposedWallConnectorGraphAndPortal |  |  |
| family_surface tesla_wall_connector x home_assistant | `pass` | cmd/gateway TestComposedHomeAssistantFamilies |  |  |
| family_surface tesla_wall_connector x prometheus_semantic | `pass` | cmd/gateway TestComposedSemanticMetricsFamilies |  |  |
| family_surface tesla_wall_connector x prometheus_native | `pass` | cmd/gateway TestComposedNativeMetricsFamilies |  |  |
| family_surface outback_power x native_mcp | `not_in_0_7` |  | Dedicated native MCP needs the 0.8 provider. The retained status tool has fixture coverage only. | helianthus-gateway#1467 |
| family_surface outback_power x semantic_mcp | `not_in_0_7` |  | OutBack semantic MCP needs the 0.8 provider's qualified publication. | helianthus-gateway#1467 |
| family_surface outback_power x graphql | `not_in_0_7` |  | OutBack GraphQL needs the 0.8 provider's qualified publication. | helianthus-gateway#1467 |
| family_surface outback_power x portal | `not_in_0_7` |  | An OutBack Portal view needs the 0.8 provider's qualified publication. | helianthus-gateway#1467 |
| family_surface outback_power x home_assistant | `not_in_0_7` |  | The OutBack Home Assistant contract needs the 0.8 provider's qualified publication. | helianthus-gateway#1467 |
| family_surface outback_power x prometheus_semantic | `not_in_0_7` |  | OutBack semantic metrics need the 0.8 provider's qualified publication. | helianthus-gateway#1467 |
| family_surface outback_power x prometheus_native | `not_in_0_7` |  | OutBack native metrics need native points from the 0.8 provider. | helianthus-gateway#1467 |
| family_surface outback_power x eebus_output | `not_in_0_7` |  | An OutBack eeBUS binding needs qualified OutBack data from the 0.8 provider. | helianthus-gateway#1467 |
| family_surface outback_power x matter_output | `not_in_0_7` |  | An OutBack Matter binding needs qualified OutBack data from the 0.8 provider. | helianthus-gateway#1467 |
| family_surface gree_vrf_can x native_mcp | `pass` | cmd/gateway TestComposedVariableRefrigerantZoneReads |  |  |
| family_surface gree_vrf_can x semantic_mcp | `pass` | cmd/gateway TestComposedVariableRefrigerantZoneReads |  |  |
| family_surface gree_vrf_can x graphql | `pass` | cmd/gateway TestComposedVariableRefrigerantZoneReads |  |  |
| family_surface gree_vrf_can x home_assistant | `pass` | cmd/gateway TestComposedHomeAssistantFamilies |  |  |
| family_surface gree_vrf_can x prometheus_semantic | `pass` | cmd/gateway TestComposedSemanticMetricsFamilies |  |  |
| family_surface gree_vrf_can x prometheus_native | `pass` | cmd/gateway TestComposedNativeMetricsFamilies |  |  |
| family_graph eebus_energy_manager x resources | `pass` | cmd/gateway TestComposedPeerGraphAndPortal |  |  |
| family_graph eebus_energy_manager x relations | `pass` | cmd/gateway TestComposedPeerGraphAndPortal |  |  |
| family_graph eebus_energy_manager x plane_membership | `pass` | cmd/gateway TestComposedPeerGraphAndPortal |  |  |
| family_graph eebus_energy_manager x lens_parity | `pass` | cmd/gateway TestComposedPeerGraphAndPortal |  |  |
| family_graph eebus_energy_manager x target_reports | `pass` | cmd/gateway TestComposedPeerTargetReports |  |  |
| family_graph huawei_energy_manager x resources | `not_in_0_7` |  | Semantic publication of this family is withheld by its native contract (NO_ADMITTED_CHILD_PROFILE) until that contract admits acquisition; the composed instance publishes nothing. | helianthus-modbusreg#199 |
| family_graph huawei_energy_manager x relations | `not_in_0_7` |  | Semantic publication of this family is withheld by its native contract (NO_ADMITTED_CHILD_PROFILE) until that contract admits acquisition; the composed instance publishes nothing. | helianthus-modbusreg#199 |
| family_graph huawei_energy_manager x plane_membership | `not_in_0_7` |  | Semantic publication of this family is withheld by its native contract (NO_ADMITTED_CHILD_PROFILE) until that contract admits acquisition; the composed instance publishes nothing. | helianthus-modbusreg#199 |
| family_graph huawei_energy_manager x lens_parity | `not_in_0_7` |  | Semantic publication of this family is withheld by its native contract (NO_ADMITTED_CHILD_PROFILE) until that contract admits acquisition; the composed instance publishes nothing. | helianthus-modbusreg#199 |
| family_graph huawei_energy_manager x target_reports | `not_in_0_7` |  | Semantic publication of this family is withheld by its native contract (NO_ADMITTED_CHILD_PROFILE) until that contract admits acquisition; the composed instance publishes nothing. | helianthus-modbusreg#199 |
| family_graph growatt_bms_rs485 x resources | `pass` | cmd/gateway TestComposedBatteryGraphAndPortal |  |  |
| family_graph growatt_bms_rs485 x relations | `pass` | cmd/gateway TestComposedBatteryGraphAndPortal |  |  |
| family_graph growatt_bms_rs485 x plane_membership | `pass` | cmd/gateway TestComposedBatteryGraphAndPortal |  |  |
| family_graph growatt_bms_rs485 x lens_parity | `pass` | cmd/gateway TestComposedBatteryGraphAndPortal |  |  |
| family_graph growatt_bms_rs485 x target_reports | `pass` | cmd/gateway TestComposedBatteryTargetReports |  |  |
| family_graph growatt_bms_can x resources | `pass` | cmd/gateway TestComposedBatteryGraphAndPortal |  |  |
| family_graph growatt_bms_can x relations | `pass` | cmd/gateway TestComposedBatteryGraphAndPortal |  |  |
| family_graph growatt_bms_can x plane_membership | `pass` | cmd/gateway TestComposedBatteryGraphAndPortal |  |  |
| family_graph growatt_bms_can x lens_parity | `pass` | cmd/gateway TestComposedBatteryGraphAndPortal |  |  |
| family_graph growatt_bms_can x target_reports | `pass` | cmd/gateway TestComposedBatteryTargetReports |  |  |
| family_graph growatt_bms_pcs_can x resources | `pass` | cmd/gateway TestComposedBatteryGraphAndPortal |  |  |
| family_graph growatt_bms_pcs_can x relations | `pass` | cmd/gateway TestComposedBatteryGraphAndPortal |  |  |
| family_graph growatt_bms_pcs_can x plane_membership | `pass` | cmd/gateway TestComposedBatteryGraphAndPortal |  |  |
| family_graph growatt_bms_pcs_can x lens_parity | `pass` | cmd/gateway TestComposedBatteryGraphAndPortal |  |  |
| family_graph growatt_bms_pcs_can x target_reports | `pass` | cmd/gateway TestComposedBatteryTargetReports |  |  |
| family_graph growatt_bms_link_can x resources | `pass` | cmd/gateway TestComposedBatteryGraphAndPortal |  |  |
| family_graph growatt_bms_link_can x relations | `pass` | cmd/gateway TestComposedBatteryGraphAndPortal |  |  |
| family_graph growatt_bms_link_can x plane_membership | `pass` | cmd/gateway TestComposedBatteryGraphAndPortal |  |  |
| family_graph growatt_bms_link_can x lens_parity | `pass` | cmd/gateway TestComposedBatteryGraphAndPortal |  |  |
| family_graph growatt_bms_link_can x target_reports | `pass` | cmd/gateway TestComposedBatteryTargetReports |  |  |
| family_graph tesla_wall_connector x resources | `pass` | cmd/gateway TestComposedWallConnectorGraphAndPortal |  |  |
| family_graph tesla_wall_connector x relations | `pass` | cmd/gateway TestComposedWallConnectorGraphAndPortal |  |  |
| family_graph tesla_wall_connector x plane_membership | `pass` | cmd/gateway TestComposedWallConnectorGraphAndPortal |  |  |
| family_graph tesla_wall_connector x lens_parity | `pass` | cmd/gateway TestComposedWallConnectorGraphAndPortal |  |  |
| family_graph tesla_wall_connector x target_reports | `pass` | cmd/gateway TestComposedWallConnectorTargetReports |  |  |
| family_graph outback_power x resources | `not_in_0_7` |  | Canonical OutBack resources need 0.8 provider qualification. | helianthus-gateway#1467 |
| family_graph outback_power x relations | `not_in_0_7` |  | OutBack relations need the 0.8 provider's qualified resource graph. | helianthus-gateway#1467 |
| family_graph outback_power x plane_membership | `not_in_0_7` |  | OutBack plane membership needs the 0.8 provider's qualified resource graph. | helianthus-gateway#1467 |
| family_graph outback_power x lens_parity | `not_in_0_7` |  | OutBack lens parity needs the 0.8 provider's graph publication. | helianthus-gateway#1467 |
| family_graph outback_power x target_reports | `not_in_0_7` |  | OutBack target reports need the 0.8 provider's lens data. | helianthus-gateway#1467 |
| family_condition ebus_vaillant x normal | `pass` | cmd/gateway TestPF02HostedRetainedRegisterReceipt |  |  |
| family_condition ebus_vaillant x degraded | `pass` | cmd/gateway TestComposedHeatingLifecycle |  |  |
| family_condition ebus_vaillant x reset | `pass` | cmd/gateway TestComposedHeatingLifecycle |  |  |
| family_condition ebus_vaillant x partial_failure | `pass` | cmd/gateway TestComposedHeatingLifecycle |  |  |
| family_condition ebus_vaillant x stale_generation | `pass` | cmd/gateway TestComposedHeatingLifecycle |  |  |
| family_condition ebus_vaillant x identity_conflict | `pass` | cmd/gateway TestComposedHeatingLifecycle |  |  |
| family_condition ebus_vaillant x cleanup | `pass` | cmd/gateway TestComposedHeatingLifecycle |  |  |
| family_condition ebus_heat_source_only x normal | `pass` | cmd/gateway TestPF02HostedRetainedRegisterReceipt |  |  |
| family_condition ebus_heat_source_only x degraded | `pass` | cmd/gateway TestComposedHeatingLifecycle |  |  |
| family_condition ebus_heat_source_only x reset | `pass` | cmd/gateway TestComposedHeatingLifecycle |  |  |
| family_condition ebus_heat_source_only x partial_failure | `pass` | cmd/gateway TestComposedHeatingLifecycle |  |  |
| family_condition ebus_heat_source_only x stale_generation | `pass` | cmd/gateway TestComposedHeatingLifecycle |  |  |
| family_condition ebus_heat_source_only x identity_conflict | `pass` | cmd/gateway TestComposedHeatingLifecycle |  |  |
| family_condition ebus_heat_source_only x cleanup | `pass` | cmd/gateway TestComposedHeatingLifecycle |  |  |
| family_condition eebus_energy_manager x normal | `pass` | cmd/gateway TestComposedEnergyPeerLifecycle |  |  |
| family_condition eebus_energy_manager x degraded | `pass` | cmd/gateway TestComposedEnergyPeerLifecycle |  |  |
| family_condition eebus_energy_manager x reset | `pass` | cmd/gateway TestComposedEnergyPeerLifecycle |  |  |
| family_condition eebus_energy_manager x partial_failure | `pass` | cmd/gateway TestComposedEnergyPeerLifecycle |  |  |
| family_condition eebus_energy_manager x stale_generation | `pass` | cmd/gateway TestComposedEnergyPeerLifecycle |  |  |
| family_condition eebus_energy_manager x identity_conflict | `pass` | cmd/gateway TestComposedEnergyPeerLifecycle |  |  |
| family_condition eebus_energy_manager x cleanup | `pass` | cmd/gateway TestComposedEnergyPeerLifecycle |  |  |
| family_condition sunspec_inverter x normal | `pass` | cmd/gateway TestHostPhotovoltaicReachesEveryConsumer |  |  |
| family_condition sunspec_inverter x degraded | `pass` | cmd/gateway TestComposedSunSpecInverterLifecycle |  |  |
| family_condition sunspec_inverter x reset | `pass` | cmd/gateway TestComposedSunSpecInverterLifecycle |  |  |
| family_condition sunspec_inverter x partial_failure | `pass` | cmd/gateway TestH08DialFailureOnOneInstanceLeavesTheOtherRunning |  |  |
| family_condition sunspec_inverter x stale_generation | `pass` | cmd/gateway TestComposedSunSpecInverterLifecycle |  |  |
| family_condition sunspec_inverter x identity_conflict | `pass` | cmd/gateway TestComposedSunSpecInverterLifecycle |  |  |
| family_condition sunspec_inverter x cleanup | `pass` | cmd/gateway TestComposedSunSpecInverterLifecycle |  |  |
| family_condition huawei_smartlogger x normal | `pass` | cmd/gateway TestComposedPlantLoggerReads |  |  |
| family_condition huawei_smartlogger x degraded | `pass` | cmd/gateway TestComposedPlantLoggerReads |  |  |
| family_condition huawei_smartlogger x reset | `pass` | cmd/gateway TestComposedPlantLoggerLifecycle |  |  |
| family_condition huawei_smartlogger x partial_failure | `pass` | cmd/gateway TestComposedPlantLoggerLifecycle |  |  |
| family_condition huawei_smartlogger x stale_generation | `pass` | cmd/gateway TestComposedPlantLoggerLifecycle |  |  |
| family_condition huawei_smartlogger x identity_conflict | `pass` | cmd/gateway TestComposedPlantLoggerReads |  |  |
| family_condition huawei_smartlogger x cleanup | `pass` | cmd/gateway TestComposedPlantLoggerLifecycle |  |  |
| family_condition huawei_sdongle x normal | `pass` | cmd/gateway TestComposedInverterDongleReads |  |  |
| family_condition huawei_sdongle x degraded | `pass` | cmd/gateway TestComposedInverterDongleReads |  |  |
| family_condition huawei_sdongle x reset | `pass` | cmd/gateway TestComposedInverterDongleLifecycle |  |  |
| family_condition huawei_sdongle x partial_failure | `pass` | cmd/gateway TestComposedInverterDongleLifecycle |  |  |
| family_condition huawei_sdongle x stale_generation | `pass` | cmd/gateway TestComposedInverterDongleLifecycle |  |  |
| family_condition huawei_sdongle x identity_conflict | `pass` | cmd/gateway TestComposedInverterDongleReads |  |  |
| family_condition huawei_sdongle x cleanup | `pass` | cmd/gateway TestComposedInverterDongleLifecycle |  |  |
| family_condition huawei_energy_manager x normal | `not_in_0_7` |  | Acquisition of this family is withheld by its native contract (NO_ADMITTED_CHILD_PROFILE) until that contract admits it; the composed instance is never dialled and publishes nothing, so the cell cannot be exercised in the release. | helianthus-modbusreg#199 |
| family_condition huawei_energy_manager x degraded | `not_in_0_7` |  | Acquisition of this family is withheld by its native contract (NO_ADMITTED_CHILD_PROFILE) until that contract admits it; the composed instance is never dialled and publishes nothing, so the cell cannot be exercised in the release. | helianthus-modbusreg#199 |
| family_condition huawei_energy_manager x reset | `not_in_0_7` |  | Acquisition of this family is withheld by its native contract (NO_ADMITTED_CHILD_PROFILE) until that contract admits it; the composed instance is never dialled and publishes nothing, so the cell cannot be exercised in the release. | helianthus-modbusreg#199 |
| family_condition huawei_energy_manager x partial_failure | `not_in_0_7` |  | Acquisition of this family is withheld by its native contract (NO_ADMITTED_CHILD_PROFILE) until that contract admits it; the composed instance is never dialled and publishes nothing, so the cell cannot be exercised in the release. | helianthus-modbusreg#199 |
| family_condition huawei_energy_manager x stale_generation | `not_in_0_7` |  | Acquisition of this family is withheld by its native contract (NO_ADMITTED_CHILD_PROFILE) until that contract admits it; the composed instance is never dialled and publishes nothing, so the cell cannot be exercised in the release. | helianthus-modbusreg#199 |
| family_condition huawei_energy_manager x identity_conflict | `not_in_0_7` |  | Acquisition of this family is withheld by its native contract (NO_ADMITTED_CHILD_PROFILE) until that contract admits it; the composed instance is never dialled and publishes nothing, so the cell cannot be exercised in the release. | helianthus-modbusreg#199 |
| family_condition huawei_energy_manager x unknown_capability | `not_in_0_7` |  | Acquisition of this family is withheld by its native contract (NO_ADMITTED_CHILD_PROFILE) until that contract admits it; the composed instance is never dialled and publishes nothing, so the cell cannot be exercised in the release. | helianthus-modbusreg#199 |
| family_condition huawei_energy_manager x cleanup | `not_in_0_7` |  | Acquisition of this family is withheld by its native contract (NO_ADMITTED_CHILD_PROFILE) until that contract admits it; the composed instance is never dialled and publishes nothing, so the cell cannot be exercised in the release. | helianthus-modbusreg#199 |
| family_condition growatt_inverter_rtu x normal | `pass` | cmd/gateway TestComposedInverterRegisterLifecycle |  |  |
| family_condition growatt_inverter_rtu x degraded | `pass` | cmd/gateway TestComposedInverterRegisterLifecycle |  |  |
| family_condition growatt_inverter_rtu x reset | `pass` | cmd/gateway TestComposedInverterRegisterLifecycle |  |  |
| family_condition growatt_inverter_rtu x partial_failure | `pass` | cmd/gateway TestComposedInverterRegisterLifecycle |  |  |
| family_condition growatt_inverter_rtu x stale_generation | `pass` | cmd/gateway TestComposedInverterRegisterLifecycle |  |  |
| family_condition growatt_inverter_rtu x identity_conflict | `pass` | cmd/gateway TestComposedInverterRegisterLifecycle |  |  |
| family_condition growatt_inverter_rtu x cleanup | `pass` | cmd/gateway TestComposedInverterRegisterLifecycle |  |  |
| family_condition growatt_bms_rs485 x normal | `pass` | cmd/gateway TestRecordedCurrentsAreTheDriverHostReplies |  |  |
| family_condition growatt_bms_rs485 x degraded | `pass` | cmd/gateway TestComposedBatterySerialLifecycle |  |  |
| family_condition growatt_bms_rs485 x reset | `pass` | cmd/gateway TestComposedBatterySerialLifecycle |  |  |
| family_condition growatt_bms_rs485 x partial_failure | `pass` | cmd/gateway TestComposedBatterySerialLifecycle |  |  |
| family_condition growatt_bms_rs485 x stale_generation | `pass` | cmd/gateway TestComposedBatterySerialLifecycle |  |  |
| family_condition growatt_bms_rs485 x identity_conflict | `pass` | cmd/gateway TestComposedBatterySerialLifecycle |  |  |
| family_condition growatt_bms_rs485 x cleanup | `pass` | cmd/gateway TestComposedBatterySerialLifecycle |  |  |
| family_condition growatt_bms_can x normal | `pass` | cmd/gateway TestComposedBatteryModulesReads |  |  |
| family_condition growatt_bms_can x degraded | `pass` | cmd/gateway TestComposedBatteryModulesLifecycle |  |  |
| family_condition growatt_bms_can x reset | `pass` | cmd/gateway TestComposedBatteryModulesLifecycle |  |  |
| family_condition growatt_bms_can x partial_failure | `pass` | cmd/gateway TestComposedBatteryModulesLifecycle |  |  |
| family_condition growatt_bms_can x stale_generation | `pass` | cmd/gateway TestComposedBatteryModulesLifecycle |  |  |
| family_condition growatt_bms_can x identity_conflict | `pass` | cmd/gateway TestComposedBatteryModulesLifecycle |  |  |
| family_condition growatt_bms_can x cleanup | `pass` | cmd/gateway TestComposedBatteryModulesLifecycle |  |  |
| family_condition growatt_bms_pcs_can x normal | `pass` | cmd/gateway TestComposedPowerConversionLifecycle |  |  |
| family_condition growatt_bms_pcs_can x degraded | `pass` | cmd/gateway TestComposedPowerConversionLifecycle |  |  |
| family_condition growatt_bms_pcs_can x reset | `pass` | cmd/gateway TestComposedPowerConversionLifecycle |  |  |
| family_condition growatt_bms_pcs_can x partial_failure | `pass` | cmd/gateway TestComposedPowerConversionLifecycle |  |  |
| family_condition growatt_bms_pcs_can x stale_generation | `pass` | cmd/gateway TestComposedPowerConversionLifecycle |  |  |
| family_condition growatt_bms_pcs_can x identity_conflict | `pass` | cmd/gateway TestComposedPowerConversionLifecycle |  |  |
| family_condition growatt_bms_pcs_can x cleanup | `pass` | cmd/gateway TestComposedPowerConversionLifecycle |  |  |
| family_condition growatt_bms_link_can x normal | `pass` | cmd/gateway TestComposedBatteryLinkLifecycle |  |  |
| family_condition growatt_bms_link_can x degraded | `pass` | cmd/gateway TestComposedBatteryLinkLifecycle |  |  |
| family_condition growatt_bms_link_can x reset | `pass` | cmd/gateway TestComposedBatteryLinkLifecycle |  |  |
| family_condition growatt_bms_link_can x partial_failure | `pass` | cmd/gateway TestComposedBatteryLinkLifecycle |  |  |
| family_condition growatt_bms_link_can x stale_generation | `pass` | cmd/gateway TestComposedBatteryLinkLifecycle |  |  |
| family_condition growatt_bms_link_can x identity_conflict | `pass` | cmd/gateway TestComposedBatteryLinkLifecycle |  |  |
| family_condition growatt_bms_link_can x cleanup | `pass` | cmd/gateway TestComposedBatteryLinkLifecycle |  |  |
| family_condition tesla_wall_connector x normal | `pass` | cmd/gateway TestRecordedCurrentsAreTheDriverHostReplies |  |  |
| family_condition tesla_wall_connector x degraded | `pass` | cmd/gateway TestComposedWallConnectorLifecycle |  |  |
| family_condition tesla_wall_connector x reset | `pass` | cmd/gateway TestComposedWallConnectorLifecycle |  |  |
| family_condition tesla_wall_connector x partial_failure | `pass` | cmd/gateway TestComposedWallConnectorLifecycle |  |  |
| family_condition tesla_wall_connector x stale_generation | `pass` | cmd/gateway TestComposedWallConnectorLifecycle |  |  |
| family_condition tesla_wall_connector x identity_conflict | `pass` | cmd/gateway TestComposedWallConnectorLifecycle |  |  |
| family_condition tesla_wall_connector x cleanup | `pass` | cmd/gateway TestComposedWallConnectorLifecycle |  |  |
| family_condition outback_power x normal | `not_in_0_7` |  | Normal OutBack acquisition needs the 0.8 provider. SunSpec coverage is tracked under sunspec_inverter. | helianthus-gateway#1467 |
| family_condition outback_power x degraded | `not_in_0_7` |  | OutBack degraded acquisition needs the 0.8 provider. | helianthus-gateway#1467 |
| family_condition outback_power x reset | `not_in_0_7` |  | OutBack reset behavior needs the 0.8 provider lifecycle. | helianthus-gateway#1467 |
| family_condition outback_power x partial_failure | `not_in_0_7` |  | OutBack partial failure handling needs the 0.8 provider acquisition path. | helianthus-gateway#1467 |
| family_condition outback_power x stale_generation | `not_in_0_7` |  | OutBack stale generation handling needs a generation of the 0.8 provider. | helianthus-gateway#1467 |
| family_condition outback_power x identity_conflict | `not_in_0_7` |  | OutBack identity conflict handling needs the 0.8 provider's qualification path. | helianthus-gateway#1467 |
| family_condition outback_power x unknown_capability | `not_in_0_7` |  | OutBack unknown capability handling needs the 0.8 provider's capability admission. | helianthus-gateway#1467 |
| family_condition outback_power x cleanup | `not_in_0_7` |  | OutBack cleanup needs the 0.8 provider lifecycle. | helianthus-gateway#1467 |
| family_condition gree_vrf_can x normal | `pass` | cmd/gateway TestComposedVariableRefrigerantZoneReads |  |  |
| family_condition gree_vrf_can x degraded | `pass` | cmd/gateway TestComposedVariableRefrigerantZoneLifecycle |  |  |
| family_condition gree_vrf_can x reset | `pass` | cmd/gateway TestComposedVariableRefrigerantZoneLifecycle |  |  |
| family_condition gree_vrf_can x partial_failure | `pass` | cmd/gateway TestComposedVariableRefrigerantZoneLifecycle |  |  |
| family_condition gree_vrf_can x stale_generation | `pass` | cmd/gateway TestComposedVariableRefrigerantZoneLifecycle |  |  |
| family_condition gree_vrf_can x identity_conflict | `pass` | cmd/gateway TestComposedVariableRefrigerantZoneLifecycle |  |  |
| family_condition gree_vrf_can x cleanup | `pass` | cmd/gateway TestComposedVariableRefrigerantZoneLifecycle |  |  |
<!-- offline-acceptance-matrix:end -->
