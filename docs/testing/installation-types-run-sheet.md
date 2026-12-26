# Installation types for the candidate hardware session

Run these steps during the consumer and output segment of the single
[release candidate session][handoff] ([gateway #1099][issue-1099]). Use the
handoff's entry review, action-time operator confirmation, observation bounds,
stop conditions, cleanup and per-row result record for INT-12 and INT-13.
All results start **Not run**, evidence **Unknown**, qualification and admission
**Unassessed**. Record observations against the same candidate association.
The [offline matrix][matrix] gives the scope of offline evidence.

For eeBUS, use the [publication rules][eebus-publication] and the
[SPINE target][spine]. Start the candidate's existing [eeBUS runtime][eebus-start]
for the output check. Compare discovery, announcements and addressed reads
against the same admitted cut. With no installed manager, use an authorized
read-only eeBUS test peer to inspect the output. For Matter, start the
[development bridge][matter-start] in the default build and use an authorized
controller to commission or reconnect to that bridge. Read its endpoint
descriptors and attributes, allowing for the controller's presentation of
the [Matter target][matter-target].

The pinned [Matter factory][matter-factory] loads the
[Electrical Sensor pilot][matter-pilot]. Its intended mapping is qualified
charger phase current to `ActiveCurrent` in mA on Electrical Sensor (`0x0510`). The
[bridge planner][matter-planner] withholds the pilot because of missing
mandatory rows, including `FeatureMap`, `PowerMode`,
`NumberOfMeasurementTypes` and `Accuracy`. Even with admitted phase current,
the expected result is a binding refusal, with no charger or phase endpoint
and no `ActiveCurrent` read.
The [embedded profile loader][matter-loader] loads only this pilot.

For every type, scrape `/metrics` after the configured sources have run.
The [metrics inventory][metrics] defines the always-composed
`helianthus_native_*` families. Value samples require fresh documented
numeric points in convertible units. Compare eligible semantic
`helianthus_semantic_fact_value` samples against the same admitted state.
Look at `helianthus_native_point_age` for retained observations and account
for omissions with `helianthus_native_render_overflow`. Treat absent samples
as absent and preserve the original freshness and lineage on retained fields.

Use the handoff's existing result record for each output. Keep native evidence
privately alongside its interpretation. Link only public-safe evidence from
the result record. For missing equipment, admission, routing or mappings,
record the affected observations and stop reason. Use the handoff's degraded,
restart and reconnect checks for each supported path.

## Type A — Boiler with regulator and one SunSpec inverter

### Started

Start the [eBUS heating source and regulator path][heating-input] and one
[SunSpec inverter instance][sunspec]. Run the eBUS and native point checks in the
[hardware run sheet][hardware]; use the heating vendor's energy manager for
the eeBUS output check. Start the Matter bridge.

### eeBUS consumer

On the heating vendor's management side, inspect the admitted
[heating hierarchy][eebus-kinds] and [temperature announcements][heating-output].
Read room, hot-water and outdoor temperatures in degrees Celsius where each
of Monitoring of Room Temperature, Monitoring of DHW Temperature and
Monitoring of Outdoor Temperature is announced. Check the SunSpec Inverter
separately through [Monitoring of Inverter][pv-output] and compare an admitted
AC measurement against the inverter cut. Record which announcements and reads
the manager actually supports.

### Matter controller

Browse the bridge for heating and inverter values. The pinned profiles
provide no runtime mapping for either here. Record their absence and any
bridge descriptors separately. Heating and inverter controller readback
remain blocked.

### Metrics

Look for `helianthus_native_temperature` from eligible heating points and
`helianthus_native_power` from eligible inverter points. Check admitted
thermal and PV semantic samples separately.

### Kept evidence

Record heating and inverter readback against their separate admitted values,
the controller endpoint inventory and the matching scrape. Retain the
transport and native point evidence under the hardware run sheet.

### Pass

The expected heating announcements and inverter read agree with the admitted
cut, the intended manager reads its assigned monitoring data, and the scrape
matches the eligible observations. Complete Matter acceptance also requires
mapped heating and inverter values at the controller.

## Type B — CAN VRF, dongle inverter and RS-485 Wall Connector

### Started

Start the [CAN VRF driver][can-input], the vendor [dongle inverter over Modbus
TCP][vendor-pv] and the [RS-485 Wall Connector][charger-input]. Start the
eeBUS runtime and Matter bridge. This type has no installed eeBUS consumer.

### eeBUS consumer

Use the read-only peer to discover the admitted Inverter and EVSE entities.
Compare an AC measurement from [Monitoring of Inverter][pv-output] and
one from [Monitoring of Power Consumption][charger-output] against their
respective inputs where announced. Check that the [EVSE Commissioning and
Configuration][charger-announcement] announcement follows the admitted charger
configuration. Count a VRF output only if the
[heat-pump selector][heat-pump-output] admits that terminal unit.

### Matter controller

Browse the bridge. Expect no charger or phase endpoint and no `ActiveCurrent`
read because the pilot is withheld. Inverter readback remains blocked by the
pinned profiles. A VRF endpoint is outside the pinned roster.

### Metrics

Check `helianthus_native_power` and `helianthus_native_current` for eligible
inverter and charger points, and `helianthus_native_temperature` for eligible
retained VRF points. Record native points and admitted semantic samples on
their respective source instances.

### Kept evidence

Record the peer's entity inventory and reads, controller endpoint inventory
and the scrape correlated to the three inputs. Record the withheld charger
pilot and the missing inverter and VRF observations in the handoff.

### Pass

The peer independently resolves and reads the inverter and charger where
their use cases qualify, and the metrics match the input observations.
Matter charger readback remains blocked by the withheld pilot. INT-13 remains
open until charger and inverter readback can be verified on the same bridge.

## Type C — RS-485 Wall Connector and CAN VRF on two hosts

### Started

Start the [RS-485 Wall Connector][charger-input] on one host and the [CAN VRF
driver][can-input] on the other. Start eeBUS and Matter on the charger host
so both outputs use its local charger cut. Use the PV vendor's energy manager
as the eeBUS peer. Scrape both hosts.

### eeBUS consumer

On the manager, find the EVSE and read [Monitoring of Power Consumption][charger-output].
Check [Limitation of Power Consumption][charger-limit] only when the current
charger route is admitted and the use case is announced. With action-time
approval, run the session's agreed limit case from the manager. Compare the
result, applied charger readback and agreed restoration to the same charger.
An acknowledgement alone is insufficient. Stop the control case under the
handoff rules if the outcome is indeterminate.

### Matter controller

Browse the charger host's bridge. Expect no charger or phase endpoint and no
`ActiveCurrent` read because the pilot is withheld, including after any
approved eeBUS control case. This case requires no cross-host merge or VRF
endpoint.

### Metrics

On the charger host, check eligible native current and power and admitted EVSE
semantic samples. On the VRF host, check eligible native temperature and any
admitted thermal samples there. Use the respective host's observation for
each comparison.

### Kept evidence

Record the manager's announcement, requested limit, result, charger readback
and restoration, the Matter endpoint inventory and both scrapes. Record the
withheld charger pilot and keep host and resource attribution in the existing
result record.

### Pass

The manager addresses the intended charger, the approved limit has a matching
applied readback and verified restoration, and both host scrapes match their
respective sources. An unavailable route or unexecuted control leaves the
control requirement open. Matter charger readback remains blocked by the
withheld pilot, so INT-13 remains open.

## Type D — Logger with multiple inverters, a separate SunSpec inverter and a Wall Connector

### Started

Start the [logger-backed PV instance][vendor-pv], a separate
[SunSpec inverter instance][sunspec] and the [Wall Connector][charger-input].
Run one Matter bridge and the eeBUS runtime across that candidate composition.
There is no installed energy manager.

### eeBUS consumer

Use the read-only peer to inventory each admitted Inverter and the EVSE.
Read [Monitoring of Inverter][pv-output] per announced inverter and
[Monitoring of Power Consumption][charger-output] for the charger where
announced. Compare each entity to its own cut entry, including the separately
attached SunSpec inverter. Compare logger child counts against distinct
admitted resources. The run sheet supplies no fixed logger child count.

### Matter controller

Browse one bridge and retain its endpoint inventory across reconnect. Expect
no charger or phase endpoint and no `ActiveCurrent` read because the pilot
is withheld. The installation target is separate endpoints for admitted
inverter resources and the charger under one bridge. Inverter multiplicity
under the bridge remains blocked by the pinned profiles.

### Metrics

Check eligible native power, energy and current series and admitted semantic
PV and charger samples. Account for each source and reported resource
separately, including the separate SunSpec input, and check for render
overflow and any missing or collapsed series.

### Kept evidence

Record expected versus observed inverter and charger inventory, per-resource
reads, the controller's one-bridge inventory before and after reconnect,
and the matching scrape. Record the withheld charger pilot and keep the
approved logger child inventory privately.

### Pass

Distinct admitted resources remain distinguishable in peer reads and metrics.
Matter charger readback remains blocked by the withheld pilot. INT-13 remains
open until all expected inverter and charger readings can be verified under
one bridge with stable separation across reconnect.

## Type E — Boiler without a regulator

### Started

Start only the [eBUS heat-source path][heating-input] as described in the
[controller-less run sheet][controllerless]. Run the eeBUS runtime for the
absence check and start the Matter bridge for controller reads.

### eeBUS consumer

Use a read-only peer to inspect the running output. There must be no
equipment publication or associated use-case announcement. The
[output selector][eebus-kinds] has no boiler binding for the heat generator.
Account for the service and its [base node][eebus-node] separately so an
empty equipment catalogue can be distinguished from an unreachable service.

### Matter controller

Browse the running bridge. The requested result contains only values of the
boiler and no regulator, room or unrelated readings. The pinned profile loader
provides no boiler mapping; an empty bridge records that gap and leaves the
boiler-value check open. There is no verified boiler device type or Matter
attribute list for this candidate.

### Metrics

Run the [native export checks][native-checks] against the boiler's eligible
numeric observations. Expect only heat-source point samples, with no
controller-class series. Compare any admitted semantic boiler value against
its source and preserve explicit absence.

### Kept evidence

Record the peer's reachable, empty equipment catalogue, the controller's
endpoint and attribute inventory, the heat-source-only scrape and the
controller-less run-sheet observations. Record each missing mapping or
unexecuted check in the handoff.

### Pass

Pass when eeBUS exposes no equipment or equipment use cases, Matter exposes
only positively read boiler values, and the scrape contains only eligible
heat-source points. A completely empty Matter result cannot establish that
pass on the current pin.

[handoff]: consolidated-candidate-handoff.md
[issue-1099]: https://github.com/Project-Helianthus/helianthus-gateway/issues/1099
[matrix]: offline-acceptance-matrix.md
[hardware]: hardware-session-run-sheet.md
[native-checks]: hardware-session-run-sheet.md#native-point-export-checks
[controllerless]: site-without-controller-run-sheet.md
[metrics]: ../observability/semantic-prometheus-coverage.md
[matter-start]: ../architecture/matter-output-binding-v1.md#how-the-output-choice-is-applied
[matter-target]: https://github.com/Project-Helianthus/helianthus-docs-semantic/blob/main/api/v1/targets/matter-1.6.1-v1.md
[spine]: https://github.com/Project-Helianthus/helianthus-docs-semantic/blob/main/api/v1/targets/eebus-spine-1.3.0-v1.md
[eebus-publication]: https://github.com/Project-Helianthus/helianthus-docs-eebus/blob/main/api/_candidate/eebus-output-publication-v1.md
[eebus-start]: https://github.com/Project-Helianthus/helianthus-eebusreg/blob/main/driver/peer_factory_flags.go
[eebus-kinds]: https://github.com/Project-Helianthus/helianthus-eebusreg/blob/main/driver/output/base/convert.go
[eebus-node]: https://github.com/Project-Helianthus/helianthus-eebusreg/blob/main/output_binding.go
[heating-output]: https://github.com/Project-Helianthus/helianthus-eebusreg/blob/main/output_heating_temperature_test.go
[pv-output]: https://github.com/Project-Helianthus/helianthus-eebusreg/blob/main/output_binding.go
[charger-output]: https://github.com/Project-Helianthus/helianthus-eebusreg/blob/main/driver/output/charger/monitor.go
[charger-announcement]: https://github.com/Project-Helianthus/helianthus-eebusreg/blob/main/output_binding.go
[charger-limit]: https://github.com/Project-Helianthus/helianthus-eebusreg/blob/main/output_binding_power_limit.go
[heat-pump-output]: https://github.com/Project-Helianthus/helianthus-eebusreg/blob/main/driver/output/base/output_family.go
[matter-factory]: https://github.com/Project-Helianthus/helianthus-matterreg/blob/main/driver/factory.go
[matter-pilot]: https://github.com/Project-Helianthus/helianthus-matterreg/blob/main/targets/pilot/profile.go
[matter-loader]: https://github.com/Project-Helianthus/helianthus-matterreg/blob/main/targets/composition/profiles.go
[matter-planner]: https://github.com/Project-Helianthus/helianthus-matterreg/blob/main/node/bridge.go
[heating-input]: https://github.com/Project-Helianthus/helianthus-ebusreg/blob/main/driver/vaillant/heat/resources.go
[sunspec]: https://github.com/Project-Helianthus/helianthus-modbusreg/blob/main/driver/modbus_factory_sunspec_pv.go
[vendor-pv]: https://github.com/Project-Helianthus/helianthus-modbusreg/blob/main/driver/modbus_factory_huawei.go
[charger-input]: https://github.com/Project-Helianthus/helianthus-modbusreg/blob/main/driver/evse/reader/gen3_graph.go
[can-input]: https://github.com/Project-Helianthus/helianthus-canbusreg/blob/main/driver/can_factory_gree_instance.go
