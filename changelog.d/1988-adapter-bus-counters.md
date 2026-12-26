## `/metrics` carries the adapter multiplexer's bus counters

The eBUS driver now writes every `ebus_adaptermux_*` family in its own metrics text, and `/metrics` serves that text. The gateway's own renderer of those families is removed. The names, help texts and labels of the families published before do not change.

Six counter families are new:

- `ebus_adaptermux_session_discontinuities_total{session}`
- `ebus_adaptermux_upstream_reconnects_total`
- `ebus_adaptermux_contended_selections_total{winner}`
- `ebus_adaptermux_retained_bids_total{result}`
- `ebus_adaptermux_start_handoffs_total{initiator}`
- `ebus_adaptermux_responder_events_total{event}`

A family without a sample still has its `HELP` and `TYPE` lines. The `helianthus-ebusreg` and `helianthus-semreg` requirements move with them; the `helianthus-ebusgo` requirement does not change.

The hardware run sheets, the candidate handoff, the matrix pages and the acceptance catalog name the matrix runner `cmd/matrix-runner` and its smoke command in `helianthus-ebusgo`. The run sheet no longer requires an 88-case report, and the `AD10` proxy-side baseline that only its cases could produce is removed with it. The acceptance catalog now takes `ENS` and `ENH` `AD05`, `AD08` and `AD12` as executable cells, as the runner's inventory version 3 does, and no longer accepts the former `PL-03` reservation. No hardware check ran.

The new driver pin also changes results in the driver's namespace: `vaillant_errors`, `vaillant_error_history`, `vaillant_service_history` and `vaillant_errors_history` now give the `category` of each entry and, where the record selects one, its `state`. The B503 MCP tools do not give these members.

The driver now also reads an indexed history reply of eight bytes (the category form). The B503 MCP history tools and GraphQL history queries have no member for its code, so they report such a record as `DECODE_FAILED`, as before; a history list ends at the first such record. The driver's namespace serves the record with its code.

The new `helianthus-ebusreg` pin brings more than the counters (helianthus-ebusreg#836). For an operator:

- `record_device` (`address`; optional `include_pii`, `include_frames`) on the eBUS instance root node reads the identification and a fixed set of B509 and B524 registers of one device, only when a client calls it, and returns the record. Identifying values are replaced unless `include_pii` is given. Nothing is stored or uploaded (helianthus-ebusreg#831).
- `devices_without_profile` on the same node lists the registered devices that no profile matched and sends nothing (helianthus-ebusreg#831).
- Six values of Vaillant controllers that were in the driver namespace are now also shared thermal facts: average outdoor temperature and system water pressure, and per heating circuit the flow temperature setpoint, humidity, dew point and pump running time. A circuit that reports a pump running time also gets a pump resource (helianthus-ebusreg#820).
- New thermal operations set the hot-water temperature, the zone mode (`off`, `auto`) and a zone hold (quick veto); the hold write sequence is not confirmed on a bus. Nothing is written unless a client asks. The state poll now also reads the hold state of a zone with a writable quick veto (helianthus-ebusreg#826).
- The hot-water charging limit accepts 30 to 80 °C (helianthus-ebusreg#830).
- Identified Wolf, Weishaupt and Kromschroeder devices get a device node, and the driver sends their documented reads by itself in the idle time of the scheduler. The gateway has no option that turns these reads off (helianthus-ebusreg#821).
