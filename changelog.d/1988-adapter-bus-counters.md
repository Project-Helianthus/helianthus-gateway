## `/metrics` carries the adapter multiplexer's bus counters

The eBUS driver now writes every `ebus_adaptermux_*` family in its own metrics text, and `/metrics` serves that text. The gateway's own renderer of those families is removed. The names, help texts and labels of the families published before do not change.

Six counter families are new:

- `ebus_adaptermux_session_discontinuities_total{session}`
- `ebus_adaptermux_upstream_reconnects_total`
- `ebus_adaptermux_contended_selections_total{winner}`
- `ebus_adaptermux_retained_bids_total{result}`
- `ebus_adaptermux_start_handoffs_total{initiator}`
- `ebus_adaptermux_responder_events_total{event}`

A family without a sample still has its `HELP` and `TYPE` lines. The `helianthus-ebusreg`, `helianthus-ebusgo` and `helianthus-semreg` requirements move with them.

The hardware run sheets, the candidate handoff, the matrix pages and the acceptance catalog name the matrix runner `cmd/matrix-runner` and its smoke command in `helianthus-ebusgo`. The run sheet no longer requires an 88-case report, and the `AD10` proxy-side baseline that only its cases could produce is removed with it.

The new driver pin also changes results in the driver's namespace: `vaillant_errors`, `vaillant_error_history`, `vaillant_service_history` and `vaillant_errors_history` now give the `category` of each entry and, where the record selects one, its `state`. The B503 MCP tools do not give these members.

The driver now also reads an indexed history reply of eight bytes (the category form). The B503 MCP history tools and GraphQL history queries have no member for its code, so they report such a record as `DECODE_FAILED`, as before; a history list ends at the first such record. The driver's namespace serves the record with its code.
