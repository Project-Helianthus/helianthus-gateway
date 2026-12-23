# Boiler pump evidence

The eBUS driver module reads the boiler pump from the boiler. It never derives
the boiler pump from a circuit pump, because a circuit observation does not
establish boiler pump state. Without a boiler read the boiler pump stays
Unknown: null in the driver's `ebusreg` GraphQL view, absent in MCP and Portal.

The circuit's own pump state is published only as a circuit field
(`circuits[].state.circuit_pump_unknown_8` in that view, `circuit_pump_unknown_8` in MCP and Portal).

The same rule applies to `diagnostics.heatingStatusRaw`. The circuit state
remains on the circuit (`circuits[].state.circuit_state`). No boiler-qualified
source is implemented, so the diagnostic stays unset.
