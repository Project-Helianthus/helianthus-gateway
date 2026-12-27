## Offline acceptance for the Growatt PCS CAN battery family

The gateway now has composed tests that run this family's configured acquisition path in the managed host from
recorded receive input. They cover native MCP, semantic MCP and GraphQL reads and the normal, degraded, reset,
partial failure, stale generation, identity conflict and cleanup conditions, and the offline acceptance matrix marks
those ten cells as passing. Runtime behavior does not change.
