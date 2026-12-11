## Offline coverage for retained eBUS register reads

Added synthetic integration coverage for the managed Gateway's native MCP
`retained_registers` method. The tests verify device-scoped observations in
boiler-only and controller-capable configurations and confirm that reading
retained values adds no bus transmissions.
