## Gateway process tests join the run before restoring fixtures

The gateway process tests in `cmd/gateway/driver_manager_process_red_test.go` now cancel, release and join the gateway run before any hook is restored or any temporary directory is removed, also when the test body ends early. The embedded semantic catalog, which the run loads once per process, is loaded before the HTTP availability deadline starts, so a cold start no longer ends the first test while the run is still using its fixtures. Tests only; no production change.
