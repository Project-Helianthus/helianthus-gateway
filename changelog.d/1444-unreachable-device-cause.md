## An unreachable device shows its cause, and an address is enough

A driver that cannot start now shows why. The log states the failure's class and
cause once for each change, and `helianthus_runtime_get` and the Portal driver
row show it: as `recovery` while a retry waits, as the new `failure` member in
`FAILED`. The device appears by itself when it answers, through the driver
host's retry; the gateway's own restart loop for Modbus is removed.

An endpoint record that names only its label, family, address and units
publishes everything the driver reads, including the inverter, battery and meter
values and the relation from the system to the inverter. A driver's first read
runs inside its start, so the gateway now gives a start 30 minutes instead of
the host's default 30 seconds.
