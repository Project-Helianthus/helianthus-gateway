# Semantic polling schedule ownership

The registered eBUS driver module owns semantic polling: startup gating,
recurring refreshes, acquisition serialization and the suspension of
acquisition between eBUS generations. The gateway command has no poller, no
polling queue and no polling lock.

The gateway declares the driver instance and passes the configured polling
intervals to it as instance options. The option names, defaults and effects of
the gateway flags are unchanged. The gateway reads the published values through
the driver instance and does not start or serialize an acquisition.

The host contract of that instance is described in
[runtime driver/provider contract](runtime-driver-provider-contract-v1.md). The
gateway side is described in
[gateway composition owners](gateway-composition-owners.md).
