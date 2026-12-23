# Matter output binding v1

The Matter output of the gateway is the Matter bridge of
[`helianthus-matterreg`](https://github.com/Project-Helianthus/helianthus-matterreg),
a driver that the default build hosts. The gateway contains no Matter
projection, mapping table, feed or library host: the module owns the mapping
from SemReg to the Matter data model, its endpoints, its store, commissioning
and its operations. Its repository states what it maps.

## Composition

- The default build links the module through its public driver factory,
  `driver.NewFactory`, in
  [`cmd/gateway/matter_profile_enabled.go`](../../cmd/gateway/matter_profile_enabled.go).
  The `nomatter` build links none of it, see
  [Gateway build profiles](no-matter-build.md).
- The factory owns the flags `-matter-library-enabled` and
  `-matter-endpoint-store`. The gateway binds them and does not interpret them.
- The bridge reads SemReg through the session that the host gives it and sends
  operations through the scoped operations of that session. It runs in the
  gateway process.
- The host plans, starts, recovers and stops the bridge like its other driver
  instances, see
  [Driver of the build profile](runtime-driver-provider-contract-v1.md#driver-of-the-build-profile).

## How the output choice is applied

The Portal configuration record holds the choice as `output_bindings.matter`.
It is applied at startup: a saved choice wins over the flag, the flag decides
while no choice is saved, and a record that exists but did not load keeps the
bridge off. A change while the gateway runs is reported as `restart_required`
and leaves the running instance as it is. The choice selects whether the driver
is registered and is no START. See
[Matter output choice](portal-config-sharing.md#matter-output-choice).

The sharing (`sharing.graphql`, `sharing.mcp`) and adapter proxy
(`adapter_proxy`) choices of the same record are planned and not applied.

## Claims

The bridge uses development attestation. It is not certified, and a controller
can warn about it or refuse it during commissioning. A saved choice, a
registered driver and a `RUNNING` instance make no certification, conformance,
live-device or physical claim.
