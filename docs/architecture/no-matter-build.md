# Gateway build profiles

The default gateway build links the Matter bridge of `helianthus-matterreg`
through its public driver factory. The `nomatter` build tag excludes the bridge
and its dependency closure at compile time:

```sh
go build -mod=readonly -tags nomatter ./cmd/gateway
python3 scripts/check_no_matter_profile.py
```

## Default build

The bridge is a hosted driver. It is off unless a saved Portal choice or the
flag enables it:

| Flag | Meaning |
|---|---|
| `-matter-library-enabled` | Registers the bridge with the SemReg host while the Portal holds no saved choice. Default: off. |
| `-matter-endpoint-store` | Directory of the bridge's durable endpoint and fabric store. Required when the bridge is enabled. |

The host plans, starts, recovers and stops the bridge like its other driver
instances. An enabled bridge without a store directory is refused with
`CONFIG_INVALID`, and the gateway continues with its other drivers. See
[Driver of the build profile](runtime-driver-provider-contract-v1.md#driver-of-the-build-profile).

The Matter output choice that the Portal saves applies at the next start and
wins over `-matter-library-enabled`. While no choice is saved, the flag decides.
A configuration record that exists but did not load keeps the bridge off. The
Portal offers the choice whether or not M2M GraphQL is configured. See
[Matter output choice](portal-config-sharing.md#matter-output-choice).

The bridge uses development attestation. It is not certified, and a controller
can warn about it or refuse it during commissioning.

## Build without Matter

The `nomatter` build defines neither flag, so a command line that passes one
fails at start. Its dependency closure contains neither `helianthus-matterreg`
nor the Matter stack that module uses. The Portal does not offer the Matter
choice, with or without M2M GraphQL.

## Common to both builds

The gateway contains no Matter feed, projection or library host. The routes
`GET /matter-binding/v1/snapshot`, `GET /matter-binding/v1/changes` and
`POST /matter-binding/v1/invoke` do not exist in either build. The bridge reads
SemReg in the gateway process instead. The M2M GraphQL route, its TLS
configuration, request budgets, native providers and shutdown order are the
same in both builds.

## Profile check

The checker needs a provisioned Go module cache and lists the dependencies of
the gateway command offline under both profiles. Go resolves its configured
default cache when `GOMODCACHE` is not exported; an explicit override is also
supported. The checker requires the driver factory and the Matter stack in the
default production closure, independently of test imports. It rejects both in
the `nomatter` closure, including tests. It also lists the default closure
including tests. Local CI and the GitHub CI test job run this check, and both
also build and test the gateway with `nomatter`.

Offline fixtures and dependency checks establish neither physical qualification
nor deployed acceptance. Release, security and hardware evidence must be renewed
for the resulting artifacts.
