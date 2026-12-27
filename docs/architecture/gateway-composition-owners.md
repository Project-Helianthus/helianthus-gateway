# Gateway composition owners

`runGatewayLifecycle` in
[gateway_run_lifecycle.go](https://github.com/Project-Helianthus/helianthus-gateway/blob/main/cmd/gateway/gateway_run_lifecycle.go) is the
entry of the gateway process. It composes three owners, each with its own
contract: the process shell, the API composition and the retained eBUS
consumers. The eBUS driver module owns the bus, its generations and their
tasks. `startHTTPServer` in
[gateway_http_server.go](https://github.com/Project-Helianthus/helianthus-gateway/blob/main/cmd/gateway/gateway_http_server.go) is the
server-lifecycle entry over two surface builders; its contract is stated in
[HTTP control-plane composition](https://github.com/Project-Helianthus/helianthus-gateway/blob/main/docs/architecture/http-control-plane-composition.md).

This page states each owner's contract: required collaborators, defaults,
startup validation, failure isolation and shutdown order, followed by the
complete shutdown sequence. The decomposition is structural: the order of side
effects, log texts, metric and expvar names, configuration and command-line
flags are the ones of the former single function.

## Entry sequence

`runGatewayLifecycle` runs these steps in order and returns the first error:

1. Create the process shell and defer its shutdown sequence, which produces
   the process result.
2. Acquire the shell resources (`acquireResources`).
3. Build the Portal catalog source (`newGatewayPortalCatalogSource`) and the
   M2M runtime (`newProfileM2MRuntime`) as two top-level statements, and
   register the M2M release when an M2M runtime exists.
4. Acquire the eeBUS surfaces of the shell (`acquireEEBusSurfaces`).
5. Create the API composition (`newGatewayAPIComposition`) and compose the API
   (`compose`).
6. Create the retained eBUS consumers from the collaborators the API
   composition holds (`newRetainedEBusConsumers`).
7. Serve the HTTP control plane and register the consumer shutdown (`serve`).
8. Register the release that closes the runtime-control admission.
9. Wait for the process context to end and return; the deferred shutdown
   sequence then runs.

The HTTP control plane serves through stable fail-closed bindings that refuse
writes until the driver instance admits a source.

## Process shell

Owner: `gatewayProcessShell` in
[gateway_process_shell.go](https://github.com/Project-Helianthus/helianthus-gateway/blob/main/cmd/gateway/gateway_process_shell.go).

- Collaborators: the process context and the gateway configuration, which the
  shell updates in place while it prepares the run configuration.
- Startup validation: `newGatewayProcessShell` rejects a missing context or
  configuration before any side effect and registers the endpoint redaction as
  the first release.
- Startup: `acquireResources` acquires, in order, the run configuration, the
  semantic hub preflight, the release checker, the Portal contribution
  registry, the runtime state, the Portal
  configuration, the stale eeBUS operator socket clean-up, the managed
  sidecars, the SemReg host with the eBUS driver instance and the startup
  source selection, the host publications, the runtime control and the retained
  EVSE owner.
  `acquireEEBusSurfaces` then creates the eeBUS adapter and admin handler.
- Defaults: an absent retained EVSE owner registers no release; an eBUS driver
  that is not running is logged and is not a process failure.
- Failure isolation: the first failed acquisition stops the startup with its
  existing error text; the releases registered until then still run. A release
  that fails or panics does not prevent the earlier releases from running.
- Shutdown: every release joins one named sequence in acquisition order and
  runs last in, first out. A release either joins its error into the process
  result or logs it. The endpoint redaction runs last, over the complete
  result.

## API composition

Owner: `gatewayAPIComposition` in
[gateway_api_composition.go](https://github.com/Project-Helianthus/helianthus-gateway/blob/main/cmd/gateway/gateway_api_composition.go).

- Collaborators: the process context, the process shell after
  `acquireResources` and `acquireEEBusSurfaces` (runtime state, semantic
  publication hub, release checker, managed sidecar bindings, runtime control,
  eeBUS adapter and admin handler), the run configuration the
  shell prepared, and the Portal catalog source. `serve` also requires the
  retained eBUS consumers.
- Startup validation: `newGatewayAPIComposition` rejects each missing
  collaborator, and a run configuration other than the shell's, with its own
  error before any step runs; `serve` rejects missing retained consumers before
  it starts anything.
- Startup: `compose` takes the startup source selection and the bus
  observability of the driver instance from the shell, then builds, in order,
  the transport watch with the semantic metrics and adapter multiplexer
  providers; the GraphQL builder with the live admitted source; the semantic
  runtime with the eeBUS promoted semantic provider and the status provider;
  and the late-bound writers and watch providers, after which the builder
  starts. `serve` registers the control-plane context and the composed
  surfaces, starts the HTTP control plane through `startHTTPServerFn` and registers the consumer shutdown.
- Defaults: without bus observability no transport watch is registered and the
  observability providers stay unset; the mutable eBUS surfaces (schedule,
  configuration and GraphQL writers, watch providers) are late-bound and fail
  closed until the driver instance admits a source; an empty HTTP address
  starts no listener, and the consumer shutdown then has no HTTP drain.
- Failure isolation: the first failing step returns its error unchanged and the
  releases registered until then still run.
- Shutdown: the releases join the shutdown sequence in the order transport
  watch, control-plane context, composed surfaces, consumers. They run in
  reverse after the runtime-control admission has closed.

## Retained eBUS consumers

Owner: `retainedEBusConsumers` in
[gateway_retained_consumers.go](https://github.com/Project-Helianthus/helianthus-gateway/blob/main/cmd/gateway/gateway_retained_consumers.go);
the full contract is in
[gateway consumer shutdown](https://github.com/Project-Helianthus/helianthus-gateway/blob/main/docs/architecture/gateway-consumer-shutdown.md#retained-ebus-consumers).

- Collaborators: the eeBUS runtime adapter, the live admitted-source authority
  and the five late-bound writers and watch providers are required.
- Startup validation: `newRetainedEBusConsumers` rejects a missing collaborator
  before the HTTP control plane starts. It binds the writers and watch
  providers to the driver instance and starts nothing.
- Defaults: the bindings stay in place while the driver instance is stopped and
  refuse writes without an admitted source.
- Shutdown: the owner holds no resource and registers no release.

## Shutdown sequence

Releases are registered in this order; the sequence runs them in the reverse
order. Optional releases are registered only when their resource exists.

| Registration | Release | Registered by | Effect |
| --- | --- | --- | --- |
| 1 | 13 | process shell | endpoint redaction of the process result |
| 2 | 12 | process shell | stop the runtime state |
| 3 | 11 | process shell | close the Portal configuration |
| 4 | 10 | process shell | write the final source-selection artifact |
| 5 | 9 | process shell | close the SemReg host and its driver instances |
| 6 | 8 | process shell | shut down the sidecar manager, joining the stop errors of the managed sidecars |
| 7 | 7 | process shell | close the runtime-control admission and native resources |
| 8 | 6 | process shell | close the retained EVSE owner (optional) |
| 9 | 5 | `runGatewayLifecycle` | close the M2M sidecar (optional) |
| 10 | 4 | API composition | stop the transport watch (with bus observability) |
| 11 | 3 | API composition | cancel the control-plane context and reset the composed surfaces |
| 12 | 2 | API composition | consumer shutdown: transport watch, retirement, HTTP drain, deduplicator, bus observability, mDNS |
| 13 | 1 | `runGatewayLifecycle` | close the runtime-control admission |

The consumer shutdown steps are detailed in
[gateway consumer shutdown](https://github.com/Project-Helianthus/helianthus-gateway/blob/main/docs/architecture/gateway-consumer-shutdown.md).

## Size budget and tests

`TestGatewayCompositionSizeBudget` parses the two entry files and every owner
file of this decomposition (`gateway_process_shell.go`,
`gateway_api_composition.go`, `gateway_lifecycle_observability.go`,
`gateway_retained_consumers.go`, `gateway_ebus_generation_owners.go`,
`gateway_http_mcp_surface.go`, `gateway_http_portal_surface.go`) and fails on a
function over 150 lines or a file over 1,000 lines or 60 functions.

`TestGatewayProcessShellShutdownSequenceThroughLifecycle` asserts the complete
trace of shell acquisitions, API composition steps, registrations and releases
for a full process; `TestGatewayProcessShellReleasesOnlyComposedAPIOnFailure`
asserts that a failed API composition step runs only the releases registered
before it; `TestGatewayAPICompositionRejectsMissingWiring` rejects each missing
collaborator. `TestGatewayConsumerShutdownLifecycleWiring` and
`TestMainStartsControlPlaneBeforeWarmupAndRetiresItInLIFOOrder` assert that the
HTTP control plane starts before the generation tasks are bound and is retired
after they have joined.

These tests prove offline ordering. They do not establish binary neutrality,
physical qualification or deployed acceptance; the gateway binary changes, so
release, security and hardware evidence must be renewed for the affected
artifacts.
