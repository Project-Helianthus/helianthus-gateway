# Gateway consumer shutdown

The private `gatewayConsumerShutdown` in
[the shutdown owner](../../cmd/gateway/gateway_consumer_shutdown.go) owns the
adjacent HTTP and retained native-consumer teardown previously held by
[the lifecycle shell](../../cmd/gateway/gateway_run_lifecycle.go). It is a bounded
part of the lifecycle decomposition; startup, admission, source selection and
driver registration remain with their existing owners.

The API composition (`gatewayAPIComposition.serve`, see
[gateway composition owners](https://github.com/Project-Helianthus/helianthus-gateway/blob/main/docs/architecture/gateway-composition-owners.md)) registers the
consumer shutdown in the process-shell shutdown sequence after successful HTTP
acquisition. The release that `runGatewayLifecycle` registers afterwards runs
first: it closes the runtime-control admission. The shutdown delegate then performs these steps synchronously:

1. Stop and join the transport watch.
2. Publish managed transport retirement.
3. Stop HTTP admission and drain admitted requests using the existing HTTP
   shutdown helper and its unchanged timeout and close fallback.
4. Close the deduplicator.
5. Close bus observability.
6. Close the mDNS advertiser.

The control-plane context release, registered before the HTTP control plane
started, cancels that context after the delegate returns. The control plane
remains independent of parent cancellation until then. Other releases retain
their acquisition positions.
Optional absent resources are ignored. Each HTTP or consumer close error keeps
its existing log label; failures do not prevent subsequent closes and do not
join the lifecycle result. The shell calls the delegate once.

[Fake-only characterization tests](../../cmd/gateway/gateway_consumer_shutdown_test.go)
assert exact callback order and counts, each close failure, nil resources,
canceled parent behavior and drain completion before consumer
release. A lifecycle test asserts through the process-shell step trace that the
control-plane context is registered, the HTTP control plane starts and the
consumer shutdown is registered before the generation tasks, and that the
generation tasks are released before the consumers and the control-plane
context; source assertions guard the production delegate bindings. These checks
prove offline ordering, not physical qualification, deployed acceptance or
binary neutrality.

This structural change affects the gateway runtime and binaries that contain
it. Release, security and hardware evidence must be renewed for those artifacts;
full repository CI, applicable transport/conformance gates and independent
review remain shipping requirements. Protocol contracts, native evidence,
last-known-good fields, fail-closed admission and MCP/GraphQL contracts are
unchanged by this ownership extraction.

## Retained eBUS consumers

The process-scoped bindings to the eBUS driver instance have one owner, the
private `retainedEBusConsumers` in
[the retained-consumer owner](../../cmd/gateway/gateway_retained_consumers.go):
the late-bound writers and watch providers. The driver module owns every bus
consumer.

- Collaborators: the live admitted-source authority and the five late-bound
  writers and watch providers are required. The
  constructor rejects a missing one before the HTTP control plane starts.
- Failure isolation: a stopped driver instance leaves the bindings in place.
  Writes fail closed without an admitted source.
- Teardown: the owner holds no resource to release.

[Unit tests](../../cmd/gateway/gateway_retained_consumers_test.go) cover the
rejected wiring and compare the reported command routes with the registered
tools.
