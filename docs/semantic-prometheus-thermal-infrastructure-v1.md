# Thermal and Infrastructure semantic metrics on the scrape route

Status: gateway export binding for issue
[#1339](https://github.com/Project-Helianthus/helianthus-gateway/issues/1339).
Series names, units, label domains and the missing-value rules are owned by the
[bounded transport and semantic Prometheus coverage contract](https://github.com/Project-Helianthus/helianthus-docs-ebus/blob/main/deployment/prometheus-semantic-coverage.md);
this page records only how the gateway serves them. All MCP namespaces remain
pre-stable and nothing here is a stability promise.

## Route and ownership

The existing metrics route (`MetricsPath`, default `/metrics`) keeps its
transport exposition, status and content type unchanged. The bus observability
store still renders every transport and PV/Storage/EVSE family, and the
Thermal/Infrastructure families of `internal/semanticmetrics` follow after it.
No route, listener, collector or acquisition is added, and a scrape never
probes a device or publishes.

## One capture per scrape

The renderer reads the same `hubSemanticSnapshotProvider` instance that HTTP
composition gives GraphQL `semantic_snapshot`, MCP `semantic_v1_snapshot_get`
and the Portal shared-view callback. A scrape captures once: the served cut of
the process semantic hub, every declared asset in bytewise order under one read
lock, with no selection bound. Every value and availability sample of that
scrape comes from this capture and its view. Assets that a driver publishes only
to the driver host are not part of this cut. The transport store renders and
releases its lock before the capture starts, so the sections do not wait on each
other.

## Binding registry

Only assigned slots produce series. Labels are limited to `slot` (a
non-negative decimal), plus the constant `unit` of a quantity, on value series,
and `slot`, `domain` and `field` on
`helianthus_semantic_field_available`; asset, source, binding, service and
dimension identifiers never become labels.

The contract requires slot assignments to be durably persisted before
publication, with retired slots reserved for the scrape target. The gateway
assigns slots while it runs, from the served cut, and stores them in the
[semantic metric slot store](architecture/semantic-metric-slot-store.md) before
a scrape reads them. A scrape never assigns a slot and never writes the store. A
store that cannot be read is logged and named in a comment line of the
exposition, and no value of this section is exported.

## Unavailable values

A missing process hub, a restoring hub, a failed capture, an unbuildable view,
an unvalidated registry or a retired slot withholds the affected values:
configured fields report availability `0` with no value sample. A failure
never reuses an earlier scrape or another read path. The gateway logs a
failure when it begins or changes, not on every scrape; an abandoned scrape is
not logged.

## Evidence

**Proven** by the `TestM38` tests in
[`cmd/gateway/semantic_metrics_runtime_test.go`](../cmd/gateway/semantic_metrics_runtime_test.go)
against a real hub and synthetic publications: the route registered by the
control plane serves the unchanged transport exposition followed by the full
32-field inventory; each scrape captures once, and a publication committed
after the capture appears only in the next scrape; withheld, stale, retired,
mixed-revision and missing-hub cases report availability `0` without values;
many declared hub assets do not widen the labels. Production wiring of the
shared provider is checked from the `startHTTPServer` source.

**Proven** by
[`cmd/gateway/gateway_metric_slots_start_test.go`](../cmd/gateway/gateway_metric_slots_start_test.go),
which starts the gateway with a synthetic heating asset and a synthetic
infrastructure asset on the process hub: `/metrics` has samples of both domains
and of `helianthus_semantic_field_available`, and a second start on the same
state directory keeps every slot.

**Unknown**: behavior with live devices, qualified bindings or a deployment
candidate. Those remain separate acceptance work.
