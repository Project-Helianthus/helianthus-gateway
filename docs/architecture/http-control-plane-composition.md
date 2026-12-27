# HTTP control-plane composition

`startHTTPServer` in `cmd/gateway/gateway_http_server.go` is the server-lifecycle
orchestrator. In order, it validates configuration, builds the Portal clients,
composes the providers, installs the MCP surface, registers the core routes,
builds and mounts the Portal surface, and starts the listener. It calls
`newHTTPControlPlaneProviders` once after validation and returns any
composition error before mounting routes or starting a listener. Its signature
is unchanged.

Each surface is built by named functions in its own file:

| Surface | Owner | Required inputs | Builds |
| --- | --- | --- | --- |
| MCP | `attachGatewaySemanticGraph` in `cmd/gateway/gateway_http_mcp_surface.go` | MCP server | the semantic graph reads and driver namespace tools on the host tree |
| Portal | `newGatewayHTTPPortalOptions` in `cmd/gateway/gateway_http_portal_surface.go` | gateway, GraphQL builder, MCP server, Portal configuration runtime | `portal.Options` from `gatewayPortalRegistryDevices`, `gatewayPortalSemanticSnapshot`, `gatewayPortalProjectionDevices`, `gatewayPortalProjectionGraph`, `gatewayPortalBusObservability` and `logGatewayPortalRawModbusAudit` |

A surface with a missing required input returns an error and installs or builds
nothing; `startHTTPServer` returns that error before it starts a listener. When
the Portal surface is rejected, the Portal configuration writer is released as
the listener would release it on a startup failure. `startHTTPServer` keeps the
Portal configuration runtime selection, the shared semantic read binding, the
Portal and catalog mounts, and the listener. Route paths, handlers, metric names,
log texts and error texts are unchanged.

The private `httpControlPlaneProviders` owner in
`cmd/gateway/gateway_http_providers.go` creates the shared semantic snapshot
provider, installs the semantic operation route before constructing handlers,
and creates the semantic metric renderer. It registers the MCP server identity,
unconditional runtime-control tools, Modbus tools and the runtime status
provider. It does
not mount routes, start services, open listeners or introduce configuration.

The returned handlers and MCP server use the same snapshot provider as the
returned metric renderer. The caller passes that provider to Portal. The handlers
and the MCP server also read the host tree through it. The metric renderer reads
only its semantic hub. Portal reads that hub and the assets of the managed driver
instances. While no driver host is open, an absent
semantic hub continues to report unavailable. Optional native providers remain
optional; evidence capture requires its existing enablement and collaborators.
Registration performs no native acquisition and does not confer qualification.

The caller retains the route plan and listener lifecycle and attaches the
host tree through the MCP surface above.

## Records the gateway publishes through the driver host

The heating transaction and the operator records publish into the driver host
as well as the semantic hub. The host snapshot therefore holds the heating,
infrastructure and operator records once each, and a reader needs no lookup in
the hub. The code is in `cmd/gateway/owned_heating_publication.go`,
`cmd/gateway/operator_record_publisher.go` and
`cmd/gateway/gateway_host_assembly.go`.

**Ownership.** The host accepts these records through its
[host-owned publication](https://github.com/Project-Helianthus/helianthus-semreg/pull/366).
Startup passes one grant for each source when it opens the host, and the grants
do not change until the next start.

| Source | Granted homes |
| --- | --- |
| the heating source | the asset of the heating instance: the configured one, or the host's own name for the instance |
| `source:gateway-heating-subjects` | the same home, for the resources that name the subjects of the heating facts |
| `source:gateway-configuration` | the homes the hub has admitted the configuration provider to: those declared for it and those it has published on |

A source or a home outside the grants is refused. An operator record for a home
that the start did not admit waits with `home_not_declared` or
`home_not_admitted`. The home `asset:installation` belongs to the host and is
never granted. Operator records configured there are published, changed and
withdrawn in the hub alone. Configured infrastructure resources, such as a grid
connection or a meter, are operator records. A driver instance publishes its own
infrastructure records through its session.

**One transaction.** The hub transaction stays the writer. After it accepts a
batch and before it commits, the gateway publishes the difference between the
staged records and the host's records of that source and home.

- A record keeps its source, identifier, value, times, quality, evidence and
  freshness policy. SemReg assigns the epoch, the generation and the sequence of
  the host. The revision of a record is higher than the one the host holds.
- When the host refuses, the hub transaction is aborted. No current record of
  either store changes, and the records of the other sources stay.
- The binding, service and capability identifiers are checked against the hub's
  owners before the host receives them. An identifier of another driver is
  refused there, also when that driver publishes in the hub alone. A refused
  publication claims none of its identifiers; the hub's commit claims those of an
  accepted one.
- When the host applied the records but could not store the outcome, it already
  serves them. The hub commits them too, and the host stores the outcome with its
  next publication.
- When the hub refuses at its commit, the host is returned to the hub's records.
  A new binding cannot leave the host by itself. In that case the heating source
  is withdrawn, and the running instance continues under its next generation.
  When the store refuses this return, it is tried again every second, without
  another publication.
- The host kernel requires a resource for the subject of each fact. The heating
  batch names its subject only in the fact's resource dimension. The gateway adds
  the resource of that name, with the kind and the anchor class that the element
  catalog gives, and names it in the identity link.
- That resource has a source of its own, `source:gateway-heating-subjects`. The
  host keeps a resource name under the source that first published it, also after
  a withdrawal, and the heating source changes with the instance identity. The
  subject source stays the same, so an instance with another identity can publish
  a subject of the same name in the same home. A subject is published before the
  facts that name it and leaves after them. All subjects of a home share one
  binding of that source, because a binding leaves the host only with its whole
  source.
- A withdrawn resource keeps its name in the host under its source. A batch that
  needs a new subject is therefore rehearsed before the host receives the subject.
  The gateway applies the subject and the batch to a kernel of its own that starts
  from the host's snapshot of the home, and compares the identifiers with those of
  the other owners. A batch that is refused there changes nothing in the host.
- When the store fails between the subject and the facts, the subject is withdrawn
  again and the subject source keeps its name. When the store refuses that too, the
  heating source tries it again every second and before its next publication.

**Lifetime.**

| Event | Host records |
| --- | --- |
| the heating instance is admitted | the source is opened anew and holds nothing of an earlier authority |
| a fence, a stop, a lost connection or a replaced generation | the heating source and then its subject source are withdrawn; a transaction that is still open cannot publish afterwards |
| a failed withdrawal | the authority is kept and the withdrawal is tried again every second, also when no start follows, and always before a successor is admitted |
| the host starts | heating samples that an interrupted process left are withdrawn, also when the instance now has another source or home. A withdrawal that the store refused is tried again every second. Configured operator records are taken over, and those no longer configured are withdrawn, also in a home that is no longer configured. What the store refused is tried again every second in the same process, and an operator record that depends on it waits with `publication_failed` until then. A configured set that the host refuses, for example for a resource of another driver, is withdrawn from the hub too |
| a Portal replacement | the changed homes are published and the removed records withdrawn; a record that moves to another home leaves the first home before the second receives it. If the set of either home has to wait or is refused, for example for a resource of another driver or for an anchor that a resource of another driver has in that home, both homes keep their last accepted records and show the same reason. This also holds for a move from or to `asset:installation`. The hub changes only after the host has the records of both homes. When the store fails in between, the hub keeps the records of both homes, and the host is returned to them. While the store refuses that too, the host can lack the moving record. When the hub refuses one home after it took the other, both homes are returned to their earlier records in both stores. While the hub refuses that too, the host already has the earlier records, and no other set changes these homes. In both cases the move waits with `publication_failed` and the return is tried again every second. When the return succeeded at once, the move shows the reason of the failure; one that no later publication can resolve is tried again with the next replacement. A deletion that the host could not store is tried again with the next replacement |
| the process stops | every source is withdrawn before the host closes |

The start notes its sources and their homes in `host-publication.json` in the
runtime-state directory. It writes the note only once its host has started and so
holds the lock of that directory, and before it publishes a record there. A
process that does not get the lock leaves the note as it is. A note that another
process changed before the lock was taken is read again, and the host is opened
with it. A note that is missing or cannot be read names nothing. The start then
reads the sources and homes from the host's own recovery, before any instance
starts, and opens the host with those. A missing note needs no such read when the
host's journal is missing too, as at the first start, or when the host refuses to
start from it, because no record comes back then. If that read fails too, the host does not open and the
note stays as it is, because the host could serve a sample that nothing can
withdraw. A later start grants the noted sources and homes once more, only to
withdraw the records that it does not publish itself, and then forgets them. If
the note cannot be written, the sources and homes that it does not name yet stay
in the hub alone until the next start, because no later start could withdraw
their records from the host. Portal changes to such an operator home wait with
`home_not_admitted`.

The metric scrape and its slot assignment still read the hub. GraphQL and MCP read
the host for a home that it holds. A read of either store starts no bus
operation. While the host cannot open its state directory, the hub alone holds
the operator records.

## Snapshots and operations of hosted drivers

GraphQL `semantic_snapshot` and the MCP snapshot tool return the assets of every
hosted driver with their full snapshot, revisions and evaluation. The code is in
`cmd/gateway/gateway_host_semantic_snapshot.go` and names no driver. The host
tree is resolved on each request, because it is bound after the providers are
built.

- The host is captured first. The assets that it does not own are then read from
  the semantic hub in one capture. The complete request is evaluated at one
  instant, which is taken after the host capture.
- An asset whose publication cannot be evaluated at that instant has the reason
  `publication_withheld`. The other assets of the request keep their answer.
- The typed current reads, the metrics scrape and the Portal rows take the host
  capture first and then their instant, in `hostSemanticCurrents`. A publication
  that arrives while a request starts is therefore never later than its instant.
- An asset that neither of them owns keeps the reason `asset_unknown`. An asset
  that the host owns and that has no publication has the reason
  `source_unavailable`. A snapshot that names evidence which is not public has
  the reason `publication_withheld`.
- The evaluation and the check for public evidence are those of the hub.
- The assets of the managed driver instances have one read for GraphQL, MCP and
  Portal, with the admission rules of the hub. A stopped instance has the reason
  `source_unavailable`. A running instance without a publication has the reason
  `snapshot_unavailable`.
- A request selects 1 through 32 assets.

GraphQL `semantic_operation` goes through the host tree to the executor that the
driver registered for the setting. The code is in
`cmd/gateway/gateway_host_semantic_operation.go`. The complete operation
definition of the request selects the method of the installation. The host
compares the revisions, the source epoch and the driver generation of the
request with its current publication and checks the limits of the setting.
The gateway calls an operation at most once and does not repeat it.

| Condition | Reply |
| --- | --- |
| no driver host is open, or the host cannot be read | error `UNAVAILABLE`; nothing is sent |
| the request is malformed or exceeds a bound | error `INVALID_ARGUMENT` or `RESOURCE_EXHAUSTED`; nothing is sent |
| the publication changed since the read | `failed`, `rejected`, `not_sent`, reason `semantic.operation.reason.admission:` with the SemReg error |
| no pack defines the operation | `failed`, `rejected`, `not_sent`, reason `definition_owner_missing` |
| the setting has no registered executor, or no hosted driver owns the asset | `failed`, `rejected`, `not_sent`, reason `semantic.operation.reason.executor_missing` |
| the executor completed | its status, outcome, delivery, acknowledgement, readback relation and reason |

An asset of the semantic hub has no executor on this route.
`internal/semanticoperations` supplies the request, result, error and status
types. Its dispatcher over the hub is not installed in the gateway.

## Driver namespaces in GraphQL

`gatewaySemanticGraphQueryHandler` gives the host's SemReg tree to the query
handler and to the subscription handler. Each request then gets its own schema:
the fields of the gateway schema and the namespace of every hosted driver. No
driver is named in this code. The names come from the namespace plan of SemReg.

| Field | Root | Serves |
| --- | --- | --- |
| `tree_list(node, page_size, page_token)` | query | the nodes, attributes, methods and streams of one node; without `node` those of the installation root, without `page_size` every entry |
| `<namespace>_describe(key, facet)` | query | the descriptor of an attribute, a method or a stream |
| `<namespace>_read(key)` | query | the retained value of an attribute |
| `<namespace>_view_<root>(instance)` | query | a view that the driver declares |
| `<namespace>_call(key, input)` | mutation | a native method |
| `tree_call(method, request)` | mutation | a semantic operation, over HTTP only from one JSON POST body, as `semantic_operation` |
| `<namespace>_subscribe(key, input)` | subscription, over WebSocket and SSE | the native events of a stream |

`key` is the member key that `tree_list` returns. Native input, results and
events are base64 text of the driver's own bytes. A page token belongs to the
request that returned it, because each request reads its own cut.

A query holds its cut until it is answered. A subscription uses a cut only to
find the streams and closes it before the operation starts. It is bound to the
key, so it continues with the next generation of the driver. It ends with an
error when the next generation declares another schema for the stream.

The gateway fields do not depend on the namespaces. Without a tree the schema is
the gateway schema. When a namespace cannot be composed, a request that the
remaining schema serves is answered, and any other request returns first the
error `driver namespaces are not served:` with the cause. A namespace whose name
is not valid in GraphQL is left out in this way and the other drivers stay
served; `tree_list` still lists its members.

The service pane of the Portal uses these fields. It finds a method by its local
name from `tree_list` and takes the namespace from the key, so the page contains
no name of a driver namespace.

In-memory characterization tests cover tool names and schemas, route availability,
optional registration combinations, unavailable providers, early failure,
duplicate registration and shared-provider identity. Source guards inspect each
owner separately and verify the caller delegates before mounting handlers.
`TestGatewayHTTPSurfaces...` tests reject each missing required input of both
surfaces and of `startHTTPServer`, and compare the Portal options built by the
named functions with the former inline composition for two fixed configurations.
This structural change affects runtime artifacts; offline characterization does
not establish binary neutrality, physical qualification or deployed acceptance.
Release, security and hardware evidence must be renewed for affected artifacts.
