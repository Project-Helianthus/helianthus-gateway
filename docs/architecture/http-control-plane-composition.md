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
| MCP | `installGatewayHTTPMCPSurface` in `cmd/gateway/gateway_http_mcp_surface.go` | MCP server, gateway, GraphQL builder, configuration | Vaillant B503 tools with the eBUS driver lifecycle observer and the GraphQL provider sharing their session manager, then the responder capability, then the schedule and configuration writers |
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
unconditional runtime-control tools, optional eeBUS provider and command router,
Modbus tools, and the status,
bus-observability, watch and semantic adapters in their existing order. It does
not mount routes, start services, open listeners or introduce configuration.

The returned handlers and MCP server use the same snapshot provider as the
returned metric renderer. The caller passes that provider to Portal. An absent
semantic hub continues to report unavailable. Optional native providers remain
optional; evidence capture requires its existing enablement and collaborators.
Registration performs no native acquisition and does not confer qualification.

The caller retains the route plan and listener lifecycle and delegates the
family-specific wiring, responder capability and schedule/config writers to the
MCP surface above.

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
