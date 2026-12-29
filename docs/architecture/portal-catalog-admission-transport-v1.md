# Portal catalog and action admission transport v1

`helianthus.gateway.portal-catalog/v1` is a Gateway-owned, immutable and
detached Portal read model. It is served only by `POST /graphql/portal/v1` with
the fixed operation names `PortalCatalogV1` and `PortalActionInvokeV1`.

Catalog reads use committed PV, Storage and EVSE snapshots only. Thermal/HVAC
and Infrastructure remain source-absent until an accepted detached source is
registered. They do not call a transport,
native acquisition path, MCP, the existing GraphQL endpoint, M2M GraphQL,
Prometheus, a publisher, or an operation path. The catalog always includes
every semantic pack of the registry. A source-absent domain is `ABSENT`, has no
invented resource, field, or enabled action, and does not turn missing values
into zero.

The host computes contribution digests from canonical validated descriptors.
Two descriptors with equal `(driver_id, manifest_id, manifest_version)` and a
different computed digest are quarantined together and neither is rendered.
Gateway retains those accepted descriptors in a long-lived generation-fenced
contribution registry. A detached source owner publishes its complete generation
when it starts and withdraws that exact generation before it stops; a stale
shutdown cannot remove a successor. Each catalog read takes one detached
registry snapshot, so a driver addition, replacement, or withdrawal cannot
produce a partial contribution set. A new valid driver uses this registry
publication boundary and does not require a Portal handler or bootstrap switch
edit.

The lens members of the catalog, and every row except that of a page that shows
one instance, come from one captured cut of the host. The row of such a page
comes from a capture of its own. The read captures the shared cut once and names
it on every page of the resource listing and of the lenses, so the resource
identities, the values and the lens members have the same revision. A
publication that arrives during the read does not change it: the rows stay on
the captured cut, and the next read serves the publication. If the host no
longer retains the captured cut at the listing, or the caller cancels during
resource listing or lens retrieval, the read gives none of these rows and
reports the reason in the log. When the request remains active, a lens that
cannot be read has no members, and a row that needs it is absent. The read does
not list the newest cut in place of the captured one and does not repeat the
capture.

A request to `POST /graphql/portal/v1` carries its cancellation into this read.
An action invocation there reads the catalog first, so one that is cancelled
during that read finds no such row and is refused as stale. The adapter inside
the Portal handler gives this read no request context, so a cancelled request
there does not stop it.

A row on a superseded cut is a valid read and not an action authority. Native
dispatch compares the claimed revision with the newest cut, so a claim that
names a superseded cut is stale even while the host still retains that cut. This
also applies when the publication arrives between two pages of the comparison. The
comparison precedes the lookup of the idempotency key, so a replay of a claim
that already ran is stale as well once its cut is superseded. A claim that finds
an earlier claim under its key is compared again before it can wait for that
result, and once more after the wait, before it takes the result. A publication
that arrives during the wait makes the waiting claim stale. The claim that
started the call still gets its outcome. If a renewed claim on a newer cut used
the key first, the older claim is stale and does not get the result of the
renewed one. Dispatch repeats
the comparison after it has resolved and prepared the native method.

The native call itself is conditional on the claimed cut. Dispatch gives SemReg
the claimed revision as the expected
[graph cut](https://github.com/Project-Helianthus/helianthus-docs-semantic/blob/main/api/v1/graph.md#113-graph-cut-and-coherence),
with the scope of every asset that the cut was captured with. SemReg compares it
with the committed snapshots and checks the registration of the method in one
admission step, and no publication takes effect during that step. A publication
that arrives before the admission makes the claim stale and the method does not
run, also when it follows the last comparison and no read has captured it. When
SemReg cannot verify the condition, the claim is stale as well. A publication
that arrives after the admission does not stop the call. A claim whose deadline
passes before the admission, also while the call waits for it, ends with a
deadline error and the method does not run, even when the cut is unchanged.
Dispatch does not repeat a refused call.

A claim refused before the method runs leaves its idempotency key free, so a
renewed claim with the same key can run the method. This includes the refusals
by SemReg at the call itself: the claimed cut is not the committed one, the
registration of the prepared method was withdrawn or replaced, or the claim
expired before the admission. Once the method starts, or when it is not certain
that it did not, the key keeps the result, also when the call fails.

An asset may hold several sources: the owner, the source the publication the
catalog reads the descriptor's snapshot from declares the asset with, and
declared contributors. The owner is identified by that source, never by a
driver, so a contributor admitted under the owner's driver stays a contributor.
The catalog groups the service instances
of the descriptor's service by the source of their binding and applies the
single-source rules to each source: one service instance, one capability
instance on it, and a current binding and source epoch that agree with both. It
keeps the owner's path when the owner carries the capability, otherwise the path
of the one contributor whose binding carries it, and attributes the resource and
its actions to the driver of that binding. The owner's path keeps the
descriptor's own attribution even though the hub names its source by the
publication's runtime driver. A contributor's path is kept only
under that driver's own admitted descriptor for the same pack, resource context,
service and capability, so the action, its claim and its binding, source epoch
and generation all name the contributor. The driver of a source is resolved
through the publication hub's source records. The gateway composition does not
supply that resolution yet, and the PV publication does not name its owner's
source; without both, only an asset with one current source is attributed, to
the descriptor's driver, which keeps single-source output unchanged. A resource that is not kept is never dropped silently: the catalog
source reports its domain, asset, resource context, descriptor and one reason
(`descriptor_unusable`, `binding_unresolved`, `capability_unbound`,
`capability_ambiguous`, `contributor_driver_unresolved`,
`contributor_unadmitted` or `source_record_incomplete`) as a capture
diagnostic. The catalog wire contract is unchanged.
The action-stability catalog revision binds accepted contributions and
quarantines, all resource and field bytes, action eligibility, source
snapshot/revision/binding/epoch/generation vectors, lifecycle fence, pack refs,
authorization scope, and every nonvolatile evaluation fact. It deliberately
excludes the top-level `evaluation_instant`, each source evaluation
`evaluated_at` and `evaluate_monotonic` clock coordinate, and the derived
`evaluation_digest`; equivalent detached reads therefore remain invocable while
their source evaluation clocks advance. Freshness, expiry, source revisions and
all other evaluation facts remain bound and are revalidated at invocation. The
catalog digest additionally binds all caller-visible bytes and evaluation time.

Actions are caller-scoped previews. A hidden action is omitted. Invocation
requires a fresh request-bound caller and rechecks the catalog claim,
contribution identity/digest, resource/capability, snapshot/revision, binding,
source epoch, generation, deadline and idempotency key. A gateway adapter must
then admit the exact SemReg operation and exact DriverManager/native binding
before one native invocation. This increment installs no trusted Portal caller
adapter, so the runtime default exposes no actions and rejects invocation.

This contract does not add a renderer, legacy GraphQL compatibility path,
native source acquisition, production authentication, or live control.
