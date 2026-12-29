# Operator records

An operator record is a graph record whose origin is an operator
declaration, not a native observation. Examples are a configured meter role,
a battery attached to an inverter, or a resource that exists only because the
operator named it. Each one carries an `operator` origin with the audit
evidence of the declaration that created it. It never counts as native
qualification.

The gateway's configuration provider publishes every operator record. The
code is in `cmd/gateway/operator_record_publisher.go`. The records come from
the operator-record section of the Portal configuration (see
[Portal configuration](portal-config-sharing.md), section "Operator-record
section"), which the Portal configuration runtime feeds to the provider. The
preflight also prepares the provider through `composeOperatorStartup` in
`cmd/gateway/operator_record_composition.go` and validates the configured
record set before the host recovers its accepted records. An empty section still admits no source, declares no asset and publishes
nothing, so the published output of an installation without an accepted
section is unchanged. A section that does not load is unavailable: startup
logs the closed code and publishes nothing, and semantic preflight continues
so the shell still starts. Startup declares a configuration-only home for the
configuration provider. It does not declare a home a driver already owns, and
it does not declare a home the record set does not mark configuration-only,
so the driver that discovers that home can claim it. The shape of the
identifier is not ownership. A home a driver already owns stays with that
driver. The configured set is still composed: it is published when that owner
has admitted the provider, it stays pending while the home or its starting
end is not there yet, and a home the owner has not opened to the provider is
reported and left unpublished.

## Host-local observation grants

At startup the gateway reads `observation_grants.json` from the configured
Portal configuration root and passes the declarations to the SemReg host.
Only the local installation operator supplies this file. The Portal
operator-record API continues to manage its own record document.

The file is a JSON array. Each grant declares the `owner` and `observer`
using their configured `driver` and `instance`, plus `resource`, `keys`,
`priority`, and `freshness`. The `keys` use complete SemReg fact keys with
their dimensions. The host checks both planned instances and the resource
named by each key before accepting the grant. An absent file means an empty
grant set. A malformed file or invalid grant fails host startup. See the
[SemReg driver contract](https://github.com/Project-Helianthus/helianthus-docs-semantic/blob/41bf4b2e090c2bd99820595688c99a6d6ce06aa8/api/v1/driver-contract.md).

## Relations in a driver's home

A driver instance of the host publishes in its own home, and the semantic hub
does not know that home. A configured relation there, for example from a
charging station to its EVSEs, is published in the driver host directly. The
installation has to allow it first.

The local installation operator lists the allowed homes in
`publication_grants.json` in the Portal configuration root:

```json
[{"driver": "driver-kind", "instance": "instance-key", "home": "asset:example"}]
```

Each entry names a configured driver instance and the home which that instance
alone publishes in. The home is the asset configured for the instance, or the
one the host derives from the instance. The gateway reads the file at startup
and the Portal has no path to it. Without the file no such home is granted. A
malformed file, or an entry that does not name the only publisher of its home,
fails host startup before the host opens and changes no record. An observation
grant, a pairing, a label and a waiting record give no such authority.

With the grant, the operator-record section needs one `relation` for each child:
`home` is the driver's home, `from` the station and `to` the EVSE, each with the
resource ID that the host serves, and `basis_class` is `configuration`.

- **Admission.** A new relation needs the instance to have published in the home
  since this process started it. A source that the host only recovered does not
  count. Until then the set waits with `home_not_admitted`.
- **Endpoints.** Both ends have to be current resources of that instance in that
  home. Until then the set waits with `starting_end_unresolved`, also when the
  far end is the missing one. The gateway tries a waiting set again after each
  host commit in the home. A resource of a sibling instance is never an end,
  also when both instances have the same key and the same slots.
- **Contradictions.** A `contains` relation is refused with
  `relation_not_qualified` when the driver anchored the far end below another
  resource of the starting end's kind. The host refuses an end of the wrong kind
  with `identity_drift`.
- **One set.** The host commits the complete set of the home in one commit. A
  set that waits or is refused leaves the accepted relations as they were. A
  store failure waits with `publication_failed` and is repeated every second.
- **Only relations.** A set for such a home that also holds an own resource or
  an identity link is not published and shows `home_not_admitted`.
- **Lifetime.** An accepted relation stays while the driver is stopped or
  restarted and over a restart of the gateway. It leaves when the section no
  longer holds it, which needs no running driver, or at the first start without
  the grant.

While a relation names a resource, the kernel refuses a driver batch that
withdraws the resource, with `dangling_reference`. Remove the relation from the
section before the driver has to withdraw that endpoint.

## Who publishes it

The provider is one hub-native source of the semantic publication hub,
`source:gateway-configuration`, with the driver label `gateway-configuration`.
It admits its source the first time it publishes. It publishes on its own key:
its own source, epoch and generation. It never publishes inside a driver's
batch sequence.

The provider publishes each accepted set into the driver host too, under the same
source and into the same home. See
[records the gateway publishes through the driver host](http-control-plane-composition.md#records-the-gateway-publishes-through-the-driver-host)
for the grants and the lifetime of these records.

- **A record whose starting end is a driver's resource** is published on that
  driver's asset. Examples are a relation instance from an inverter to an
  array, or a meter role on a meter. The asset's owner names the provider as a
  declared contributor (`operatorRecordPublisher.Contributor`). The
  contributor's packs are the packs of the record definitions, a subset of the
  asset's packs. The hub refuses a relation instance of any other pack, so the
  provider cannot publish outside the packs its contributor declaration names.
- **A resource that only configuration knows** is homed in an asset whose
  single source is the provider (`operatorRecordPublisher.DeclareHome`). That
  asset is graph-enforced. It holds no binding and no fact, and its resources
  are anchored by an `operator_slot`.
- **An operator identity declaration in the form of an identity link** names
  the home asset, the native resource and the configuration basis class. The
  section records it as `identity_link`. Only the binding's source can publish
  it, so it stays in the driver's own batch. The provider does not publish it.
  It declares the link to the hub (`Hub.SetOperatorLinks`) for the source
  whose binding observes the native resource, with the declaration's audit
  evidence as its basis, and withdraws that declaration when the section no
  longer holds the link. While no binding of the home observes the native
  resource, the link waits with reason `native_unobserved` and is retried
  after later publications. Once declared, its status stays waiting with
  reason `identity_link_pending`, also when its home holds records that were
  published: the declaration was applied, and it was not left unapplied.

## Records and revisions

`operatorRecordPublisher.Set(asset, records, audit)` replaces the desired
record set of one asset. The provider then publishes the difference from the
asset's current snapshot as one batch. It builds that batch under the asset
commit lock from the snapshot it reads there.

- A new or changed record is upserted with its next revision. A record keeps
  its own revision sequence, so a record that is withdrawn and later declared
  again continues its revisions.
- An unchanged record publishes nothing. An unchanged set submits no batch.
- A relation that is no longer declared is withdrawn. A resource that is no
  longer declared is upserted as `withdrawn` with a new revision, and its
  identity record stays in the snapshot.
- Every record carries the declaration's audit evidence: as origin evidence,
  as the basis of a relation instance (basis class `configuration`), and as the
  anchor evidence of a resource.

## Refusals

A record set is checked before publication. During operation, a refused set
leaves the snapshot, the event stream, the provider's admission and its desired
records as they were. A startup refusal preserves the recovered operator
records in the host and restores them in the hub for the refused home and
its move partners. Independent homes still apply their declarations. A home
with no recovered records serves none from the refused set. The Portal
reports the kernel's reason, including `duplicate_identity` for another
owner's record and `identity_drift` for a changed kind or operator slot.
The provider reports these additional reasons:

| Reason | Condition |
|---|---|
| `operator.record.starting_end_unresolved` | a relation's starting end is neither a current resource of the asset nor a resource of the same set |
| `operator.record.audit_missing` | the set carries no valid declaration digest |
| `operator.record.duplicate` | the set names one record key twice |
| `operator.record.native_unobserved` | an identity link names a native resource that no binding of the asset observes yet; the set waits and is retried |

The kernel's own checks still apply to the batch. They cover catalog
membership, the basis classes a definition admits, end kinds and revision
order. A preflight refusal is fatal, as a declaration collision is, with one
exception: at startup no driver has published yet, so a set whose starting end
does not resolve, or whose asset is not declared yet, stays pending instead of
failing. The provider touches nothing for it and applies it again after each
later publication of the hub, until the owner's resource exists. A pending set
that a later attempt refuses for another reason is dropped and not published;
every such refusal of one attempt is logged on its own, so none is lost when
one publication resolves several sets. A Portal replacement supersedes the
sets still pending from startup. A relation the operator removed is not
published when its home asset appears later, and a relation the operator
replaced is the one that is published.

## Lifecycle against fences

- **The driver's fence does not block the provider.** The provider has its own
  control gate on the shared asset. Its records are published, revised and
  withdrawn while the driver's generation is fenced or the driver is stopped.
- **Configuration records survive fences and retirements.** A fence or
  retirement removes only records with a native basis whose binding is no
  longer current. A `configuration` relation instance stays until the provider
  withdraws it.
- **Withdrawal does not depend on the driver.** A relation configured on a
  driver that stays stopped can still be withdrawn, because the provider
  publishes the withdrawal on its own key.
- **Resources do not change on fences.** The driver's native resource stays
  `current` as an identity record after the fence. The relation instance that
  names it keeps resolving.

## Scenarios

`cmd/gateway/operator_record_acceptance_test.go` follows one declaration from
the configuration document to the snapshot and to a graph cut. Its fixtures
are synthetic families and use the catalog's packs. Each scenario below is one
test.

- **From the document to the cut.** The operator-record section declares a
  meter seen through two configuration-only homes (a pairing) and a `measures`
  relation from a driver's grid connection to the first view. After the
  replacement both records show `published`. The relation is on the driver's
  asset with basis class `configuration`, an operator origin and the digest of
  its declaration as audit evidence. Each home holds one current
  `operator_slot` view of the meter, and the provider is its only source. In a
  complete graph cut the relation is a qualified, `coherent` edge, and the
  only finding is `same_unit` for the two views.
- **Published while the driver is fenced.** After the driver's generation is
  fenced, the configured relation is still there. A second meter and its
  relation added to the section are published. The driver's resource stays
  `current`, and both relations are coherent in the cut.
- **Withdrawn while the driver is stopped.** The driver's source epoch is
  retired, as when a driver stops. The configured relations survive. Removing
  the second meter and its relation from the section withdraws the relation
  and marks the meter `withdrawn`. The driver stays stopped, and the relation
  that stays configured stays coherent.
- **A configured relation grants no control.** A meter declared to measure a
  driver's EVSE is a coherent edge. An intent on that EVSE is still refused
  without a send (`ambiguous_route`: no eligible route) while the driver
  publishes no qualified control capability of its own. Once the driver
  publishes one, the same intent is admitted and routed to the driver's own
  binding. The relation is the same in both publications. The catalog has no
  `controls`-type definition yet; a `measures` instance never routes an
  operation.
- **A join of different native anchors is refused.** A pairing that names two
  natively observed meters with different native slots would replace both
  native anchors with one operator slot. The kernel refuses that change in
  each home with `identity_drift`. Both records show `refused`, both snapshots
  stay byte-identical, and the cut reports no `same_unit` finding.

## The remaining limit

An operator identity declaration in the form of an identity link names the
driver's binding, and only the binding's source may publish it. The provider
therefore never publishes it. `Hub.SetOperatorLinks` keeps it pending for the
driver's source, and `Tx.OperatorLinks` hands it to the driver's next
transaction. Declaring it publishes nothing. A driver batch that does not
carry the pending links leaves them pending. The declaration appears only
after the driver's next batch that carries them, so it waits while the driver
is fenced or stopped. The acceptance test covers this limit too. A batch
whose operator links are only the withdrawals pending for that source
commits those withdrawals and leaves a qualified declaration that is still
pending unpublished. Any other carried set that differs from the pending
set is refused, and nothing from that batch is published.

The logger-attached PV family carries the pending links of its source: a
batch that observes a binding carries a qualified declaration when it names
that resource, and a withdrawal of a child carries the pending withdrawals and
leaves a qualified declaration pending. Until a batch carries a declaration,
that declaration is not published.

The section records an identity link: the home asset, the native resource and
the configuration basis class. Startup loads the configured record set, and
the provider declares each configured link to the hub for the binding's
source. An empty section still admits nothing.

No family composition names the provider as a contributor of a shared hub asset
yet. A driver's home in the host is opened by the
[installation's own grant](#relations-in-a-drivers-home). Startup does declare a configuration-only home, whose single source is
the provider. Ownership is explicit and does not follow the identifier's
shape. A home is configuration-owned when its record set holds a resource
that only configuration knows and no driver has declared that home; startup
declares it and publishes the anchor or pairing. A home a driver has already
declared stays with that driver, and startup does not declare a contributor
for it. A home the record set does not mark configuration-only stays
undeclared, so the driver that discovers it can claim it, and a record on
that home stays pending. The acceptance test makes the owner-side contributor
declarations itself, as an owner would, so it proves the path from the
document to the cut once the owner has declared them. A Portal replacement
publishes nothing for an asset whose owner has not admitted the provider, and
it supersedes a startup-pending relation the operator removed so that
relation is not published when the asset appears.

## Ownership

A driver is never a source of the provider's configuration-only asset, so it
cannot publish there. On a shared asset the hub records which driver created
each inferred candidate. Refusing another driver's revision or withdrawal of a
configuration relation instance or of an operator resource needs the same
record for graph records, which the hub does not keep yet. Until it does, the
owner's family publishers must not upsert or withdraw records they did not
create.

See [semantic resource identity](semantic-resource-identity.md) for the
allocation of resource identifiers. See the
[runtime driver provider contract](runtime-driver-provider-contract-v1.md),
section "Control gates of a shared asset", for the contributor gates.
