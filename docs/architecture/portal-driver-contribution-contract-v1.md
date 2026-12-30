# Portal driver contribution contract v1

`helianthus.gateway.portal-contribution/v1` is a closed, declarative driver
manifest. It gives the gateway Portal a versioned label, group, field, view,
action and typed-native-diagnostic contribution without transferring semantic,
native, rendering, navigation, state or authorization ownership to a driver.
The matching machine schema is
[`portal-driver-contribution-v1.schema.json`](../schemas/portal-driver-contribution-v1.schema.json).

The later host-composed read model is `helianthus.gateway.portal-catalog/v1`.
It binds a validated descriptor to one catalog revision, SemReg snapshot and
evaluation digest, driver source epoch/generation, installation/resource/
service/capability context, per-field semantic state, and caller-scoped action
presentation. Catalog composition does no native I/O.

## Closed descriptors

Every manifest has contract `helianthus.gateway.portal-contribution/v1`, a
stable manifest id/version, a driver id plus typed native contract, the exact
`helianthus.semantic.kernel/v1` requirement and exact SemReg PackRefs. v1 only
accepts major contract 1 and does not select a newer pack version.

Groups are resource-scoped labels with unique ids/orders. Fields carry exact
field, service, capability and canonical-unit DefinitionRefs. The SemReg index
must resolve each reference, confirm the exact field/service/capability
ownership relationship and confirm the field's exact canonical unit. There is no scale, offset, formula or
alternate unit in the manifest. Display conversion is consumer-only; the Portal
keeps the original SI value and unit in the detail.

Views select only `summary`, `field_table`, `relationship_graph`, `state_strip`,
`timeline`, `evidence_table`, or `session_controls`, and only the slots
`lens` and `native_diagnostics`. The `lens` slot requires the ID of an existing
SemReg catalog lens; `native_diagnostics` cannot name one. Actions carry
presentation metadata and exact service and capability refs. A semantic action
names its operation, argument and effect; a native action names an admitted
native action member instead. The host revalidates either route before calling
its owner. Diagnostics identify a
typed native-contract field/action member. They never describe decoding.
A view may reference only fields and diagnostics owned by its own group; a
missing reference remains a dangling-reference rejection before group ownership
is evaluated.

SemReg catalog planes, lenses and lens results supply the installation,
resource and capability navigation (PTL-1, PTL-2). Neither the Portal host nor
a manifest defines a plane, lens or perspective. The host implements localization,
rendering, accessibility and navigation cleanup. The native registry is outside
the graph (NTV-1). A manifest cannot contain JavaScript, HTML, CSS, web components, URLs,
GraphQL/query text, JSONPath, formulas, register offsets, opcodes, decoders,
routes, retry policy, authority or precondition results. There is no arbitrary
component escape hatch.

The Portal reads these records from the GraphQL fields `semantic_element_catalog`,
`semantic_traversal` and `semantic_lens`. Each field is a string that holds one
canonical SemReg JSON record. In the catalog, planes, lenses and entries carry
the member names `ID`, `MaxDepth`, `Relations`, `Ref`, `ElementKind` and `Planes`. An entry
outside every plane has null `Planes`; any other entry names only declared planes.
A lens with `MaxDepth` 0 declares no depth and is read to the traversal bound of 32; a deeper lens is refused.
A lens names declared planes. Its `Relations` are null, or name catalog relations in its planes. The pages of one
view keep the catalog, lens, entry and cut of the first page, with the same member
snapshots. A continuation token that a view has already received refuses the read.
Each row belongs to a member of the cut, and a resource has a depth of 0 or more. An
excluded asset stays a member of the cut and has no rows. A lens page gives its
omissions only in the `not_included` list of its cut. Only a lens relation has
`in_plane`. A lens page carries the resource of each service and fact. Each capability
has an `instance_id`. The candidates of one fact have distinct `candidate_id` values.
Driver generations and candidate revisions are positive integers. The `not_followed`
count of a frontier row is an integer of 1 or more, so a frontier always means a partial view.

The Portal checks the closed vocabularies of the members that it shows or decides on
against the SemReg definitions, together with the rules that tie them to other members:

- Only a `member` entry is in planes, only a `relation` entry has relation attributes,
  and only a native owner uses the `native.` namespace.
- A symbol in a `native.` namespace has `known` false. Any other symbol has `known` true.
- SemReg evaluates fact conflicts. The Portal checks that each returned conflict has a
  distinct identifier, kind `value`, state `open` and evidence, and names at least two
  distinct candidates returned for that fact. It displays the conflicts as returned.
- A traversal relation is qualified and coherent, because a traversal gives only the
  relations that it follows.
- A lens also gives relations that it does not follow. `in_plane` is true for a qualified,
  coherent lens relation and false for any other, which the Portal never shows as current.
- An entry status belongs to a page without resources: `no_site` for the sites entry,
  `no_lens_root` for lens roots.
- Restricted evidence is redacted, and only a declared origin has certification evidence.

It also checks the catalog and the records of one view against each other, because each may be valid alone:

- The catalog has one definition of each plane, lens and entry. An entry is identified by
  its owner, identifier and version, and names a plane once.
- The catalog has all six planes and at least one relation in them, because the installation
  tree reads every plane. SemReg sets no minimum for lenses. A catalog with an empty `lenses`
  list is valid, and the navigation then shows the installation tree and the planes.
- The pages of a view are one walk. Its resources start at depth 0 and go on without a gap
  or a lower depth, up to the requested depth. A resource entry is the only root of its
  walk. Sites and lens roots may give many roots.
- An entry status stands on the only page of a walk, which then has no rows. Any other page
  has a resource.
- Each resource, relation, service, capability and fact occurs once in the view.
- A fact has the asset of its subject, because an asset publishes facts only about its own
  resources. Another member of the cut is refused, on any page.
- The key of a fact names its subject. The catalog entry of the fact, `Fact.Subject.Dimension`,
  tells which dimension of the key holds the resource identifier. That identifier is the
  `subject` of the fact, also when the asset has other resources. A key may have other
  dimensions, each once, and the Portal does not compare them with the subject.
  The fact's versioned definition must resolve to that entry. Every candidate with a
  value uses the kind declared by its `Fact.ValueKind`.
- A service has the asset of its `resource`, for the same reason. When the catalog entry of
  the service has a `Service.SubjectKind`, the resource is of that kind. A service with
  `SubjectClasses` instead admits more than one kind, and the Portal does not check them.
- A capability's versioned definition must resolve to a catalog entry whose
  `Capability.Service` names the definition of its service instance. Each row has a
  binding identifier. A capability has the same asset, binding, source epoch and driver
  generation as its service, and its service is on the same page. Service and capability
  identifiers are unique in one asset, so two assets of a cut may use the same one.
- A `depth_limit` frontier row names a resource at the requested depth. A `fanout_limit` row
  names a resource before that depth. A walk that ends before the requested depth has no
  `depth_limit` row.
- A relation has an end on its page. Its other end may be on another page. Both ends of a
  traversal relation, or of a lens relation with `in_plane` true, are in the view. A
  traversal relation is one that the catalog has in the requested planes. A lens relation
  with `in_plane` true is one that the lens names, or one in the lens planes when the lens
  names none. A lens relation with `in_plane` false may have any definition.
- SemReg evaluates traversal. The Portal uses the returned depths, relations and frontier
  to display the view.
- The pages of a lens repeat its omissions, because its page token binds them. The pages of a
  traversal repeat the assets with the reason `excluded`. Its other omissions may change when
  the gateway captures the same cut again. A new view may give other omissions than the last.

SemReg gives no record that breaks these rules, so a break means a malformed response. The
Portal checks only members that it reads. It does not check the kind of a root or the
order of resources at one depth, and it sets no size limit.

An API error, invalid JSON, a missing
or invalid member, a page from another cut or a break between records refuses the read, and the last valid
view stays.

The shell marks the selected navigation control with `aria-current="page"`
and clears that state on other controls. Catalog refresh exposes `aria-busy`
until the latest request completes, including failure. Replacing catalog
content restores focus to the equivalent enabled paging control when focus was
inside that content; if the control disappears or becomes disabled, focus
returns to Refresh. Focus outside the catalog stays in place. A failed refresh
retains the last valid content and its focused control.

The JSON size limit is 256 KiB. Limits are 64 groups, 64 views, 512 fields, 64
actions and 128 diagnostics. IDs are manifest-scoped Unicode strings of at most
128 code points; this is the JSON Schema `maxLength` and Go validator limit.
IDs and orders are unique within each collection. A host canonicalizes
validated arrays by `(order,id)`, serializes the canonical value and derives its
trusted SHA-256 digest. Publisher-supplied digest metadata is never trusted.
Equal driver/manifest/version records with different derived digests are a
conflict and neither is rendered; the identity/version is quarantined for that
catalog generation. A rejected
manifest is isolated to that contribution; Portal Core and other valid drivers
remain available.

Every record order is a signed 32-bit integer from `-2147483648` through
`2147483647`. The JSON Schema, raw wire decoder and typed Go validation use this
same portable range, including Linux 32-bit builds.
Schema-valid integral decimal and exponent spellings, such as `1.0` and
`1e0`, are accepted without float narrowing and normalize to that typed order;
fractional, non-finite and out-of-range forms reject.

The wire decoder rejects invalid UTF-8 before JSON parsing, duplicate object
keys, non-object top-level values, unknown members, and every missing member
required by the schema; deliberately empty arrays and a present `order: 0` are
preserved as distinct valid wire values.
Every required wire member is also type-checked and non-null before typed
decode. Direct typed admission requires each schema-required array to be a
non-nil slice, while explicitly empty arrays remain valid where the schema
permits them. Native diagnostic member IDs follow the same non-empty,
128-code-point identifier rule as every other public ID.
Every raw object is checked against its exact, case-sensitive schema member
set before typed decoding. Case-folded aliases and duplicate semantic targets
with distinct wire spellings are unknown members, never alternate fields.
It also rejects escaped unpaired UTF-16 high or low surrogates before JSON
normalization; a valid high/low surrogate pair remains a valid JSON string.
Canonical order is `(order,id)` for descriptor records, `(id,version)` for
required PackRefs, and lexical identifier order for view field/diagnostic
reference lists. Direct typed admission applies the same 256 KiB bound to the
trusted canonical JSON encoding. Registry and fixture-index lookups use typed
tuples, never delimiter-concatenated identity strings.
Canonicalization keeps every schema-required explicit empty collection as a
non-nil empty slice, so its canonical JSON remains `[]`, never `null`.
`StaticIndex` keeps those tuple keys private and exposes `NewStaticIndex` plus
typed add methods for each pack, definition, unit, service-capability, field,
operation and native-member relation and catalog lens; its zero value initializes safely on the
first add.

## Contributor of a hosted page

A driver that describes a page for each of its instances names the contributor
in `contributor.driver_id`. The registry holds one generation per contributor,
and a driver does not know the instances of other drivers. The host therefore
gives every followed instance a contributor of its own. The rule is the same for
every driver:

1. A valid name that no other page needs is published as described. This is the
   normal case, and the name does not depend on the start order.
2. Where several instances describe one name, the instance whose configured key
   is that name keeps it. If several drivers use that key, the first of these in
   the configuration keeps it. If no instance has that key, the first one in the
   configuration that describes the name keeps it. An instance that gives no
   admissible description when the host begins to follow the pages takes no
   described name. It reserves its key as if it described it.
3. Every other instance contributes under its whole reference, the JSON array
   `["<driver kind>","<instance key>"]`. If the reference exceeds 128 code
   points, the name is `host.instance.` and the hexadecimal SHA-256 digest of the
   reference. A generated name that another page holds, or that is the
   configured key of another page, is replaced by `host.instance.` and the
   digest of that name, until it is free. If the resulting name would take the
   canonical manifest past 256 KiB, the page contributes under a short name
   instead: a base 36 number of at most 12 digits that fits, counted up from the
   digest of the reference until it is free. If all of these are held, the number
   uses every visible ASCII character that takes one byte in the manifest, with
   at most 9 digits. If these are held as well, it also uses the space and the
   delete character, which take one byte too. A page for which no name is free is
   not published until another page gives one up.

Only `contributor.driver_id` is replaced. The native contract, the manifest ID
and version and the content stay as described, and the trusted digest covers the
published contributor. A page that the contract refuses, for example for an
invalid name or an unsupported contract, is not published and takes no
contributor. The other pages stay. A native member is not checked when the
contributors are first assigned, unless its driver declares the reply that holds
it, because an instance registers its members only when it starts. Publication
checks every member. If the first publication of a page is refused, the page
gives up the names that it was assigned. A generated name becomes free. A
described name passes to the next page in the configuration that describes it,
whether or not that instance runs. Literal claims take precedence as in rule 2.
Among pages without a literal claim, a page for which no name was free goes
before the others. If the next page is already published under a generated name,
the host publishes it again under the described name. If it was published under a generated
name and is stopped, it takes the described name at its next start. The host also
publishes a running page for which no name was free as soon as it can have one.
None of this applies to the configured key of the refused page, nor to a name
under which the page was published before.

An instance can also change its description before its first publication. It then
gives up the name that it was assigned for the earlier description, or the key
that it reserved without one, and that name passes on in the same way. This
includes its configured key if it no longer describes that name.

The host reads all descriptions once before it publishes the first page, and
again at every publication. A contributor belongs to its instance until the host
stops following the pages. Once it is published, a stop, a failure or a
replacement does not pass it to another instance. A manifest ID and version that
an instance has published under a described name keeps its contributor, also if a
replacement changes its size. Only unchanged content moves, when the described
name passes to the instance. Changed content therefore needs a new manifest
version: the registry refuses it as a digest conflict, or for its size if the
contributor no longer fits. If a replacement describes a name that it did not describe
before, the name is assigned at that moment: it is published as described if no
instance holds it, and rule 3 applies otherwise.

Publication and withdrawal use the assigned contributor. Each publication takes
a later generation of that contributor, and a withdrawal removes only the exact
generation that the same instance published. This includes a generation whose
manifest the registry quarantined: the quarantine ends when the instance stops or
is replaced, or when the host stops following the pages, also if the replacement
is published under another contributor. A replay or a refusal that leaves the
registry unchanged gives the hosted instance no ownership of that generation.
The start, stop or replacement of one instance therefore leaves the page,
generation and values of every other instance unchanged, except where an
instance passes on a name under which it was never published.

The contributor does not select the native method of an action. The host resolves
the contributor of an accepted manifest to the instance that published the page
and calls only a method that this instance registered in a namespace of its own
driver kind. The claim must name the source epoch and the driver generation for
which the page was published. If the page is withdrawn, or another instance or
generation is behind the contributor before dispatch admission, the claim is
stale and no method is called, also when the contributor equals a driver kind.
The host checks that the same publication is still accepted after preparing the
native method. A contributor that is published without a followed instance names
its driver kind itself.

## Rows of a hosted page

The catalog has one row for each graph resource that the instance of a hosted
page publishes for it. The row has the resource identifier of the graph, so two
devices of one family have two rows, whether they are two instances or belong to
one instance and one asset. The host reads all rows of a catalog, the lens
members and the lens of every report from one captured cut.

A group of the page binds to a resource of the instance's asset under these
conditions:

1. The instance publishes, in its current source epoch and on that resource, the
   service of the first field of the group. A group without a field uses its
   first action.
2. The `resource_context` of the group admits the resource. It has one of three
   forms:
   - The identifier of the resource. Identifiers are opaque, so
     `resource:evse:a` and `can/modules/pack.02` follow the same rule.
   - A resource kind of the element catalog, such as `resource.evse`. It admits
     the resources of that kind.
   - The presentation slot of the group. It is the subject word of the service in
     condition 1, such as `inverter` for `pv.service.inverter`, and admits every
     resource that condition 1 gives.

   The identifier stands first. If a resource of the asset, in any state, has the
   context as its identifier, the context is no kind and no slot, and no other
   resource is admitted. Any other context names a resource that the instance does
   not publish, and admits nothing.
3. If any lens view of the group names a lens, the resource is in the root walk
   of at least one of the named lenses at the captured cut. A group with no
   named lens uses the lens of the admitted row's report. A read of that lens
   from the row's resource entry uses the same cut. Both forms require the
   instance, service and capability checks.
4. The service and exactly one capability of the group are qualified and
   available, and both have one current binding.

The row has the service and the capability of the first group that binds. Another
group binds to the same row only if it has the same service and capability. A
field or an action is offered only through a group that is bound. The context is
presentation metadata and never the identity of a row. A contribution that is not
the page of a hosted instance still names its resources by their identifiers.

The `source.revision` of a row is the identifier of the captured cut. A claim on an
action of the row repeats it, and the host refuses the claim as stale when another
cut has replaced that one.

The dispatch of a native action selects a method of the instance and gives it no
argument. The method therefore cannot tell resources of one instance apart, and a
kind, a slot or an identifier in the page does not reach it. If the groups with an
action on a native member ask for several resources of the instance, the action stays
visible on each row with `enabled` false and the reason `native_target_ambiguous`, and
the host refuses a claim on it. A resource counts also when it has no row, for example
because its capability is not available. It counts only if the instance publishes the
resource or a service on it in its source epoch. An identifier in the page does not
make a resource of another instance a target. The rows keep their readings. An action whose
groups ask for one resource alone stays enabled, also when other instances have the
same action or the page has other rows. A contribution without a page follows the same
rule for the resources that it names on one asset.

The report of a row is the one of the
[typed current read](projection-report-lens.md). If the asset holds other
resources of the same kind, resources that only another instance publishes, or
other resources that the page asks for, the report of each row leaves out the facts
of those resources, also of one that has no row because its service or its capability
is not available, and its lens is entered at the resource of the row if the lens
holds a fact there. A row without a reading keeps its service. Its report names the
lens too, entered at the resource of the row through that service.
A fact is of the row when its key names a resource that the qualified relations
and the anchors of the asset connect to the resource of the row without one of
those between them, such as a phase of an inverter or its system. The snapshot and
the evaluation of the row are those of the whole asset. A contribution without a
hosted page uses the same snapshot, evaluation and resource report from the
captured cut.

The gateway logs a resource that a page asked for and that has no row. Each
context of a page that no resource satisfies is logged on its own, also when
another group of the page has a row. A context that is a resource kind asks for
each resource of that kind that the instance publishes: one without the service is
logged under its own identifier, also when another resource of the kind has a row.
The instance publishes a resource when the origin of the resource, or a qualified
identity link of one of its bindings, names it. Other resources of a shared asset
are not logged. The reasons are:

| Reason | Meaning |
| --- | --- |
| `capability_unbound` | The instance publishes facts of the pack, but no complete current service and capability on the resource. A qualified fact alone gives no row, because the row would state a service that the instance does not publish |
| `capability_ambiguous` | The resource has more than one service or capability of the definition |
| `capability_unavailable` | The service or the capability is not qualified and available |
| `outside_lens` | The resource is not in the lens that its page names |
| `resource_context_held` | Another page has the row of this resource. The instance configured first keeps it, and the unsuffixed driver ID of a family stands before that ID with a label |
| `asset_excluded` | The cut leaves the asset out, because another asset has the same resource |
| `evaluation_failed`, `source_record_incomplete` | The snapshot cannot be evaluated or reported at the instant of the read |

An instance that has not published the pack has no row and no reason, also when
another instance publishes the pack in the same asset. A stopped
instance or a withdrawn page has no row, and no other row takes its values. The
catalog only reads the host: a page that is published or withdrawn changes no
publication and no output that reads the host, such as the Matter bridge.

All rows are read from one retained cut. If SemReg drops that cut before the last
lens read of the rows, or the host cut or its resource listing cannot be read for
another reason, the catalog request gives an error and no catalog, so such a
failure does not look like a domain that is `ABSENT`. The read is not repeated,
and the next request takes a new cut. An action whose catalog read loses its cut
is stale. A cancelled read serves no row.

A service and its capability can outlast a reading that the driver takes back. The
row then stays without that value.

The Portal shows a view without a lens of its own in the lens that the report of
the row names. It leaves out the groups that name another resource, also when the
row is bound through a group for its kind. When the asset holds several resources
of the kind, or the page asks for other ones on the asset, it shows a fact beside a
resource only if the fact is of that row. If the only others on the asset are
resources that another instance publishes, it leaves out the facts of those and of
what is connected to them alone, as the report of the row does. A dimension can
also qualify a fact, and its text can equal an identifier. If a key holds
identifiers of this row and of another resource, the Portal shows the fact only if
the report of the row cites it.

A retained observation outlives its source, so the devices that are left on the asset
do not tell whose it is. The catalog details list one, in the snapshot and in the
evaluation, only if its own records show that it is of the row:

- Its key names the resource of the row, a component that is anchored to it, or a
  current resource that a qualified relation or the anchor connects to one of those
  directly. A resource of the same kind, one that has or had the service of a row of
  the page, one that the page asks for, and one that only another instance publishes
  are other devices, in any state.
- The identity link of its binding names that resource or one that it is anchored to.
  The link also decides if a qualifier of the key has the identifier of another
  resource.

The details state how many other retained observations they leave out. A device that
has restarted keeps its own earlier observations.

The shared read has one outcome for a fact definition on the whole asset, so an
expired reading of one resource withholds the definition for all. If that outcome
covers several resources and withholds a reading, the overview takes the outcome
from the report of the row. It does so only for a reading that is qualified,
promoted, valid and available itself and has no open conflict and no pending
source. A fact that the report of the row does not cite keeps the shared outcome.

The report of a row states the mapping of a fact and not its state. The overview and a
lens view therefore show a value by one rule, also when the mapping is `exact`: the
reading is qualified, promoted, valid and available, and it has no pending source and
no open conflict. Only an explicit selection of one candidate settles an open conflict
for the view. Otherwise the value is `withheld`, beside its conflicts and evidence.

The catalog view sets no limit on the number of rows. It lists 64 of them at a
time, and its paging controls reach every row.

The overview and a lens view show the cards of up to 16 rows at a time, and their
controls reach the others. The node budget of the cards applies to the rows that
are shown. If the cards of 16 rows exceed it, the Portal shows 8, 4, 2 or 1 rows at a
time. If one card exceeds the budget alone, a notice that names its resource and
says that the contribution is unavailable takes its place. The range and the controls
stay, so the rows before and after it remain in reach. If the only row exceeds the
budget, or every row of a lens view does, the cards are refused. Each row of the
catalog repeats the snapshot and the evaluation of its whole asset, so the size of
the catalog grows with the rows of an asset. The read limit of 4 MiB therefore
applies to the shared read of the assets that are shown, and not to the catalog.

The catalog does not state which groups the host bound to a row. The Portal leaves
out a group whose first field has another service or capability than the row. It
does not know the actions of a group, so it also does not name a group without a
field if another group of the row has one with the service and the capability of
the row. If that group without a field has a view with the `session_controls` renderer
and no shown view has it, the card lists the actions of the row once, without the
group. There is one exception: if the resource is in no lens of those
other groups, an action binds the row, and the overview shows the groups without a
field. If several groups without a field can hold the action, one of them may not be
bound to the row. The card then names none of them and shows none of their views or
diagnostics. It lists the actions of the row once if one of those groups has a view
with the `session_controls` renderer. If all groups that can bind a row name the same lenses, the row itself
proves that the resource is in them. Otherwise the overview reads those lenses
with `semantic_lens` at the cut of the row, from the lens roots along the outgoing
relations to the declared depth, as the host does. It leaves out a group whose
lenses do not hold the resource. If a lens cannot be read, the
overview reads the catalog again, and after the third attempt it leaves out the
groups that name the lens. An unread lens does not prove that an action binds the
row, so it shows no group without a field in place of those. A lens view follows
the same rules, with the same lens reads at the cut of the rows, for the exception
of the action too. The resources that the view itself reaches do not prove a
membership, because the view follows relations in both directions. It leaves out the
groups of a lens that cannot be read, for example because the cut of the rows is no
longer retained.

The rows, the reports, the actions, the edges and the group membership of a lens view
are from one cut. A publication on any asset can change the edges and the membership,
also when the snapshot of a row stays the same, so equal snapshots do not prove one
cut. A page can also be withdrawn without a new cut, so an equal cut does not prove
that the admitted catalog still holds. Each time a lens is opened, the view therefore
reads the catalog again, and the rows and the actions of a withdrawn page are gone. If
that catalog is from another cut than the lens, the view then reads every page of the
lens at the cut of the catalog. After the third attempt it shows the graph without
contributions and says so. If the Portal has no admitted catalog, the view reads none
and shows the graph alone. The controls of the cards stay on the cut of the view, also
when another catalog is admitted.

## Truth and actions

Semantic availability, freshness, validity, qualification, promotion, conflict,
selection and projection loss remain SemReg facts. Driver lifecycle remains
DriverManager state. A view independently reports `complete`, `partial` or
`empty`; partial retains valid siblings. `unavailable`, `stale`, `conflict`,
`unknown`, `unsupported`, `withdrawn` and `withheld` stay distinguishable. A
missing value is never rendered as zero.

Actions are caller-scoped. Without discovery permission they are hidden; with
discovery but no invoke permission they are visible and disabled. A discoverable
invokable action is enabled only if the exact current capability, binding,
generation, semantic revisions, typed preconditions, route and deadline are
admitted. Invocation repeats every check. A visible descriptor or enabled button
does not grant authority.

Hidden means absent: a caller without discovery permission receives no action
DOM node, label, identifier, count, tooltip, description or other explanatory
text. Test-only state evidence may record that condition, but is never rendered
in that caller's action surface.

## Fixture and #552 boundary

`portal/contributionv1/testdata/five-domain-catalog.json` pins Thermal/HVAC
1.0.0, PV 1.0.0, Storage/BMS 1.1.0, EVSE 1.0.0 and Infrastructure 1.0.0. The
fixture-driven INT-09 static prototype covers installation/resources,
capabilities and prototype views, HVAC/PV-BMS/EVSE, unavailable
Infrastructure and retained negative states. The fixture carries resource and
capability state, contribution-state binding, perspective entries and default
navigation. The prototype reads those records generically, so a changed state or
valid sixth fixture contribution requires no manifest-id/product branch. Fixture
tests validate the presentation references before the prototype uses them. It
has no production handler, network request or operation invocation.
Each resource and contribution-state record carries the full registry identity
`(driver_id, manifest_id, manifest_version)`. The prototype requires that full
identity to match the selected resource and admitted manifest, so colliding
manifest IDs from distinct drivers or versions cannot select one another's
fields or actions.
Fixture validation binds a capability reference with the typed
`(resource_id, capability_id)` tuple, so delimiter characters in either ID
cannot alias another resource/capability pair.

The state fixture records the open gateway #552 reconciliation: B503 target
context is resource-scoped; its five native availability states are retained;
session strip/nav-away cleanup and typed history are shell responsibilities; AD02 remains an install-write omission banner; transport stays
GraphQL-only; M8-TGT-01..04 and F1-F8 are INT-10 implementation acceptance.
This document and fixture do not close #552.

INT-10 must bind this descriptor to the accepted catalog/admission transport and
then prove production integration. This v1 package does not alter Portal
handlers, drivers, SemReg, MCP, GraphQL, Prometheus, Home Assistant, generated
assets or device behavior.
