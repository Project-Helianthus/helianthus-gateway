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
- The depth of a resource is its smallest number of steps from a root along the current
  relations of the view. Sites are followed from `from` to `to`, a lens and a resource entry
  either way. A relation may lead more than one step deeper only from a resource with a
  `fanout_limit` frontier row. A lens relation that is not current leads nowhere.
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
