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
