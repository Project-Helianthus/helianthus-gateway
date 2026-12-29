# Lens of a projection report

A projection report accounts for every requested item of one published
snapshot. When the driver host can evaluate a SemReg lens for that snapshot,
the report also names the lens and the resources each item was read from, so it
can be compared with `semantic_lens` and `semantic_v1_lens_get`.

## Reads that name a lens

| Read | Report target |
| --- | --- |
| `semantic_snapshot` and `semantic_v1_snapshot_get`, for an asset of the driver host | `target:semantic-snapshot-read` |
| The typed current reads of photovoltaics, storage and charging, the Portal catalog source and the current metric domains built from them | `target:gateway-semantic-pv`, `-storage`, `-evse` |

The lens follows from the value groups of the report. A current read has one
group; a snapshot read uses all groups the snapshot publishes.

| Value group | Lens |
| --- | --- |
| Charging, energy management, infrastructure, photovoltaics, storage | `lens.energy_flow` |
| Thermal | `lens.thermal` |

The equipment group describes the devices of every other group and has no lens
of its own. Beside another group it is read through the lens of that group.

The host evaluates the lens over the whole-host cut, the same scope that
`semantic_lens` and `semantic_v1_lens_get` serve regardless of which assets the
read names. The cut must hold the exact revision of the reported snapshot.
Resources of one asset are therefore reached through the relations of another,
such as two charging stations through their common feeder.

## Where the lens is entered

The host enters the lens at one current resource of the asset and follows it in
both directions. A lens always holds its entry, so the entry must be a resource
that the report can cite. The host counts for each current resource what the
report accounts for and the lens holds there:

| Report | Counted |
| --- | --- |
| Snapshot read | The facts that the report names as source keys, and every service with a capability |
| Typed current read | The facts that the dispositions of the report name as source keys. This report accounts for no services |

- A fact, service or capability counts only when the catalog lists its
  definition as a member of a plane of the lens. The connection status of a
  charging connector is on the diagnostic plane. It counts for `lens.thermal`,
  which reads that plane, and not for `lens.energy_flow`.
- The subject of a fact is the resource in the dimension that the catalog names
  for it. Qualifiers such as presets can also name resources and do not count.
- A withdrawn service or capability does not count, because the lens does not
  hold it. An unavailable one does.
- An expired fact counts, because the lens holds it with its evaluation.
- A disposition of the snapshot report names at most 32 source keys, the first
  ones in the order of the snapshot. A fact beyond them does not count, because
  the report cites no resource for it.

The resource with the highest count is the entry, and the lower resource
identifier breaks ties. A row of the Portal catalog is entered at the resource
of the row instead, if that resource has a count and the asset holds other
resources of the same kind, other rows of the same page or resources that only
another instance publishes. Its report leaves out the facts of the others. If the
lens then holds no fact that the report accounts for, the lens is entered at the
resource of the row through the service that the row has there. The service of
another resource or of another binding does not count. No relation is added to
reach a resource. A resource that no relation connects to the entry is not cited.

## What the report states

- `manifest.lens` is the lens. `snapshot_id` and `revisions` are the revision:
  the cut of the lens holds exactly this snapshot.
- `resources` of a disposition are the resources under which the lens holds the
  same fact key at the same revision, or the same capability instance. They
  belong to the asset of the report. A fact is cited from its subject, never
  from a resource that a qualifier of its key names.
- A disposition without `resources` is not evidence from the graph. Its element
  is outside the lens planes, its resource is not reached from the entry, or
  nothing is published for it.
- Outcome, loss and reason do not depend on the lens. Availability in a
  snapshot report comes from the evaluation served beside it, because the lens
  is evaluated at the instant of the cut.
- The outcome of a typed current read states how faithfully the fact is mapped,
  not whether it is available. An expired fact can be `exact` there, while the
  `evaluation` beside the report states that it is unavailable. The snapshot
  report withholds the same fact. Both cite its resource.

## Reads without a lens

`manifest.lens` is absent when no lens can be cited:

- the asset belongs to the older publication hub, which serves no lens;
- the groups of the snapshot have no common lens, or only the equipment group
  is published;
- the lens holds nothing that the report accounts for at a current resource of
  the asset: it publishes nothing on the planes of the lens, or a typed current
  read finds only services. A row of the Portal catalog has a service, so its
  report names the lens if the lens holds that service;
- the cut lists the asset as ungraphed;
- the whole-host cut leaves out the asset or cannot be read;
- the whole-host cut identifier changes between the captures that surround a
  fallback read, so a relation that the lens follows may have changed;
- the host refuses the lens read, or answers for another cut, lens or entry.

A Portal catalog read serves no row if the host refuses a lens read because it no
longer retains the cut of the rows.

If the whole-host capture fails or excludes a named asset over a shared
resource identity, the gateway tries a cut of the named assets. If that cut
still excludes a named asset over a shared identity and the request includes
both managed-instance and other hosted assets, SemReg assembles a separate
cut and omission list for each group from one frozen host view. Both groups
are served at revisions that coexisted, even while both continue publishing.
Reports can cite only a lens from the whole-host cut that holds their exact
asset and revision, with the requested lens and entry.

`PortalTargetReportV1` accounts for the Portal's own presentation entries. It
names no lens, because those entries are not graph content.

## Limits

The SemReg report record has no member for the cut identifier, the entry of the
lens or the reason why no lens is named. A consumer compares the report with a
lens by the snapshot identifier in `cut.members`. One report names one lens
result with one entry, so resources of an asset that no relation connects are
not all cited; the cells of a battery whose driver publishes no pack relation
are an example.
