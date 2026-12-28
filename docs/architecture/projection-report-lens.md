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

The host evaluates the lens over the same cut the snapshot was read from. That
cut holds every asset of the driver host, whichever assets the read names, and
is the cut `semantic_lens` and `semantic_v1_lens_get` serve. Resources of one
asset are therefore reached through the relations of another, such as two
charging stations through their common feeder. The host enters the lens at the
current resource of the asset that is the subject of the most facts and
services, and follows it in both directions. The catalog names the dimension
that holds the subject of a fact; a qualifier such as a preset is not a
subject. The lower resource identifier decides between equal resources.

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

## Reads without a lens

`manifest.lens` is absent when no lens can be cited:

- the asset belongs to the older publication hub, which serves no lens;
- the groups of the snapshot have no common lens, or only the equipment group
  is published;
- no current resource of the asset is the subject of a fact or a service;
- the cut lists the asset as ungraphed;
- the asset shares a resource identity with another asset, so the cut of the
  whole host leaves it out, or that cut cannot be read; all named assets are
  then read in one cut of their own;
- an asset of the host, named or not, published around that second read, so a
  relation that the lens follows may be gone;
- the host refuses the lens read, or answers for another cut, lens or entry.

The values are served all the same. An asset of a managed driver instance and
another hosted asset do not withhold each other: when they share a resource
identity, no cut holds both, and a snapshot read takes each of the two groups
from a cut of its own. The host held the revisions of both groups together: the
groups are read in turn until one of them has the same revisions before and
after the read of the other. One group can therefore publish all the time
without withholding the read. A lens result of another revision, asset or
selection is never cited: the report is refused or names no lens.

`PortalTargetReportV1` accounts for the Portal's own presentation entries. It
names no lens, because those entries are not graph content.

## Limits

The SemReg report record has no member for the cut identifier, the entry of the
lens or the reason why no lens is named. A consumer compares the report with a
lens by the snapshot identifier in `cut.members`. One report names one lens
result with one entry, so resources of an asset that no relation connects are
not all cited; the cells of a battery whose driver publishes no pack relation
are an example.
