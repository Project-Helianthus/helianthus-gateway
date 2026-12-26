# Transitional hardware acceptance catalog

Refs [gateway #1345](https://github.com/Project-Helianthus/helianthus-gateway/issues/1345).
This publication supplies offline inventory and result validation. It changes no
active gate and reports no candidate, physical result, release closure or authority
to access equipment. Nothing is stable before Helianthus 1.0.

The v1-format artifacts (catalog version 4) are [catalog v1](hardware-acceptance-catalog-v1.json)
and [result schema v1](hardware-acceptance-result-v1.schema.json). The
[standard-library reader](../../internal/acceptancecatalog/catalog.go) accepts
only a version/signature pair in a separately trusted ledger. Consumers must
validate the catalog and schema before using the catalog-aware result validator;
JSON Schema alone checks shape, not inventory equality or authenticity.

## Source and transition

The [current handoff](consolidated-candidate-handoff.md) has 65 result rows:
64 current gates and one historical prior RTU applicability row. Its original
52 gates have gained twelve Huawei family rows. Five current gates are ranges:
T01–T04, T05–T08, T09–T24, T25–T88 and PX01–PX12. Their case lists are explicit.
The other 59 gates each require their own row record. Historical RTU evidence is
retained as a non-gate; it cannot substitute for a candidate result or a triggered
offline RTU gate. Rows remain bound to their owning native contracts; this
catalog defines no protocol interpretation or semantic admission.

The [v2 matrix](../../matrix/M7-adaptermux-conformance-matrix.md),
[cell map](../../matrix/M7-adaptermux-conformance-cell-map.md) and
[policy](transport-gate-policy-v2.md) define the `adaptermux-v2` form.
It has 173 cells: seven transports × 24 invariants, plus five compatibility
cells. AD11, P03, P04 and P05 are retired in that form. The catalog includes every old
T01–T88 transition mapping, its disposition, reason code, keeper cells and
expected-failure disposition; the mapping names T13–T16 as former proxy baselines
of AD10, which no session runs, and ENH-AD10 uses EBUSD-ES01. UART and PX cells have no T predecessor.
The `adaptermux-v2` form replaces the five range and twelve AD summary gates
with 173 cells, retaining the other handoff gates except P03, P04 and P05
(217 gates in total). That form is the active form. The `full88` form stays
in the catalog as published history. The reader refuses a report of another form.

The cells of the `adaptermux-v2` form are run by
[`cmd/matrix-runner`](https://github.com/Project-Helianthus/helianthus-ebusgo/blob/main/cmd/matrix-runner/README.md)
of `helianthus-ebusgo` and judged by its smoke command
[`scripts/adaptermux_v2_smoke.py`](https://github.com/Project-Helianthus/helianthus-ebusgo/blob/main/scripts/adaptermux_v2_smoke.py).
Its categories follow the runner's inventory version 3, which executes `AD05`,
`AD08` and `AD12` on `ENS` and `ENH`.

Full88 expected failures are classified separately in `full88_expected_failures`.
Its four FULL88-XF categories enumerate that form's 40 default cases and exact
expectation reasons. An `xfail` record must supply the matching category and
reason; custom runner overrides require a separately reviewed catalog update.
These records are structurally valid but leave acceptance incomplete. Planned
and infrastructure-blocked categories remain restricted to the v2 form.

Category membership and exact reasons are machine readable. BI-02 precedes
PL-01, then PL-02, then PL-04. The `adaptermux-v2` inventory has
39 executable, 62 planned and 72 UART infrastructure-blocked cells. BI-01
applies only to executable cells and does not contain the FIFO-order cells,
which are PL-04. XF-01 names TCP-CX01, but PL-01 currently takes precedence;
UDP-CX01 has no expected-failure allowance. Planned is valid only in PL-01,
PL-02 or PL-04, never as generic missing evidence. Allowed non-pass categories
are not passing physical acceptance. Fail, timeout, not-run, omitted-checks and
xpass remain visible and prevent completion.

## Result identity and evidence

A report names its catalog version, form, opaque M44 candidate association,
session and target. The caller supplies the expected current identity from its
private verification process. Every gate/case pair occurs exactly once, with
no extras, and carries that same identity, its own unique record ID, scope,
procedure, expected and actual observation, public-safe evidence reference,
omissions, evidence grade, qualification and admission. Range summaries never
replace individual cases. Each case also has a unique review ID, bound to its
candidate, session, target, gate, case and record ID, marked current and
independently reviewed. A single family review cannot stand in for row reviews.
Every record must explicitly declare `omissions` as a non-null string; an empty
string declares no omissions. The report reader rejects missing or null declarations.

These are opaque public-safe associations, not source coordinates, contributor
identities or an authentication mechanism. The caller verifies actual review
independence, freshness, provenance, M44 equality and evidence authenticity;
non-empty strings do not prove them. Do not publish private captures, serials,
network coordinates, capture times or source revisions. Native raw evidence is
preserved separately under its owning retention rules. Missing, stale or
contradictory evidence withholds admission while bounded per-field last-known-good
state retains its lineage; catalog validation changes no runtime state.

Evidence is Proven / Hypothesis / Unknown, separately from qualification,
freshness and admission. `pass` requires Proven and no omissions; it does not
qualify a family or grant control. `synthetic` reports may exercise the shape and
validator but always return incomplete, including when a synthetic outcome is
`pass`. Only a complete set of current independently reviewed live pass records
can return complete; that is a bounded offline consistency verdict, not hardware
authentication. This catalog supplies no live report or candidate revision.

## Version history signature ledger

Canonical identity is compact `encoding/json.Marshal` of `Catalog`: struct
field order, map keys sorted by encoding/json, array order significant, UTF-8,
no trailing newline. Signature is SHA-256 encoded as standard base64. It covers
the version, both complete inventories, mappings, category rules, vocabulary and
the companion schema signature. Schema identity is compact encoding/json of its
parsed object (sorted object keys). These are content signatures, not source
revision identifiers. Whitespace in either input is immaterial.

| Version | Canonical catalog signature (SHA-256 base64) |
|---|---|
| 1 | dgQZfJpvcTWqfdroLGAAKl8T+/Th28VeKtZKOyPC/70= |
| 2 | wRyjMhSFWd3AJtm3OPlrL1TgZavYzPatH+u9D1eBIcU= |
| 3 | sZqH2XdQaX+rFACbTkYv6onReT1u32uPWzAE4qm33sw= |
| 4 | P2DPEjxAg8oV7C2R73FenbTrDI7C3V1N5X6GbND2WKg= |

Version 3 renames the report key `catalogue_version` to the catalog spelling
`catalog_version` and changes nothing else; the reader refuses the earlier key.
Version 4 makes `adaptermux-v2` the active form, retires P03 to P05 in that form, adds PL-04, narrows BI-01 to the executable cells (the `ENS` and `ENH` AD05, AD08 and AD12 cells among them), and the reader refuses a report of another form.
A report of an earlier version is read with a build of that version.

Any added, removed or renamed gate/case, changed transition, category, result
vocabulary or schema is edited in place while no release contains the version,
and its ledger entry follows the catalog. From the first release that contains
it, any such change requires a new catalog version and a new ledger entry; retain
earlier entries unchanged and do not replace a signature to admit drift.
Consumers reject unknown versions. Tests compare the
ledger with canonical identity and independently compare the handoff and matrix
inventories. If an owning handoff row changes, regenerate and review the owned
catalog files; never patch the handoff to make this check pass.

Add-on consumption and removal of its local lists are a separate future change
under [add-on #273](https://github.com/Project-Helianthus/helianthus-ha-addon/issues/273).
The offline index builder, gate scripts, runner, dependency pins and workflows
are unchanged. Full committed-change CI/review and physical acceptance remain
unverified by this publication. Existing eBUS envelopes, invoke safety and
MCP/GraphQL parity remain unchanged.
