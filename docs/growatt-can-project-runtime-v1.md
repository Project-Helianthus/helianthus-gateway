# Growatt PCS and LINK host configuration

The gateway accepts explicit PCS and LINK selections through two independent,
disabled-by-default families. The host registers those selections and V1.04
with the CAN driver.
Each enabled family requires a different CAN interface. A shared interface
refuses every enabled family configured to use it. Active fields on a disabled
family are refused for that family alone. The gateway keeps refused instances
out of the host, and runtime control reports their start attempts as
`CONFIG_INVALID` without retrying them. Valid instances on distinct interfaces
start independently.

The native owners define interpretation:

- [PCS: Profile selection; Data validity and consumer obligations](https://github.com/Project-Helianthus/helianthus-docs-canbus/blob/main/protocols/growatt/growatt-low-voltage-bms-can-pcs-protocol-v1.md).
- [LINK: Identify the peer before interpreting version-dependent fields; Transport, addressing and data validity](https://github.com/Project-Helianthus/helianthus-docs-canbus/blob/main/protocols/growatt/growatt-low-voltage-bms-can-link-protocol-v1.md).

Selection comes from operator assertions. Identifiers, identity traffic, arrival
order and plausible values do not select a profile, revision, topology or
controller mode. Endpoint, group and member ambiguity remains explicit. Proven
and Hypothesis are candidate protocol grades; Unknown meanings remain raw.
`physical_qualified=false` throughout. Nothing is stable before 1.0.

## Gateway flags

Every flag below starts with `-growatt-bms-pcs-can-` or
`-growatt-bms-link-can-`. Defaults are false, empty strings and zero duration.
Setting active fields while the family is disabled is refused. There is no
implicit stale-age, source profile, route or association default.

| Suffix (both families) | Required value when enabled |
| --- | --- |
| `enabled` | `true` to enable only this family |
| `interface` | Explicit interface name, unique across enabled CAN families |
| `stale-after` | Positive Go duration, such as `2s` |
| `project-code` | Exact-case project code; LINK uses this only for explicit `use_default` entries |
| `release` | Explicit four-digit release; LINK uses this only for explicit `use_default` entries |
| `native-profile` | `standard`, `extended19` or `parallel`; for LINK this is the peer's PCS profile |
| `scope` | `local` or `aggregate`; LINK requires `local` |
| `bank` | `ordinary` for standard/extended19, `parallel` for parallel |
| `context` | One strict JSON array described below |

PCS additionally accepts `-growatt-bms-pcs-can-native-contract=legacy19` or
`release11` when its native selection needs explicit disambiguation. Unsupported,
unknown, missing or wrong-case profile/release selections are refused.

LINK requires `-growatt-bms-link-can-source-selectors`. The value is one ordered
JSON array with 1 through 32 entries. Each entry has exactly one of these forms:

```json
[{"source":1,"project_code":"QAAA","release":"0011","contract":"release11"}]
```

```json
[{"source":1,"use_default":true,"contract":"release11"}]
```

Contracts are exactly `legacy19` or `release11`. `source` is a unique integer
from 1 through 254, excluding 244 and 245; 255 is also excluded. These are
conservative software admission bounds, not hardware-address claims. Explicit
and default keys cannot mix. A default entry requires the family project/release;
explicit entries can use heterogeneous project/release/contract combinations.
An omitted source never inherits a default. Duplicate keys, duplicate sources,
unknown keys, noninteger sources, nulls, malformed or trailing JSON are refused.
The selector input is bounded to 16 KiB.

### Explicit route and association context

Both `-growatt-bms-pcs-can-context` and `-growatt-bms-link-can-context` accept
one JSON array bounded to 128 KiB. PCS requires exactly one entry. LINK requires
one entry per selector in the same order, with the same `source`. Every key in
the following synthetic LINK example is required, including explicit false validity
and zero values. Keys are case sensitive; unknown, duplicate, null, incorrectly
typed or omitted keys are rejected at every depth, as is trailing JSON.

```json
[
  {
    "source":1,
    "interface_index":7,
    "destination":244,
    "endpoint":"01",
    "group":"1",
    "slot":"1",
    "epoch":1,
    "serial_slot":1,
    "serial_slot_valid":true,
    "native_slot":1,
    "native_group":1,
    "slot_valid":true,
    "group_valid":true,
    "publisher_resolved":true,
    "measurement_valid":true,
    "temperature_valid":true,
    "topology_associated":true,
    "field_age":"0s",
    "cells":{
      "count":8,
      "count_valid":true,
      "gates":[
        {"configured":true,"valid":true,"status":"","age":"0s"},
        {"configured":true,"valid":true,"status":"","age":"0s"},
        {"configured":true,"valid":true,"status":"","age":"0s"},
        {"configured":true,"valid":true,"status":"","age":"0s"}
      ]
    },
    "sensors":{
      "count":4,
      "count_valid":true,
      "gates":[
        {"configured":true,"valid":true,"status":"","age":"0s"},
        {"configured":true,"valid":true,"status":"","age":"0s"},
        {"configured":true,"valid":true,"status":"","age":"0s"},
        {"configured":true,"valid":true,"status":"","age":"0s"}
      ]
    }
  }
]
```

`interface_index` is a positive explicit OS identity assertion. The receiver
must match both the supplied interface name and index. No interface lookup is
performed by flag parsing or admission. `source`, `destination`, `serial_slot`,
`native_slot` and `native_group` are integer bytes; native admission still
controls their meaning and validity. LINK destination must be 244 or 245.
PCS route inputs are explicit even for standard/parallel; extended PCS receives
an explicit selected route. Direction is fixed by the selected family:
PCS BMS-to-PCS and LINK module-to-coordinator.

PCS uses the endpoint `coordinator`, `participant` or `gateway`. A LINK
endpoint is the entry's own source as two uppercase hexadecimal digits. For
example, sources 1 and 2 use endpoints `01` and `02`. Each entry supplies its
own group and slot. Use a string from `0` through `7` for group and from `0`
through `255` for slot. Use an empty string when a group or slot is absent.
Slot, group and serial-slot validity are independent assertions. The epoch
must be positive.

LINK entries share their interface name and index, peer profile, direction,
scope, bank, coordinator destination and epoch. Each entry keeps its own
source, endpoint, group, slot, project, release, contract and association
assertions. Admission rejects a mismatch in a shared field or an endpoint
that differs from its entry's source before opening an interface.

The four `gates` correspond to the native four-word measurement input; they do
not assert complete vector coverage. Cell counts have software bounds 0..16 and
sensor counts 0..8; a valid count must be positive. Zero with `count_valid=false`
remains an explicit unknown count. Each gate has independent `configured`,
`valid`, `status` and nonnegative duration `age`. Status is empty or one of
`absent`, `invalid`, `unsupported`, `stale`, `conflict`. `field_age` is also a
required nonnegative duration. Ages describe assertions at composition time
and increase with elapsed monotonic time, including across receiver restarts;
new traffic does not renew them. A rejected field cannot erase a valid sibling.
Native requirements without supplied evidence, including member-dependent or
derived summary context, remain withheld by the native contract.

## Cached status and safety

Configured profiles have separate CAN driver instances in the SemReg host.
Read native observations through the host's driver namespace. Raw payload,
interface, route, sequence, field age and evidence remain native. Proven and
Hypothesis describe protocol interpretation. Physical qualification requires
separate evidence.

The startup confirmation flag has been removed. Configuration leaves the
controller mode to the operator. The driver owns documented commands, and
transmission on a field bus requires separate operator authorization. Offline
fixtures establish software behavior.

## Offline classifier

The existing classifier reads local text or stdin without opening a bus:

```sh
go run github.com/Project-Helianthus/helianthus-canbusreg/cmd/growatt-can-classify -input synthetic.txt -format json
go run github.com/Project-Helianthus/helianthus-canbusreg/cmd/growatt-can-classify -input - -format text < synthetic.txt
```

Use synthetic/public text. Classifier candidates do not populate runtime flags,
resolve missing selectors or qualify a physical interface. No live capture or
hardware procedure is required by this page.
