# SunSpec To SemReg PV: Positive And Field-Isolated Negative Example

This example traces the existing read-only SunSpec path. It adds no simulator,
native read, semantic implementation, fallback, or live-device claim.

## One path, with native evidence retained

| Stage | Existing owner and immutable proof |
| --- | --- |
| Native acquisition and qualification | The registered [`helianthus-modbusreg` driver](https://github.com/Project-Helianthus/helianthus-modbusreg/blob/main/driver) performs bounded read-only acquisition, model decoding, capability selection and flavor qualification. It retains the observation, which its native method `read-profile-observation` returns. |
| SemReg publication | The driver publishes one `helianthus.pack.pv` snapshot through the [SemReg host](https://github.com/Project-Helianthus/helianthus-gateway/blob/main/cmd/gateway/drivers.go). Each candidate retains source/binding identity, native evidence, lifecycle times, freshness policy, quality and origin. |
| MCP | `semantic_v1_resources_list` names the resources of the instance asset. `semantic_v1_lens_get` returns the facts of one resource: `lens.energy_flow` holds the electrical values, `lens.equipment_composition` holds status and temperature. |
| M2M GraphQL | `SemanticPVCurrent` accepts only the fixed `PUBLIC_GRAPHQL_SEMANTIC_PV_V1` query and returns the same snapshot, evaluation, selections, and projection objects. The exact shape and field isolation are asserted by the [GraphQL test and golden](https://github.com/Project-Helianthus/helianthus-gateway/blob/main/m2mgraphql/semantic_pv_test.go#L15). |
| Portal | The Portal PV endpoint forwards the closed M2M GraphQL response; it does not decode registers or select semantic candidates. The [forwarding test](https://github.com/Project-Helianthus/helianthus-gateway/blob/main/portal/pv_modbus_red_test.go) proves the selected power and withheld-frequency result is unchanged. |
| Composed runtime proof | [`TestHostPhotovoltaicReachesEveryConsumer`](https://github.com/Project-Helianthus/helianthus-gateway/blob/main/cmd/gateway/portal_catalog_v1_test.go) opens the host over a loopback endpoint that serves a synthetic SunSpec chain, and verifies that the publication reaches the MCP lens read, the Portal catalog and the metrics scrape. [`TestM2MGraphQLServesTheHostPublication`](https://github.com/Project-Helianthus/helianthus-gateway/blob/main/cmd/gateway/m2m_graphql_runtime_red_test.go) covers the M2M GraphQL runtime. |

The consumer fixtures prove the public surfaces preserve the four-object
contract. The consumers do not reimplement the publication rules.

## Positive example

[`TestHostKeepsThePublishedPhotovoltaicValues`](https://github.com/Project-Helianthus/helianthus-gateway/blob/main/cmd/gateway/modbus_managed_driver_test.go)
serves an active-power value of **1234.5 W** and a frequency of **50 Hz** in a
synthetic SunSpec chain. It proves that active power:

- becomes exactly one `pv.ac.aggregate_active_power` quantity in watts;
- is `qualified` and `promoted`, with validity `good`; and
- is `available` and `fresh` under its published freshness policy.

The same test checks ten more values, each with its unit, quality and
freshness policy.

## Negative example: one withheld field

[`TestSemanticPVCurrentUsesOneEvaluatedProjection`](https://github.com/Project-Helianthus/helianthus-gateway/blob/main/m2mgraphql/semantic_pv_test.go)
serves a projection with a selected active power of **4321.5 W** and a retained
frequency that is not selected. The M2M surface keeps the power and does not
present the retained frequency as available. This is a consumer fixture. It
does not prove how the driver treats an invalid native frequency.

Run the focused evidence:

```bash
GOWORK=off go test -race ./cmd/gateway ./m2mgraphql ./portal \
  -run 'TestHostPhotovoltaic|TestHostKeepsThePublished|TestM2MGraphQLServesTheHostPublication|TestSemanticPVCurrentUsesOneEvaluatedProjection|TestPortalPVForwardsClosedM2MEnvelope' \
  -count=1
```

This is offline deterministic evidence. It does not establish a packaged add-on
revision, installed consumer, SunSpec certification, exact-device support, or
physical validation.
