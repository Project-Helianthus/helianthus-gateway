## Wall Connector graph offline acceptance

Added composed gateway coverage for Wall Connector resource identities, containment, availability
and catalog planes. The tests compare GraphQL, semantic MCP and Portal reads at a shared cut,
verify the acquired current of two independently configured chargers and check that withdrawing
one leaves the other's reading intact. Gateway projection reports cite the acquired resources at
the matching lens and snapshot revision. The offline matrix records all six checks.
