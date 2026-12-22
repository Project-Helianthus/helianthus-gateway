## Every bus observation caller uses the owning eBUS driver

The gateway no longer lends its eBUS bus to the driver: the explicit lender, its host connection and the bus view document that the host prepared for it are removed, and no production path or test selects them. The preflight setup without a driver factory chooses its startup source and creates no local bus collector.

One GraphQL request that selects both the typed bus fields (`bus_summary`, `bus_messages`, `bus_periodicity`, `bus_identification_evidence`) and the same members of the instance view now answers both from one observation, also when a new bus event arrives while the request runs. The next request sees the new data. The eBUS Registry requirement advances to the revision that captures these members together. Command line flags and add-on behaviour are unchanged.
