## Heating and electrical-infrastructure values have samples in Prometheus

`/metrics` now carries samples of the `helianthus_thermal_*`,
`helianthus_infrastructure_*` and `helianthus_semantic_field_available`
families. The gateway assigns metric slots while it runs, from the
publications it serves, and stores them before a scrape shows them. A restart
keeps the slot of each resource. A value that a driver publishes only to the
driver host is not part of this read yet.
