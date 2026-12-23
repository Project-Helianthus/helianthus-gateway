## Configured asset identifiers name the battery and the charger again

The asset named by `-growatt-bms-rs485-asset-id` and by `-tesla-gen3-hsc-asset-id` is the asset under which the registry host publishes the battery and the charger. Their resources, the typed reads, the Portal panels, the semantic reads and every `-m2m-graphql-allowed-assets` list use that identifier. An instance without a configured identifier keeps the one the host derives.

On an installation that ran with the derived identifier for the battery or the charger, a client, allow-list or Portal reference that holds `asset:instance:…` for one of them must name the configured identifier: the derived one is no longer published or accepted, and a stored publication under it is not restored.

An identifier that the registry host does not accept refuses only the instance that names it, which is reported as `CONFIG_INVALID`; the other instances start.
