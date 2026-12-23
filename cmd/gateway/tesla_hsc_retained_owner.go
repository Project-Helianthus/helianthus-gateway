package main

import (
	"context"
	"encoding/json"
)

// chargerCurrentRead is the typed charger read. The host assigns the asset of
// the charger instance and the driver takes no asset operand, so the configured
// charger asset names that instance here.
func (b *managedSidecarBindings) chargerCurrentRead(ctx context.Context, asset string) (json.RawMessage, bool) {
	if b != nil && b.sidecars != nil {
		for _, record := range b.sidecars.hostInstances {
			if record.statusID == managedChargerID && record.asset != "" && record.asset == asset {
				asset = string(managedInstanceAsset(managedChargerID))
				break
			}
		}
	}
	return hostSemanticCurrentRead(b.hostTree, hostEVSEPack, b.now)(ctx, asset)
}
