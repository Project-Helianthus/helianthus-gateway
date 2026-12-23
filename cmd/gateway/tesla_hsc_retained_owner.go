package main

import (
	"context"
	"encoding/json"
)

// chargerCurrentRead is the typed charger read of the machine interface.
func (b *managedSidecarBindings) chargerCurrentRead(ctx context.Context, asset string) (json.RawMessage, bool) {
	return hostSemanticCurrentRead(b.hostTree, hostEVSEPack, b.now)(ctx, asset)
}
