package main

import (
	"context"
	"encoding/json"
)

// The battery driver names this profile on its source. The native items of its
// losses carry this prefix.
const (
	hostBatteryProfile = "growatt.bms.rs485.1xsxxp.v2_02.readonly.v1"
	hostBatteryNative  = "native.growatt.bms.rs485.v202."
)

// batteryCurrentRead is the typed storage read of the machine interface. It
// answers from the host cut alone: the battery driver reads the battery by
// itself.
func (b *managedSidecarBindings) batteryCurrentRead(ctx context.Context, asset string) (json.RawMessage, bool) {
	return hostSemanticCurrentRead(b.hostTree, hostStoragePack, b.now)(ctx, asset)
}
