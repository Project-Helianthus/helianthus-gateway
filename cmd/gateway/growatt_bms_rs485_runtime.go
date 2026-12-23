package main

import (
	"context"
	"encoding/json"
	"errors"

	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
)

// The battery driver names this profile on its source. The native items of its
// losses carry this prefix.
const (
	hostBatteryProfile = "growatt.bms.rs485.1xsxxp.v2_02.readonly.v1"
	hostBatteryNative  = "native.growatt.bms.rs485.v202."
)

// batteryObservationAnswer is the part of the driver's observation that the
// storage read needs: whether the observation has a complete receipt.
type batteryObservationAnswer struct{ Qualified bool }

// observeBattery makes the battery instance read the battery once and publish
// the values. The driver does no periodic read, so a value is as old as the
// last observation.
func (b *managedSidecarBindings) observeBattery(ctx context.Context) error {
	var answer batteryObservationAnswer
	err := b.nativeRead(ctx, managedGrowattID, "observe-growatt-storage", struct{}{}, &answer)
	if err == nil && !answer.Qualified {
		err = errors.New("the battery observation is not qualified")
	}
	return err
}

// batteryCurrentRead is the typed storage read of the machine interface. A
// request for the battery instance reads the battery first; every other
// storage asset is read from the host cut alone.
func (b *managedSidecarBindings) batteryCurrentRead(ctx context.Context, asset string) (json.RawMessage, bool) {
	if semreg.AssetID(asset) == b.instanceAsset(managedGrowattID) {
		if err := b.observeBattery(ctx); err != nil {
			return nil, false
		}
	}
	return hostSemanticCurrentRead(b.hostTree, hostStoragePack, b.now)(ctx, asset)
}
