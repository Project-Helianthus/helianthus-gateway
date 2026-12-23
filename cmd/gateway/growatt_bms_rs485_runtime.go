package main

import (
	"context"
	"encoding/json"
	"errors"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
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
	if semreg.AssetID(asset) == managedInstanceAsset(managedGrowattID) {
		if err := b.observeBattery(ctx); err != nil {
			return nil, false
		}
	}
	return hostSemanticCurrentRead(b.hostTree, hostStoragePack, b.now)(ctx, asset)
}

// storageCurrentRead is the typed storage read of one configuration. The host
// assigns the asset of the battery instance and the driver takes no asset
// operand, so the configured battery asset names that instance here.
func (b *managedSidecarBindings) storageCurrentRead(config ebusgateway.Config) func(context.Context, string) (json.RawMessage, bool) {
	battery := config.ModbusTCPConfig.GrowattBMSRS485
	return func(ctx context.Context, asset string) (json.RawMessage, bool) {
		if battery.Enabled && battery.AssetID != "" && asset == battery.AssetID {
			asset = string(managedInstanceAsset(managedGrowattID))
		}
		return b.batteryCurrentRead(ctx, asset)
	}
}
