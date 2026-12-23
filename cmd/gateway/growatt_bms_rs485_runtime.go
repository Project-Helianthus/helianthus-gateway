package main

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	modbus "github.com/Project-Helianthus/helianthus-modbus"
	"github.com/Project-Helianthus/helianthus-modbusreg/growatt"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
)

// The battery driver names this profile on its source. The native items of its
// losses carry this prefix.
const (
	hostBatteryProfile = "growatt.bms.rs485.1xsxxp.v2_02.readonly.v1"
	hostBatteryNative  = "native.growatt.bms.rs485.v202."
)

// batteryObservationAnswer is the part of the driver's observation from which
// the typed status is decoded again.
type batteryObservationAnswer struct {
	Status struct{ Revision growatt.BMSRevisionTuple }
	Slices []growatt.BMSReadOnlySlice
	UnitID byte
	// Qualified is false for an observation without a complete receipt.
	Qualified bool
	Receipt   struct{ Wall time.Time }
}

// observeBattery makes the battery instance read the battery once and publish
// the values. The driver does no periodic read, so a value is as old as the
// last observation.
func (b *managedSidecarBindings) observeBattery(ctx context.Context) (batteryObservationAnswer, error) {
	var answer batteryObservationAnswer
	err := b.nativeRead(ctx, managedGrowattID, "observe-growatt-storage", struct{}{}, &answer)
	if err == nil && !answer.Qualified {
		err = errors.New("the battery observation is not qualified")
	}
	return answer, err
}

func (p hostModbusMCPProvider) GrowattBMSRS485V202(ctx context.Context) (mcp.GrowattBMSRS485V202Observation, error) {
	answer, err := p.bindings.observeBattery(ctx)
	if err != nil {
		return mcp.GrowattBMSRS485V202Observation{}, err
	}
	status, err := growatt.DecodeGrowattBMSTypedReadOnlyStatus(growatt.BMSReadOnlyInput{
		UnitID: answer.UnitID, Function: modbus.FunctionReadHoldingRegisters, Revision: answer.Status.Revision, Slices: answer.Slices,
	})
	if err != nil {
		return mcp.GrowattBMSRS485V202Observation{}, err
	}
	return mcp.GrowattBMSRS485V202Observation{Status: status, ReceiptWall: answer.Receipt.Wall}, nil
}

// GrowattStorageSemanticCurrent reads the battery and returns the publication
// of that observation.
func (p hostModbusMCPProvider) GrowattStorageSemanticCurrent(ctx context.Context) (any, error) {
	if _, err := p.bindings.observeBattery(ctx); err != nil {
		return nil, err
	}
	return p.current(ctx, hostStoragePack, managedGrowattID)
}

// batteryCurrentRead is the typed storage read of the machine interface. A
// request for the battery instance reads the battery first; every other
// storage asset is read from the host cut alone.
func (b *managedSidecarBindings) batteryCurrentRead(ctx context.Context, asset string) (json.RawMessage, bool) {
	if semreg.AssetID(asset) == managedInstanceAsset(managedGrowattID) {
		if _, err := b.observeBattery(ctx); err != nil {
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
