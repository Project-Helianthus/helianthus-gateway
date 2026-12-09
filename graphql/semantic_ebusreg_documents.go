package graphql

import (
	"context"
	"encoding/json"
	"fmt"
	"time"
)

type energyReadReferenceKey struct{}

// WithEnergyReadReference carries the instant shared by projections in a read.
func WithEnergyReadReference(ctx context.Context, reference time.Time) context.Context {
	return context.WithValue(ctx, energyReadReferenceKey{}, reference)
}

// EnergyReadReference returns the instant shared by projections in this request.
func EnergyReadReference(ctx context.Context) time.Time {
	if ctx == nil {
		return time.Time{}
	}
	reference, _ := ctx.Value(energyReadReferenceKey{}).(time.Time)
	return reference
}

func energyTotalsForRead(ctx context.Context, provider SemanticProvider) *EnergyTotals {
	if reference := EnergyReadReference(ctx); !reference.IsZero() {
		if timed, ok := provider.(interface{ energyTotalsAt(time.Time) *EnergyTotals }); ok {
			return timed.energyTotalsAt(reference)
		}
	}
	return provider.EnergyTotals()
}

func decodeRetained[T any](document []byte, fromCache bool, set, hydrate func(T)) error {
	var value T
	if err := json.Unmarshal(document, &value); err != nil {
		return err
	}
	if fromCache {
		hydrate(value)
	} else {
		set(value)
	}
	return nil
}

func decodePublication[T any](document []byte, publish func(T)) error {
	return decodeRetained(document, false, publish, nil)
}

// ApplyRetainedDocument decodes a driver plane into the existing provider.
func (provider *LiveSemanticProvider) ApplyRetainedDocument(plane string, fromCache bool, document []byte) error {
	switch plane {
	case "zones":
		return decodeRetained(document, fromCache, provider.SetZones, provider.SetZonesFromCache)
	case "dhw":
		return decodeRetained(document, fromCache, provider.SetDHW, provider.SetDHWFromCache)
	case "circuits":
		return decodeRetained(document, fromCache, provider.SetCircuits, provider.SetCircuitsFromCache)
	case "radio_devices":
		return decodeRetained(document, fromCache, provider.SetRadioDevices, provider.SetRadioDevicesFromCache)
	case "boiler_status":
		return decodeRetained(document, fromCache, provider.SetBoilerStatus, provider.SetBoilerStatusFromCache)
	case "system":
		status, err := decodeSystemDocument(document)
		if err != nil {
			return err
		}
		if fromCache {
			provider.SetSystemFromCache(status)
		} else {
			provider.SetSystem(status)
		}
		return nil
	case "solar":
		return decodeRetained(document, fromCache, provider.SetSolar, provider.SetSolarFromCache)
	case "cylinders":
		return decodeRetained(document, fromCache, provider.SetCylinders, provider.SetCylindersFromCache)
	case "function_module":
		return decodeRetained(document, fromCache, provider.SetFM5Interpretation, provider.SetFM5InterpretationFromCache)
	case "schedules":
		return decodePublication(document, provider.SetSchedules)
	case "adapter_hardware_info":
		return decodePublication(document, provider.SetAdapterHardwareInfo)
	case "regulator_capability":
		return decodePublication(document, provider.setRegulatorCapability)
	default:
		return fmt.Errorf("unknown retained plane %q", plane)
	}
}

type driverSystemDocument struct {
	SystemStatus
	State struct {
		SystemState
		OutdoorTemperatureDailyAverage *float64
	}
	Properties struct {
		SystemProperties
		FunctionModuleConfigurationCode *int
	}
	Config struct {
		SystemConfig
		DhwBivalenceBound *struct {
			ConfigBound
			ControllerAddress          byte
			ControllerRegistryIdentity json.RawMessage
		}
	}
}

func decodeSystemDocument(document []byte) (*SystemStatus, error) {
	var doc *driverSystemDocument
	if err := json.Unmarshal(document, &doc); err != nil {
		return nil, err
	}
	if doc == nil {
		return nil, nil
	}
	status := doc.SystemStatus
	status.State = doc.State.SystemState
	status.State.OutdoorTemperatureAvg24h = doc.State.OutdoorTemperatureDailyAverage
	status.Properties = doc.Properties.SystemProperties
	status.Properties.ModuleConfigurationVR71 = doc.Properties.FunctionModuleConfigurationCode
	status.Config = doc.Config.SystemConfig
	if bound := doc.Config.DhwBivalenceBound; bound != nil {
		status.Config.DhwBivalenceBound = &bound.ConfigBound
		status.Config.DhwBivalenceBound.ControllerAddress = bound.ControllerAddress
		if len(bound.ControllerRegistryIdentity) != 0 {
			if err := json.Unmarshal(bound.ControllerRegistryIdentity, &bound.ConfigBound.ControllerRegistryIdentity); err != nil {
				return nil, err
			}
		}
	}
	return &status, nil
}

// PublishDocument decodes a driver publication into the existing hub.
func (hub *BroadcastHub) PublishDocument(plane string, document []byte) error {
	switch plane {
	case "zone":
		return decodePublication(document, hub.PublishZoneUpdate)
	case "dhw":
		return decodePublication(document, hub.PublishDHWUpdate)
	case "energy":
		return decodePublication(document, hub.PublishEnergyUpdate)
	case "boiler_status":
		return decodePublication(document, hub.PublishBoilerStatusUpdate)
	case "radio_devices":
		return decodePublication(document, hub.PublishRadioDevicesUpdate)
	default:
		return fmt.Errorf("unknown publication plane %q", plane)
	}
}
