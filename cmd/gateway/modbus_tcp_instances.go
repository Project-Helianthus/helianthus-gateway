package main

import (
	"encoding/json"
	"errors"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
)

// modbusTCPFamily is one value of the closed family table of the Modbus
// multi-endpoint runtime contract. The family is declared per endpoint and is
// the only qualification candidate; there is no detection across families.
type modbusTCPFamily string

const (
	modbusTCPFamilySunSpec           modbusTCPFamily = "sunspec"
	modbusTCPFamilyHuaweiSmartLogger modbusTCPFamily = "huawei.smartlogger"
	modbusTCPFamilyHuaweiEMMA        modbusTCPFamily = "huawei.emma"
	modbusTCPFamilyHuaweiSDongle     modbusTCPFamily = "huawei.sdongle"
)

// modbusTCPDefaultLabel is reserved for the unsuffixed driver ID. Together
// with the sunspec family it names the instance that configuration v1 maps to
// and that the single-endpoint surfaces keep addressing.
const modbusTCPDefaultLabel = "default"

// modbusTCPFamilySpec is one row of the closed family table. Every family
// reaches the driver, which alone decides whether an endpoint is admitted.
type modbusTCPFamilySpec struct {
	base runtimecontrol.DriverID
	// cycle is the family's default acquisition cycle when the entry gives
	// none. A family contract may raise the contract default, never widen a
	// bound.
	cycle time.Duration
}

var modbusTCPFamilyTable = map[modbusTCPFamily]modbusTCPFamilySpec{
	modbusTCPFamilySunSpec:           {base: managedSunSpecID, cycle: 15 * time.Second},
	modbusTCPFamilyHuaweiSmartLogger: {base: "modbus.huawei.smartlogger", cycle: 60 * time.Second},
	modbusTCPFamilyHuaweiEMMA:        {base: "modbus.huawei.emma", cycle: modbusTCPDefaultCycle},
	modbusTCPFamilyHuaweiSDongle:     {base: "modbus.huawei.sdongle", cycle: 60 * time.Second},
}

// modbusTCPDriverID derives an instance driver ID: the family base, then a dot
// and the label unless the label is the reserved default. Labels contain no
// dot and no family base is a dotted prefix of another, so the derivation is
// injective. No endpoint, host, port or device value enters an ID.
func modbusTCPDriverID(family modbusTCPFamily, label string) (runtimecontrol.DriverID, bool) {
	spec, ok := modbusTCPFamilyTable[family]
	if !ok || !validModbusTCPLabel(label) {
		return "", false
	}
	if label == modbusTCPDefaultLabel {
		return spec.base, true
	}
	return spec.base + runtimecontrol.DriverID("."+label), true
}

// modbusTCPConfigurationV2 reports whether the endpoints document selected
// configuration v2.
func modbusTCPConfigurationV2(cfg ebusgateway.ModbusTCPConfig) bool {
	return len(cfg.Endpoints) > 0
}

// modbusTCPV1SlotConfigured reports whether the instance addressed by the
// single-endpoint surfaces is configured: the enabled v1 endpoint, or the v2
// entry with family sunspec and label default.
func modbusTCPV1SlotConfigured(cfg ebusgateway.ModbusTCPConfig) bool {
	if !modbusTCPConfigurationV2(cfg) {
		return cfg.Enabled
	}
	for _, entry := range cfg.Endpoints {
		if modbusTCPFamily(entry.Family) == modbusTCPFamilySunSpec && entry.Label == modbusTCPDefaultLabel {
			return true
		}
	}
	return false
}

var errModbusTCPInstanceSet = errors.New("modbus TCP instance set refused")

// modbusTCPHostInstances derives the host records of the Modbus TCP endpoints
// in configuration order. Configuration v1 is the one record with the existing
// driver ID. Configuration v2 is revalidated as a whole: any invalid
// entry, or a duplicate label, endpoint or driver ID, refuses the complete set.
func modbusTCPHostInstances(cfg ebusgateway.ModbusTCPConfig) ([]gatewayHostInstance, error) {
	if !modbusTCPConfigurationV2(cfg) {
		if !cfg.Enabled {
			return nil, nil
		}
		record, err := modbusHostRecord(managedSunSpecID,
			modbusTCPTransportOperand{Endpoint: cfg.Endpoint, DialTimeout: cfg.DialTimeout},
			modbusTCPOptionOperand{Label: modbusTCPDefaultLabel, Family: modbusTCPFamilySunSpec})
		return []gatewayHostInstance{record}, err
	}
	if !cfg.Enabled || cfg.Endpoint != "" || cfg.DialTimeout != 0 || len(cfg.Endpoints) > maxModbusTCPEndpoints {
		return nil, errModbusTCPInstanceSet
	}
	records := make([]gatewayHostInstance, 0, len(cfg.Endpoints))
	labels := make(map[string]bool, len(cfg.Endpoints))
	endpoints := make(map[string]bool, len(cfg.Endpoints))
	ids := make(map[runtimecontrol.DriverID]bool, len(cfg.Endpoints))
	for _, entry := range cfg.Endpoints {
		family := modbusTCPFamily(entry.Family)
		id, ok := modbusTCPDriverID(family, entry.Label)
		normalized, endpointErr := normalizeModbusTCPEndpoint(entry.Endpoint)
		if !ok || endpointErr != nil || !validModbusTCPEntryBounds(family, entry) {
			return nil, errModbusTCPInstanceSet
		}
		if labels[entry.Label] || endpoints[normalized] || ids[id] {
			return nil, errModbusTCPInstanceSet
		}
		labels[entry.Label], endpoints[normalized], ids[id] = true, true, true
		pacing := modbusTCPPacingOperand(entry.Pacing)
		options := modbusTCPOptionOperand{Label: entry.Label, Family: family, Pacing: &pacing}
		for _, unit := range entry.Units {
			options.Units = append(options.Units, int(unit))
		}
		record, err := modbusHostRecord(id, modbusTCPTransportOperand{Endpoint: entry.Endpoint, DialTimeout: entry.DialTimeout}, options)
		if err != nil {
			return nil, err
		}
		records = append(records, record)
	}
	return records, nil
}

// validModbusTCPEntryBounds rechecks the resolved bounds of one entry so a
// programmatic configuration cannot bypass the document validation.
func validModbusTCPEntryBounds(family modbusTCPFamily, entry ebusgateway.ModbusTCPEndpointConfig) bool {
	if entry.DialTimeout < minModbusTCPDialTimeout || entry.DialTimeout > maxModbusTCPDialTimeout {
		return false
	}
	if !validModbusTCPUnits(family, entry.Units) {
		return false
	}
	return validModbusTCPPacing(entry.Pacing)
}

// The operands below are the driver's documented configuration objects.
// Durations are nanoseconds.
type modbusTCPTransportOperand struct {
	Endpoint    string        `json:"endpoint"`
	DialTimeout time.Duration `json:"dial_timeout"`
}

type modbusTCPOptionOperand struct {
	Label  string                  `json:"label"`
	Family modbusTCPFamily         `json:"family"`
	Units  []int                   `json:"units,omitempty"`
	Pacing *modbusTCPPacingOperand `json:"pacing,omitempty"`
}

type modbusTCPPacingOperand struct {
	Gap            time.Duration `json:"gap"`
	Settle         time.Duration `json:"settle"`
	Cycle          time.Duration `json:"cycle"`
	BackoffFloor   time.Duration `json:"backoff_floor"`
	BackoffCeiling time.Duration `json:"backoff_ceiling"`
}

func modbusHostRecord(id runtimecontrol.DriverID, transport, options any) (gatewayHostInstance, error) {
	rawTransport, err := json.Marshal(transport)
	if err != nil {
		return gatewayHostInstance{}, err
	}
	rawOptions, err := json.Marshal(options)
	if err != nil {
		return gatewayHostInstance{}, err
	}
	return gatewayHostInstance{
		Kind: managedHostKind(), Instance: string(id), Enabled: true,
		Transport: rawTransport, Options: rawOptions, statusID: id,
	}, nil
}
