package main

import (
	"encoding/json"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
)

const modbusRegistryDriverKind = "modbusreg"

type modbusHostTCPTransport struct {
	Endpoint    string        `json:"endpoint"`
	DialTimeout time.Duration `json:"dial_timeout"`
}

type modbusHostTCPOptions struct {
	Label  string               `json:"label"`
	Family modbusTCPFamily      `json:"family"`
	Units  []int                `json:"units,omitempty"`
	Pacing *modbusHostTCPPacing `json:"pacing,omitempty"`
}

type modbusHostTCPPacing struct {
	Gap            time.Duration `json:"gap"`
	Settle         time.Duration `json:"settle"`
	Cycle          time.Duration `json:"cycle"`
	BackoffFloor   time.Duration `json:"backoff_floor"`
	BackoffCeiling time.Duration `json:"backoff_ceiling"`
}

// modbusTCPHostInstances converts the resolved gateway options to Modbus
// Registry's host envelope. The handoff leaves validation of the endpoint set
// and preservation of the historical single-endpoint slot to the existing resolver.
func modbusTCPHostInstances(cfg ebusgateway.ModbusTCPConfig) ([]gatewayHostInstance, error) {
	instances, err := modbusTCPInstancesFor(cfg)
	if err != nil {
		return nil, err
	}
	var configured []gatewayHostInstance
	for _, instance := range instances {
		if !instance.enabled {
			continue
		}
		record, err := modbusTCPHostInstance(instance)
		if err != nil {
			return nil, err
		}
		configured = append(configured, record)
	}
	return configured, nil
}

func modbusTCPHostInstance(instance modbusTCPInstance) (gatewayHostInstance, error) {
	transport, err := json.Marshal(modbusHostTCPTransport{
		Endpoint: instance.config.Endpoint, DialTimeout: instance.config.DialTimeout,
	})
	if err != nil {
		return gatewayHostInstance{}, err
	}
	options := modbusHostTCPOptions{Label: instance.label, Family: instance.family}
	for _, unit := range instance.units {
		options.Units = append(options.Units, int(unit))
	}
	if instance.pacing != nil {
		pacing := modbusHostTCPPacing(*instance.pacing)
		options.Pacing = &pacing
	}
	raw, err := json.Marshal(options)
	if err != nil {
		return gatewayHostInstance{}, err
	}
	return gatewayHostInstance{
		Kind: modbusRegistryDriverKind, Instance: string(instance.driverID), Enabled: instance.enabled,
		Transport: transport, Options: raw,
	}, nil
}
