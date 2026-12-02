package main

import (
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
)

func TestModbusHostConfigurationPreservesSingleEndpoint(t *testing.T) {
	endpointFile := writeProtectedEndpointFile(t, h08EndpointA, 0o600)
	cfg, inputs := h08ParseFlags(t, "-modbus-tcp-enabled=true", "-modbus-tcp-endpoint-file", endpointFile, "-modbus-tcp-dial-timeout", "5s")
	if err := h08Resolve(cfg, inputs); err != nil {
		t.Fatal(err)
	}
	records, err := modbusTCPHostInstances(cfg.ModbusTCPConfig)
	if err != nil || len(records) != 1 {
		t.Fatalf("got %d records with error %v", len(records), err)
	}
	record := records[0]
	if record.Kind != "modbusreg" || record.Instance != "modbus.sunspec" || !record.Enabled {
		t.Fatalf("unexpected host identity: kind=%q instance=%q enabled=%v", record.Kind, record.Instance, record.Enabled)
	}
	var transport modbusHostTCPTransport
	if err := json.Unmarshal(record.Transport, &transport); err != nil {
		t.Fatal(err)
	}
	if transport.Endpoint != h08EndpointA || transport.DialTimeout != 5*time.Second {
		t.Fatal("single-endpoint transport changed")
	}
	if string(record.Options) != `{"label":"default","family":"sunspec"}` {
		t.Fatalf("unexpected single-endpoint options %s", record.Options)
	}
	if disabled, err := modbusTCPHostInstances(ebusgateway.ModbusTCPConfig{}); err != nil || len(disabled) != 0 {
		t.Fatalf("disabled configuration returned %d records with error %v", len(disabled), err)
	}
}

func TestModbusHostConfigurationPreservesEndpointOrderUnitsAndPacing(t *testing.T) {
	sun := h08Entry("default", "sunspec", h08EndpointA)
	sun["pacing"] = map[string]int{"gap_ms": 200, "settle_ms": 1000, "cycle_s": 15, "backoff_floor_s": 5, "backoff_ceiling_s": 300}
	logger := h08Entry("site-a", "huawei.smartlogger", "tcp://logger.example.invalid:502")
	logger["units"] = []int{2, 1}
	logger["dial_timeout"] = "750ms"
	path := h08WriteDocument(t, h08Encode(t, h08Document(sun, logger)), 0o600)
	cfg, inputs := h08ParseFlags(t, "-modbus-tcp-endpoints-file", path)
	if err := h08Resolve(cfg, inputs); err != nil {
		t.Fatal(err)
	}
	records, err := modbusTCPHostInstances(cfg.ModbusTCPConfig)
	if err != nil || len(records) != 2 {
		t.Fatalf("got %d records with error %v", len(records), err)
	}
	if records[0].Instance != "modbus.sunspec" || records[1].Instance != "modbus.huawei.smartlogger.site-a" {
		t.Fatal("configured order or instance identity changed")
	}
	var transport modbusHostTCPTransport
	if err := json.Unmarshal(records[1].Transport, &transport); err != nil {
		t.Fatal(err)
	}
	entry := cfg.ModbusTCPConfig.Endpoints[1]
	if transport.Endpoint != entry.Endpoint || transport.DialTimeout != entry.DialTimeout {
		t.Fatal("configured endpoint transport changed")
	}
	var options modbusHostTCPOptions
	if err := json.Unmarshal(records[1].Options, &options); err != nil {
		t.Fatal(err)
	}
	if options.Label != entry.Label || options.Family != modbusTCPFamilyHuaweiSmartLogger ||
		!reflect.DeepEqual(options.Units, []int{2, 1}) || options.Pacing == nil ||
		*options.Pacing != modbusHostTCPPacing(entry.Pacing) {
		t.Fatalf("configured unit order or request pacing changed: %+v", options)
	}
	var sunOptions modbusHostTCPOptions
	if err := json.Unmarshal(records[0].Options, &sunOptions); err != nil {
		t.Fatal(err)
	}
	wantPacing := modbusHostTCPPacing{Gap: 200 * time.Millisecond, Settle: time.Second, Cycle: 15 * time.Second, BackoffFloor: 5 * time.Second, BackoffCeiling: 300 * time.Second}
	if sunOptions.Pacing == nil || *sunOptions.Pacing != wantPacing {
		t.Fatalf("explicit pacing changed: %+v", sunOptions.Pacing)
	}
	cfg.ModbusTCPConfig.Endpoints[1].Endpoint = cfg.ModbusTCPConfig.Endpoints[0].Endpoint
	if duplicate, err := modbusTCPHostInstances(cfg.ModbusTCPConfig); !errors.Is(err, errModbusTCPInstanceSet) || len(duplicate) != 0 {
		t.Fatalf("duplicate endpoint did not refuse the entire set: %d records, error %v", len(duplicate), err)
	}
}
