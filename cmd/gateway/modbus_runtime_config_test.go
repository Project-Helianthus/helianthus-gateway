package main

import (
	"flag"
	"strings"
	"testing"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
)

func TestBindFlagsModbusTCP(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	fs := flag.NewFlagSet("modbus", flag.ContinueOnError)
	bindFlags(fs, &cfg)
	if err := fs.Parse([]string{
		"-modbus-tcp-enabled",
		"-modbus-tcp-endpoint", "tcp://192.0.2.10:502",
		"-modbus-tcp-dial-timeout", "3s",
	}); err != nil {
		t.Fatalf("parse Modbus flags: %v", err)
	}
	if !cfg.ModbusTCPConfig.Enabled || cfg.ModbusTCPConfig.Endpoint != "tcp://192.0.2.10:502" || cfg.ModbusTCPConfig.DialTimeout != 3*time.Second {
		t.Fatalf("Modbus config = %+v", cfg.ModbusTCPConfig)
	}
}

func TestBindFlagsGrowattBMSRS485KeepsAssetAndConnection(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	fs := flag.NewFlagSet("growatt-bms", flag.ContinueOnError)
	bindFlags(fs, &cfg)
	if err := fs.Parse([]string{
		"-growatt-bms-rs485-enabled",
		"-growatt-bms-rs485-asset-id", "asset:growatt-bms-a",
		"-growatt-bms-rs485-unit-id", "7",
		"-growatt-bms-rs485-serial-path", "/dev/fixture",
		"-growatt-bms-rs485-baud", "9600",
		"-growatt-bms-rs485-parity", "even",
		"-growatt-bms-rs485-stop-bits", "1",
		"-growatt-bms-rs485-response-timeout", "1s",
		"-growatt-bms-rs485-max-response-delay", "100ms",
		"-growatt-bms-rs485-max-quiescence", "200ms",
	}); err != nil {
		t.Fatal(err)
	}
	config := cfg.ModbusTCPConfig.GrowattBMSRS485
	if !config.Enabled || config.AssetID != "asset:growatt-bms-a" || config.UnitID != 7 || config.Baud != 9600 || config.Parity != "even" || config.StopBits != 1 {
		t.Fatalf("Growatt BMS config = %+v", config)
	}
}

// The options without an effect are not declared, under no other name either.
func TestBindFlagsGrowattBMSRS485OmitsOptionsWithoutEffect(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	fs := flag.NewFlagSet("removed", flag.ContinueOnError)
	bindFlags(fs, &cfg)
	for _, option := range []string{"source-id", "source-epoch", "driver-generation"} {
		if fs.Lookup("growatt-bms-rs485-"+option) != nil {
			t.Errorf("battery option %s is still declared", option)
		}
	}
	fs.VisitAll(func(declared *flag.Flag) {
		if strings.HasSuffix(declared.Name, "-raw-read-enabled") {
			t.Errorf("the Portal raw read option is still declared as %s", declared.Name)
		}
	})
}

func TestDefaultConfigLeavesModbusDisabled(t *testing.T) {
	config := ebusgateway.DefaultConfig().ModbusTCPConfig
	if config.Enabled || config.Endpoint != "" {
		t.Fatalf("default Modbus config is active: %+v", config)
	}
}
