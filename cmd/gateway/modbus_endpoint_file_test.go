package main

import (
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
)

func writeProtectedEndpointFile(t *testing.T, content string, mode os.FileMode) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "modbus-endpoint")
	if err := os.WriteFile(path, []byte(content), mode); err != nil {
		t.Fatalf("write endpoint file: %v", err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatalf("chmod endpoint file: %v", err)
	}
	return path
}

func TestBindFlagsKeepsModbusEndpointFileOutOfRuntimeConfig(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	fs := flag.NewFlagSet("modbus-endpoint-file", flag.ContinueOnError)
	inputs := bindFlags(fs, &cfg)
	path := "/run/helianthus/modbus-endpoint"
	if err := fs.Parse([]string{
		"-modbus-tcp-enabled=true",
		"-modbus-tcp-endpoint-file", path,
		"-modbus-tcp-dial-timeout", "3s",
	}); err != nil {
		t.Fatalf("parse flags: %v", err)
	}
	if inputs == nil || inputs.modbusEndpointFile != path {
		t.Fatalf("endpoint-file input = %+v", inputs)
	}
	if cfg.ModbusTCPConfig.Endpoint != "" {
		t.Fatalf("raw endpoint reached flag-populated runtime config: %q", cfg.ModbusTCPConfig.Endpoint)
	}
}

func TestResolveModbusEndpointFileLoadsProtectedBoundedValue(t *testing.T) {
	for _, mode := range []os.FileMode{0o400, 0o600} {
		t.Run(mode.String(), func(t *testing.T) {
			path := writeProtectedEndpointFile(t, "tcp://192.0.2.40:502", mode)
			cfg := ebusgateway.ModbusTCPConfig{Enabled: true, DialTimeout: 3 * time.Second}

			if err := resolveModbusEndpointFile(&cfg, path); err != nil {
				t.Fatalf("resolve endpoint file: %v", err)
			}
			if cfg.Endpoint != "tcp://192.0.2.40:502" {
				t.Fatalf("endpoint = %q", cfg.Endpoint)
			}
			if records, err := modbusTCPHostInstances(cfg); err != nil || len(records) != 1 {
				t.Fatalf("host records of the resolved config: %d, %v", len(records), err)
			}
		})
	}
}

// TestValidateTCPEndpointGrammar varies every part of the endpoint that the
// grammar reads.
func TestValidateTCPEndpointGrammar(t *testing.T) {
	for _, endpoint := range []string{"tcp://192.0.2.40:502", "tcp://[2001:db8::40]:502", "tcp://endpoint.example.invalid:502"} {
		if err := ValidateTCPEndpoint(endpoint); err != nil {
			t.Errorf("%s: %v", endpoint, err)
		}
	}
	for part, endpoint := range map[string]string{
		"syntax": "tcp://192.0.2.40:502\n", "scheme": "udp://192.0.2.40:502", "host": "tcp://", "port": "tcp://192.0.2.40", "user": "tcp://user@192.0.2.40:502",
		"path": "tcp://192.0.2.40:502/", "query": "tcp://192.0.2.40:502?unit=1", "fragment": "tcp://192.0.2.40:502#unit",
	} {
		if err := ValidateTCPEndpoint(endpoint); err == nil || strings.Contains(err.Error(), "192.0.2.40") {
			t.Errorf("%s: %q gave %v", part, endpoint, err)
		}
	}
}

func TestResolveModbusEndpointFileRejectsInlineConflictWithoutEchoingEndpoint(t *testing.T) {
	secretEndpoint := "tcp://sensitive.internal:502"
	path := writeProtectedEndpointFile(t, secretEndpoint, 0o600)
	cfg := ebusgateway.ModbusTCPConfig{
		Enabled:     true,
		Endpoint:    "tcp://other.internal:502",
		DialTimeout: time.Second,
	}

	err := resolveModbusEndpointFile(&cfg, path)
	if err == nil {
		t.Fatal("inline/file conflict was accepted")
	}
	if strings.Contains(err.Error(), secretEndpoint) || strings.Contains(err.Error(), cfg.Endpoint) {
		t.Fatalf("error leaked endpoint material: %v", err)
	}
}

func TestResolveModbusEndpointFileDisabledIsInertForAnyRetainedInputs(t *testing.T) {
	cfg := ebusgateway.ModbusTCPConfig{
		Endpoint:    "tcp://retained.invalid:502",
		DialTimeout: -time.Second,
	}

	if err := resolveModbusEndpointFile(&cfg, "/missing/retained-endpoint"); err != nil {
		t.Fatalf("disabled config inspected retained inputs: %v", err)
	}
	if !reflect.DeepEqual(cfg, ebusgateway.ModbusTCPConfig{}) {
		t.Fatalf("disabled config is not inert: %+v", cfg)
	}
}

func TestResolveModbusEndpointFileDisabledPreservesIndependentGrowattRTUConfig(t *testing.T) {
	growatt := ebusgateway.GrowattBMSRS485Config{Enabled: true, SourceID: "growatt-bms-a", SourceEpoch: "epoch-1", DriverGeneration: 1}
	cfg := ebusgateway.ModbusTCPConfig{
		Endpoint: "tcp://retained.invalid:502", DialTimeout: -time.Second, GrowattBMSRS485: growatt,
	}
	if err := resolveModbusEndpointFile(&cfg, "/missing/retained-endpoint"); err != nil {
		t.Fatal(err)
	}
	if cfg.Enabled || cfg.Endpoint != "" || cfg.DialTimeout != 0 || cfg.GrowattBMSRS485 != growatt {
		t.Fatalf("disabled config = %+v", cfg)
	}
}

func TestResolveModbusEndpointFileDisabledPreservesIndependentTeslaRetainedConfig(t *testing.T) {
	tesla := teslaRetainedConfig()
	cfg := ebusgateway.ModbusTCPConfig{
		Endpoint: "tcp://retained.invalid:502", DialTimeout: -time.Second, TeslaGen3HSC: tesla,
	}
	if err := resolveModbusEndpointFile(&cfg, "/missing/retained-endpoint"); err != nil {
		t.Fatal(err)
	}
	if cfg.Enabled || cfg.Endpoint != "" || cfg.DialTimeout != 0 || cfg.TeslaGen3HSC != tesla {
		t.Fatalf("disabled config = %+v", cfg)
	}
}

func TestResolveModbusEndpointFileRejectsUnsafeFilesAndBounds(t *testing.T) {
	valid := writeProtectedEndpointFile(t, "tcp://192.0.2.40:502", 0o600)
	symlink := filepath.Join(t.TempDir(), "endpoint-link")
	if err := os.Symlink(valid, symlink); err != nil {
		t.Fatalf("create symlink: %v", err)
	}
	unsafeMode := writeProtectedEndpointFile(t, "tcp://192.0.2.40:502", 0o644)
	empty := writeProtectedEndpointFile(t, "", 0o600)
	oversized := writeProtectedEndpointFile(t, strings.Repeat("x", 513), 0o600)
	invalid := writeProtectedEndpointFile(t, "tcp://sensitive.internal:502\n", 0o600)
	directory := t.TempDir()

	for name, path := range map[string]string{
		"symlink":     symlink,
		"unsafe-mode": unsafeMode,
		"empty":       empty,
		"oversized":   oversized,
		"invalid":     invalid,
		"directory":   directory,
		"missing":     filepath.Join(t.TempDir(), "missing"),
	} {
		t.Run(name, func(t *testing.T) {
			cfg := ebusgateway.ModbusTCPConfig{Enabled: true, DialTimeout: time.Second}
			if err := resolveModbusEndpointFile(&cfg, path); err == nil {
				t.Fatalf("unsafe endpoint file %s was accepted", name)
			}
			if cfg.Endpoint != "" {
				t.Fatalf("unsafe endpoint file populated config: %q", cfg.Endpoint)
			}
		})
	}
}

func TestRedactFileSourcedModbusErrorRemovesEndpointVariants(t *testing.T) {
	endpoint := "tcp://sensitive.internal:502"
	err := errors.New(
		"dial tcp://sensitive.internal:502 via sensitive.internal:502: " +
			"lookup sensitive.internal: no such host",
	)

	redacted := redactFileSourcedModbusError(err, endpoint)
	if redacted == nil {
		t.Fatal("redacted error is nil")
	}
	for _, secret := range []string{endpoint, "sensitive.internal:502", "sensitive.internal"} {
		if strings.Contains(redacted.Error(), secret) {
			t.Fatalf("redacted startup error contains %q: %v", secret, redacted)
		}
	}
	if !strings.Contains(redacted.Error(), "[REDACTED_MODBUS_ENDPOINT]") {
		t.Fatalf("redacted startup error has no marker: %v", redacted)
	}
}

func TestRedactFileSourcedModbusErrorLeavesInlineErrorUnchanged(t *testing.T) {
	original := errors.New("dial tcp://inline.internal:502 failed")
	if got := redactFileSourcedModbusError(original, ""); got != original {
		t.Fatalf("inline error identity changed: got %v want %v", got, original)
	}
}

func TestRedactFileSourcedModbusErrorRemovesResolvedNetworkAddresses(t *testing.T) {
	endpoint := "tcp://modbus.internal:502"
	for name, address := range map[string]*net.TCPAddr{
		"ipv4": {IP: net.ParseIP("192.0.2.40"), Port: 502},
		"ipv6": {IP: net.ParseIP("2001:db8::40"), Port: 502},
	} {
		t.Run(name, func(t *testing.T) {
			dialError := &net.OpError{
				Op:   "dial",
				Net:  "tcp",
				Addr: address,
				Err:  errors.New("connection refused"),
			}
			wrapped := fmt.Errorf(
				"modbus startup at %s: %w", endpoint,
				errors.Join(errors.New("sidecar failed"), dialError),
			)

			redacted := redactFileSourcedModbusError(wrapped, endpoint)
			if strings.Contains(redacted.Error(), address.String()) ||
				strings.Contains(redacted.Error(), "modbus.internal") {
				t.Fatalf("redacted error leaks remote address: %v", redacted)
			}
			if !strings.Contains(redacted.Error(), "[REDACTED_MODBUS_ENDPOINT]") ||
				!strings.Contains(redacted.Error(), "[REDACTED_NETWORK_ENDPOINT]") {
				t.Fatalf("redacted error lacks a marker: %v", redacted)
			}
		})
	}
}

func TestRedactFileSourcedModbusErrorRemovesWrappedDNSName(t *testing.T) {
	endpoint := "tcp://configured.invalid:502"
	dnsError := &net.DNSError{Name: "canonical.internal", Err: "no such host"}
	redacted := redactFileSourcedModbusError(
		fmt.Errorf("resolve %s: %w", endpoint, dnsError),
		endpoint,
	)
	if strings.Contains(redacted.Error(), "configured.invalid") ||
		strings.Contains(redacted.Error(), "canonical.internal") {
		t.Fatalf("redacted error leaks DNS name: %v", redacted)
	}
}

func TestRedactFileSourcedModbusErrorRemovesEveryJoinedNetworkAddress(t *testing.T) {
	modbusEndpoint := "tcp://modbus.internal:502"
	modbusAddress := &net.TCPAddr{IP: net.ParseIP("192.0.2.40"), Port: 502}
	adapterAddress := &net.TCPAddr{IP: net.ParseIP("192.0.2.41"), Port: 9999}
	err := errors.Join(
		fmt.Errorf("modbus TCP sidecar at %s: %w", modbusEndpoint, &net.OpError{
			Op: "dial", Net: "tcp", Addr: modbusAddress, Err: errors.New("connection refused"),
		}),
		fmt.Errorf("adapter-direct: %w", &net.OpError{
			Op: "dial", Net: "tcp", Addr: adapterAddress, Err: errors.New("no route to host"),
		}),
	)

	redacted := redactFileSourcedModbusError(err, modbusEndpoint)
	if redacted == nil {
		t.Fatal("redacted error is nil")
	}
	for _, secret := range []string{
		modbusEndpoint,
		"modbus.internal",
		modbusAddress.String(),
		adapterAddress.String(),
	} {
		if strings.Contains(redacted.Error(), secret) {
			t.Fatalf("redacted startup error contains %q: %v", secret, redacted)
		}
	}
	if !strings.Contains(redacted.Error(), "[REDACTED_MODBUS_ENDPOINT]") {
		t.Fatalf("redacted startup error has no Modbus marker: %v", redacted)
	}
	if count := strings.Count(redacted.Error(), "[REDACTED_NETWORK_ENDPOINT]"); count != 2 {
		t.Fatalf("redacted startup error has %d neutral markers, want one per address: %v", count, redacted)
	}
}

func TestRedactFileSourcedModbusErrorUsesNeutralMarkerForUnownedNetworkError(t *testing.T) {
	address := &net.TCPAddr{IP: net.ParseIP("192.0.2.42"), Port: 4712}
	err := fmt.Errorf("unclassified sidecar: %w", &net.OpError{
		Op: "dial", Net: "tcp", Addr: address, Err: errors.New("connection refused"),
	})

	redacted := redactFileSourcedModbusError(err, "tcp://modbus.internal:502")
	if strings.Contains(redacted.Error(), address.String()) {
		t.Fatalf("redacted startup error leaks network address: %v", redacted)
	}
	if !strings.Contains(redacted.Error(), "[REDACTED_NETWORK_ENDPOINT]") {
		t.Fatalf("redacted startup error has no neutral marker: %v", redacted)
	}
	if strings.Contains(redacted.Error(), "[REDACTED_MODBUS_ENDPOINT]") {
		t.Fatalf("unowned network error was mislabeled as Modbus: %v", redacted)
	}
}
