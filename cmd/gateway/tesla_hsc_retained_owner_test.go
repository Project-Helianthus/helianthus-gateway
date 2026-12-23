package main

import (
	"bytes"
	"context"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"flag"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/m2mgraphql"
	"github.com/Project-Helianthus/helianthus-modbusreg/tesla"
)

func TestTeslaHSCRetainedFlagsBindOnlyNonSendConfiguration(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	flags := flag.NewFlagSet("tesla-retained", flag.ContinueOnError)
	bindFlags(flags, &cfg)
	args := []string{
		"-tesla-gen3-hsc-retained-enabled=true", "-tesla-gen3-hsc-endpoint-id=endpoint-a",
		"-tesla-gen3-hsc-asset-id=asset:tesla-a", "-tesla-gen3-hsc-source-id=source:tesla-a",
		"-tesla-gen3-hsc-source-epoch=epoch:a", "-tesla-gen3-hsc-clock-epoch=clock:a",
		"-tesla-gen3-hsc-evse-id=evse-a", "-tesla-gen3-hsc-connector-id=connector-a",
		"-tesla-gen3-hsc-profile=wc3_24_44_3", "-tesla-gen3-hsc-driver-generation=9", "-tesla-gen3-hsc-node=0x10",
	}
	if err := flags.Parse(args); err != nil {
		t.Fatal(err)
	}
	want := ebusgateway.TeslaGen3HSCRetainedConfig{Enabled: true, EndpointID: "endpoint-a", AssetID: "asset:tesla-a", SourceID: "source:tesla-a", SourceEpoch: "epoch:a", ClockEpoch: "clock:a", EVSEID: "evse-a", ConnectorID: "connector-a", Profile: "wc3_24_44_3", DriverGeneration: 9, Node: 0x10}
	if !reflect.DeepEqual(cfg.ModbusTCPConfig.TeslaGen3HSC, want) {
		t.Fatalf("config = %#v, want %#v", cfg.ModbusTCPConfig.TeslaGen3HSC, want)
	}
	for _, forbidden := range []string{"serial", "request", "write", "activate", "credential", "authorization"} {
		if flags.Lookup("tesla-gen3-hsc-"+forbidden) != nil {
			t.Fatalf("forbidden Tesla retained flag exists: %s", forbidden)
		}
	}
}

func teslaRetainedConfig() ebusgateway.TeslaGen3HSCRetainedConfig {
	return ebusgateway.TeslaGen3HSCRetainedConfig{
		Enabled: true, EndpointID: "tesla-hsc-public-a", AssetID: "asset:tesla-wc3-a", SourceID: "source:tesla-wc3-a",
		SourceEpoch: "epoch:tesla-wc3-a", ClockEpoch: "clock:tesla-wc3-a", EVSEID: "evse-a", ConnectorID: "connector-a",
		Profile: tesla.Gen3CurrentLimitOperationVersion24443, DriverGeneration: 7, Node: 0x10,
	}
}

// withSerialBlocks enables the battery and the charger block.
func withSerialBlocks(cfg ebusgateway.ModbusTCPConfig) ebusgateway.ModbusTCPConfig {
	cfg.GrowattBMSRS485 = growattProductionConfig()
	cfg.TeslaGen3HSC = teslaRetainedConfig()
	return cfg
}

// TestH08ChargerRecordOverlaysItsBlockOnTheDeclaration varies the five block
// fields the driver takes. The declaration supplies the connection operands,
// is consumed by the block, and leaves every other declaration in place.
func TestH08ChargerRecordOverlaysItsBlockOnTheDeclaration(t *testing.T) {
	declared := []gatewayHostInstance{
		{Kind: managedHostKind(), Instance: "other", Enabled: true, Transport: json.RawMessage(`{}`), Options: json.RawMessage(`{}`)},
		{Kind: managedHostKind(), Instance: string(managedChargerID), Enabled: true, Transport: json.RawMessage(`{"serial_path":"/dev/fixture-charger"}`),
			Options: json.RawMessage(`{"tesla_gen3_hsc":{"charger":{"PollInterval":5000000000,"Node":1},"evse":"stale","freshness":{"version":"1.0.0"}}}`)},
	}
	compose := func(cfg ebusgateway.TeslaGen3HSCRetainedConfig) (gatewayHostInstance, map[string]any) {
		t.Helper()
		composed := composeModbusHost(ebusgateway.ModbusTCPConfig{TeslaGen3HSC: cfg}, declared, h08Selected)
		if len(composed.instances) != 1 || len(composed.refused) != 0 || len(composed.declared) != 1 || composed.declared[0].Instance != "other" {
			t.Fatalf("composition = %+v", composed)
		}
		var options map[string]any
		if err := json.Unmarshal(composed.instances[0].Options, &options); err != nil {
			t.Fatal(err)
		}
		return composed.instances[0], options["tesla_gen3_hsc"].(map[string]any)
	}
	record, block := compose(teslaRetainedConfig())
	want := map[string]any{
		"charger": map[string]any{"PollInterval": 5e9, "Node": 16.0, "Endpoint": "tesla-hsc-public-a", "Version": teslaRetainedConfig().Profile},
		"evse":    "evse-a", "connector": "connector-a", "freshness": map[string]any{"version": "1.0.0"},
	}
	if record.Instance != string(managedChargerID) || record.statusID != managedChargerID || string(record.Transport) != `{"serial_path":"/dev/fixture-charger"}` || !reflect.DeepEqual(block, want) {
		t.Fatalf("record=%+v block=%v; want %v", record, block, want)
	}
	for name, tc := range map[string]struct {
		mutate func(*ebusgateway.TeslaGen3HSCRetainedConfig)
		read   func(map[string]any) any
		value  any
	}{
		"endpoint":  {func(c *ebusgateway.TeslaGen3HSCRetainedConfig) { c.EndpointID = "endpoint-b" }, func(b map[string]any) any { return b["charger"].(map[string]any)["Endpoint"] }, "endpoint-b"},
		"node":      {func(c *ebusgateway.TeslaGen3HSCRetainedConfig) { c.Node = 0x11 }, func(b map[string]any) any { return b["charger"].(map[string]any)["Node"] }, 17.0},
		"version":   {func(c *ebusgateway.TeslaGen3HSCRetainedConfig) { c.Profile = "other" }, func(b map[string]any) any { return b["charger"].(map[string]any)["Version"] }, "other"},
		"evse":      {func(c *ebusgateway.TeslaGen3HSCRetainedConfig) { c.EVSEID = "evse-b" }, func(b map[string]any) any { return b["evse"] }, "evse-b"},
		"connector": {func(c *ebusgateway.TeslaGen3HSCRetainedConfig) { c.ConnectorID = "connector-b" }, func(b map[string]any) any { return b["connector"] }, "connector-b"},
	} {
		cfg := teslaRetainedConfig()
		tc.mutate(&cfg)
		cfg.AssetID = "asset:configured-" + name
		record, changed := compose(cfg)
		if tc.read(changed) != tc.value {
			t.Fatalf("%s: block %v", name, changed)
		}
		if record.asset != cfg.AssetID {
			t.Fatalf("%s: the record names asset %q", name, record.asset)
		}
	}
}

// TestH08ChargerWithoutConnectionOperandsIsReportedWithTheDriverReason keeps
// every other instance: the charger is one failed entry whose cause is the
// driver's own text, and no default fills the missing operand.
func TestH08ChargerWithoutConnectionOperandsIsReportedWithTheDriverReason(t *testing.T) {
	output := h08CaptureLog(t)
	cfg := ebusgateway.DefaultConfig()
	cfg.ModbusTCPConfig = ebusgateway.ModbusTCPConfig{Enabled: true, Endpoint: h08EndpointA, DialTimeout: time.Second}
	cfg.ModbusTCPConfig.TeslaGen3HSC = teslaRetainedConfig()
	record, err := chargerHostInstance(cfg.ModbusTCPConfig.TeslaGen3HSC, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, refused := configuredHostInstances([]gatewayHostInstance{record}, nil)
	if len(refused) != 1 || refused[0].id != managedChargerID || !strings.Contains(refused[0].reason, "serial_path") {
		t.Fatalf("driver refusal = %+v", refused)
	}
	sidecars := prepareManagedSidecars(context.Background(), cfg, newTestSemanticHub(t), rctlGUID, nil, nil)
	charger := (&managedSidecarBindings{sidecars: sidecars}).entry(managedChargerID)
	if charger == nil || charger.runtime != nil || charger.withheld == nil || !strings.Contains(charger.withheld.Error(), refused[0].reason) || charger.descriptor.Disposition != runtimecontrol.DispositionEnabled {
		t.Fatalf("charger entry = %+v", charger)
	}
	if records := h08HostRecords(sidecars); len(records) != 1 || records[0].statusID != managedSunSpecID {
		t.Fatalf("host records = %+v", records)
	}
	if !strings.Contains(output(), "driver configuration refused driver=tesla.gen3.hsc reason=CONFIG_INVALID cause="+strconv.Quote(refused[0].reason)) {
		t.Fatalf("log = %s", output())
	}
}

// TestH08DisabledChargerBlockWithFieldsIsReported keeps the rule that a
// disabled block holds no active field.
func TestH08DisabledChargerBlockWithFieldsIsReported(t *testing.T) {
	cfg := teslaRetainedConfig()
	cfg.Enabled = false
	composed := composeModbusHost(ebusgateway.ModbusTCPConfig{TeslaGen3HSC: cfg}, nil, h08Selected)
	if len(composed.instances) != 0 || len(composed.refused) != 1 || composed.refused[0].id != managedChargerID || composed.refused[0].reason != errChargerDisabledWithFields.Error() {
		t.Fatalf("composition = %+v", composed)
	}
	if composed := composeModbusHost(ebusgateway.ModbusTCPConfig{}, nil, h08Selected); len(composed.refused) != 0 || len(composed.instances) != 0 {
		t.Fatalf("empty block composed %+v", composed)
	}
}

// serialRecords composes the battery and the charger block alone.
func serialRecords() ([]gatewayHostInstance, []runtimecontrol.DriverID) {
	composed := composeModbusHost(withSerialBlocks(ebusgateway.ModbusTCPConfig{}), nil, h08Selected)
	return composed.instances, composed.disabled
}

// TestH08DisabledTCPKeepsTheSerialRecords: the TCP switch does not reach the
// battery or the charger block.
func TestH08DisabledTCPKeepsTheSerialRecords(t *testing.T) {
	instances, disabled := serialRecords()
	if len(instances) != 2 || !slices.Equal(disabled, []runtimecontrol.DriverID{managedSunSpecID}) {
		t.Fatalf("composition = %+v, disabled %v", instances, disabled)
	}
}

// TestMachineReadAcceptsTheConfiguredChargerAsset: a machine client and an
// allow-list that name the configured charger asset get the publication of the
// charger instance. The name reaches no other instance and needs the block.
func TestMachineReadAcceptsTheConfiguredChargerAsset(t *testing.T) {
	bindings := scriptedBindings(t, &scriptedDrivers{}, managedChargerID, managedSunSpecID)
	records, _ := serialRecords()
	bindings.sidecars = &managedSidecars{hostInstances: records}
	position := slices.IndexFunc(records, func(record gatewayHostInstance) bool { return record.statusID == managedChargerID })
	if position < 0 || records[position].asset == "" {
		t.Fatalf("charger record missing from %+v", records)
	}
	configured, certs := records[position].asset, newM2MTLSCertificates(t)
	cfg := ebusgateway.Config{
		M2MGraphQL: ebusgateway.M2MGraphQLConfig{
			ListenAddr: "127.0.0.1:0", ServerName: "m2m.gateway.test",
			ServerCertFile: certs.serverCertFile, ServerKeyFile: certs.serverKeyFile,
			AllowedAssets: []string{configured},
		},
	}
	runtime, err := newM2MGraphQLRuntimeWithRoutes(cfg, bindings, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = runtime.Close() })
	dir := t.TempDir()
	client, err := m2mgraphql.NewClient(m2mgraphql.ClientConfig{
		URL: "https://" + runtime.Addr() + "/graphql/m2m/v1", ServerName: "m2m.gateway.test", CAFile: certs.caFile,
		ClientCertFile: writeM2MPEM(t, dir, "client.pem", "CERTIFICATE", certs.goodClient.Certificate[0]),
		ClientKeyFile:  writeM2MPEM(t, dir, "client-key.pem", "RSA PRIVATE KEY", x509.MarshalPKCS1PrivateKey(certs.goodClient.PrivateKey.(*rsa.PrivateKey))),
		AssetRef:       configured,
	})
	if err != nil {
		t.Fatal(err)
	}
	instance := string(managedInstanceAsset(managedChargerID))
	response, err := client.EVSECurrent(context.Background())
	if err != nil || bytes.Contains(response.Body, []byte(`"errors"`)) || !bytes.Contains(response.Body, []byte(instance)) {
		t.Fatalf("charger response = %s, %v", response.Body, err)
	}

	ctx := context.Background()
	if raw, ok := bindings.chargerCurrentRead(ctx, instance); !ok || !strings.Contains(string(raw), instance) {
		t.Fatalf("host asset read = %s, %t", raw, ok)
	}
	if raw, ok := bindings.chargerCurrentRead(ctx, "asset:other"); ok {
		t.Fatalf("another asset returned %s", raw)
	}
	bindings.sidecars.hostInstances = slices.Delete(records, position, position+1)
	if raw, ok := bindings.chargerCurrentRead(ctx, configured); ok {
		t.Fatalf("the asset of an absent block returned %s", raw)
	}
}
