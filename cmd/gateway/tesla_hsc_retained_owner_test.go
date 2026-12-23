package main

import (
	"bytes"
	"context"
	"crypto/rsa"
	"crypto/x509"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/m2mgraphql"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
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

// TestChargerProfileToolReturnsTheRetainedRecords varies every field of the
// status the driver retains. Without a charger the profile is disabled and no
// instance is asked.
func TestChargerProfileToolReturnsTheRetainedRecords(t *testing.T) {
	const base = `{"disposition":"a","compatibility":"b","outbound_allowed":false,"native_records":[{"function":100,"payload":"AQI=","compatibility":"c","provenance":"d","request_name":"e","response_name":"f","field_names":["g"]}]}`
	var answer atomic.Value
	answer.Store(base)
	bindings := scriptedBindings(t, &scriptedDrivers{methods: map[runtimecontrol.DriverID]map[string]scriptedMethod{managedChargerID: scriptedAnswer("read-charger-status", &answer)}}, managedChargerID)
	reads := chargerProfileReads{bindings: bindings, configured: true}
	for _, change := range [][2]string{{"", ""}, {`"a"`, `"other"`}, {`"b"`, `"other"`}, {`:false`, `:true`}, {`100`, `99`}, {`"AQI="`, `"AwQ="`}, {`"c"`, `"other"`}, {`"d"`, `"other"`}, {`"e"`, `"other"`}, {`"f"`, `"other"`}, {`"g"`, `"other"`}} {
		changed := strings.Replace(base, change[0], change[1], 1)
		answer.Store(changed)
		var want mcp.TeslaHSCV1Result
		if err := json.Unmarshal([]byte(changed), &want); err != nil {
			t.Fatal(err)
		}
		if got, err := reads.TeslaHSCV1(context.Background()); err != nil || len(got.NativeRecords) != 1 || !reflect.DeepEqual(got, want) {
			t.Errorf("%v: status = %+v, %v; want %+v", change, got, err, want)
		}
	}
	got, err := chargerProfileReads{}.TeslaHSCV1(context.Background())
	if err != nil || got.Compatibility != "unknown" || got.OutboundAllowed || len(got.NativeRecords) != 0 || got.Disposition == "" {
		t.Fatalf("profile without a charger = %+v, %v", got, err)
	}
	if _, err := (chargerProfileReads{configured: true}).TeslaHSCV1(context.Background()); err == nil {
		t.Fatal("a charger without a host instance returned a status")
	}
}

// chargerTerminal frames one synthetic answer payload.
func chargerTerminal(responseTag uint64, body []byte) []byte {
	inner := append(binary.AppendUvarint(binary.AppendUvarint(nil, responseTag<<3|2), uint64(len(body))), body...)
	message := append(binary.AppendUvarint(binary.AppendUvarint(nil, 6<<3|2), uint64(len(inner))), inner...)
	return append([]byte{byte(len(message))}, message...)
}

// TestChargerLimitToolRebuildsTheRetainedLimits varies every operand of both
// limits. The records are built again from the payloads, so an operand that
// does not agree with its payload is refused.
func TestChargerLimitToolRebuildsTheRetainedLimits(t *testing.T) {
	request := func(operation tesla.FC100Operation, body []byte) []byte {
		t.Helper()
		built, err := tesla.BuildTeslaFC100OperationRequest(tesla.Gen3CurrentLimitOperationVersion24443, operation, body)
		if err != nil {
			t.Fatal(err)
		}
		return built.Payload()
	}
	fixture := func() map[string]any {
		persistent, provisional := []byte{0x0a, 0x02, 0x08, 0x10}, []byte{0x0a, 0x07, 0x08, 0x10, 0x10, 0xd8, 0x04, 0x18, 0x00}
		return map[string]any{
			"operation_version": tesla.Gen3CurrentLimitOperationVersion24443,
			"persistent": map[string]any{"present": true, "max_output_current_amps": 16,
				"request_payload": request(tesla.FC100OperationWCConfigureSettings, persistent), "terminal_payload": chargerTerminal(8, persistent)},
			"provisional": map[string]any{"present": true, "limit_current_max_amps": 16, "limit_timeout_s": 600, "inhibit_charging": false,
				"set_request_payload": request(tesla.FC100OperationWCSetProvisional, provisional), "ack_payload": chargerTerminal(26, nil),
				"readback_request_payload": request(tesla.FC100OperationWCGetProvisional, nil), "readback_terminal_payload": chargerTerminal(28, append(bytes.Clone(provisional), 0x10, 0x20))},
		}
	}
	var answer atomic.Value
	answer.Store("{}")
	reads := chargerLimitReads{scriptedBindings(t, &scriptedDrivers{methods: map[runtimecontrol.DriverID]map[string]scriptedMethod{managedChargerID: scriptedAnswer("read-current-limits", &answer)}}, managedChargerID)}
	read := func(change func(map[string]any)) (mcp.TeslaGen3EVSECurrentLimitV1Source, error) {
		t.Helper()
		limits := fixture()
		change(limits)
		encoded, err := json.Marshal(limits)
		if err != nil {
			t.Fatal(err)
		}
		answer.Store(string(encoded))
		return reads.TeslaGen3EVSECurrentLimitV1(context.Background())
	}
	member := func(section, name string, value any) func(map[string]any) {
		return func(limits map[string]any) { limits[section].(map[string]any)[name] = value }
	}

	got, err := read(func(map[string]any) {})
	if err != nil || got.Persistent == nil || got.Provisional == nil {
		t.Fatalf("limits = %+v, %v", got, err)
	}
	want := fixture()
	held, temporary := want["persistent"].(map[string]any), want["provisional"].(map[string]any)
	if got.Persistent.MaxOutputCurrentAmps() != 16 || !bytes.Equal(got.Persistent.RequestPayload(), held["request_payload"].([]byte)) || !bytes.Equal(got.Persistent.TerminalPayload(), held["terminal_payload"].([]byte)) {
		t.Fatalf("persistent limit = %+v", got.Persistent)
	}
	if limit := got.Provisional; limit.LimitCurrentMaxAmps() != 16 || limit.LimitTimeoutSeconds() != 600 || limit.InhibitCharging() || limit.ConfiguredCurrentAmps() != 32 ||
		!bytes.Equal(limit.SetRequestPayload(), temporary["set_request_payload"].([]byte)) || !bytes.Equal(limit.AckPayload(), temporary["ack_payload"].([]byte)) ||
		!bytes.Equal(limit.ReadbackRequestPayload(), temporary["readback_request_payload"].([]byte)) || !bytes.Equal(limit.ReadbackTerminalPayload(), temporary["readback_terminal_payload"].([]byte)) {
		t.Fatalf("provisional limit = %+v", limit)
	}
	for name, change := range map[string]func(map[string]any){
		"operation version": func(limits map[string]any) { limits["operation_version"] = "other" },
		"persistent amps":   member("persistent", "max_output_current_amps", 17), "persistent request": member("persistent", "request_payload", []byte{1}), "persistent answer": member("persistent", "terminal_payload", []byte{1}),
		"provisional amps": member("provisional", "limit_current_max_amps", 17), "provisional timeout": member("provisional", "limit_timeout_s", 601), "provisional inhibit": member("provisional", "inhibit_charging", true),
		"set request": member("provisional", "set_request_payload", []byte{1}), "acknowledgement": member("provisional", "ack_payload", []byte{1}),
		"readback request": member("provisional", "readback_request_payload", []byte{1}), "readback answer": member("provisional", "readback_terminal_payload", []byte{1}),
	} {
		if got, err := read(change); err == nil || got.Persistent != nil || got.Provisional != nil {
			t.Errorf("%s: limits = %+v, %v", name, got, err)
		}
	}
	if got, err := read(member("persistent", "present", false)); err != nil || got.Persistent != nil || got.Provisional == nil {
		t.Errorf("without a persistent limit = %+v, %v", got, err)
	}
	if got, err := read(member("provisional", "present", false)); err != nil || got.Persistent == nil || got.Provisional != nil {
		t.Errorf("without a provisional limit = %+v, %v", got, err)
	}
	if _, err := read(func(limits map[string]any) { delete(limits, "persistent"); delete(limits, "provisional") }); !errors.Is(err, mcp.ErrTeslaGen3EVSECurrentLimitV1ProviderUnavailable) {
		t.Errorf("without a limit the error is %v", err)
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
