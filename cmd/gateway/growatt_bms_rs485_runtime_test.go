package main

import (
	"context"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/drivermanager"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-gateway/portal"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

func growattProductionConfig() ebusgateway.GrowattBMSRS485Config {
	return ebusgateway.GrowattBMSRS485Config{
		Enabled: true, AssetID: "asset:growatt-bms-a", SourceID: "growatt-bms-a", SourceEpoch: "source-epoch-1", DriverGeneration: 1, UnitID: 7,
		SerialPath: "/dev/fixture", Baud: 9600, Parity: "even", StopBits: 1,
		ResponseTimeout: time.Second, MaxResponseDelay: 100 * time.Millisecond, MaxQuiescence: 200 * time.Millisecond,
	}
}

// batteryMCPProvider is the Modbus tool provider of a configuration that
// enables only the battery block.
func batteryMCPProvider() mcp.ModbusV1Provider {
	return newHostModbusMCPProvider(nil, ebusgateway.ModbusTCPConfig{GrowattBMSRS485: growattProductionConfig()})
}

// TestH08BatteryRecordCarriesEveryOption varies every connection field of the
// battery block; the identity fields of the block are not operands.
func TestH08BatteryRecordCarriesEveryOption(t *testing.T) {
	render := func(cfg ebusgateway.GrowattBMSRS485Config) string {
		t.Helper()
		record, err := batteryHostInstance(cfg)
		if err != nil || record.Instance != string(managedGrowattID) || record.statusID != managedGrowattID || record.Kind != managedHostKind() || !record.Enabled {
			t.Fatalf("record=%+v err=%v", record, err)
		}
		return string(record.Transport) + string(record.Options)
	}
	const want = `{"serial_path":"/dev/fixture","baud":9600,"parity":"even","stop_bits":1,"response_timeout":1000000000,"max_response_delay":100000000,"max_quiescence":200000000}{"growatt_bms_rs485":{"unit_id":7}}`
	if got := render(growattProductionConfig()); got != want {
		t.Fatalf("record %s; want %s", got, want)
	}
	for name, tc := range map[string]struct {
		mutate   func(*ebusgateway.GrowattBMSRS485Config)
		old, new string
	}{
		"serial path":        {func(c *ebusgateway.GrowattBMSRS485Config) { c.SerialPath = "/dev/other" }, `"/dev/fixture"`, `"/dev/other"`},
		"baud":               {func(c *ebusgateway.GrowattBMSRS485Config) { c.Baud = 19200 }, `"baud":9600`, `"baud":19200`},
		"parity":             {func(c *ebusgateway.GrowattBMSRS485Config) { c.Parity = "none" }, `"even"`, `"none"`},
		"stop bits":          {func(c *ebusgateway.GrowattBMSRS485Config) { c.StopBits = 2 }, `"stop_bits":1`, `"stop_bits":2`},
		"response timeout":   {func(c *ebusgateway.GrowattBMSRS485Config) { c.ResponseTimeout = 2 * time.Second }, `"response_timeout":1000000000`, `"response_timeout":2000000000`},
		"max response delay": {func(c *ebusgateway.GrowattBMSRS485Config) { c.MaxResponseDelay = 150 * time.Millisecond }, `"max_response_delay":100000000`, `"max_response_delay":150000000`},
		"max quiescence":     {func(c *ebusgateway.GrowattBMSRS485Config) { c.MaxQuiescence = 250 * time.Millisecond }, `"max_quiescence":200000000`, `"max_quiescence":250000000`},
		"unit":               {func(c *ebusgateway.GrowattBMSRS485Config) { c.UnitID = 9 }, `"unit_id":7`, `"unit_id":9`},
	} {
		cfg := growattProductionConfig()
		tc.mutate(&cfg)
		if got := render(cfg); got != strings.Replace(want, tc.old, tc.new, 1) {
			t.Fatalf("%s: record %s", name, got)
		}
	}
}

func TestSemanticPrometheusDomainsFollowEnabledConfiguration(t *testing.T) {
	at := time.Unix(100, 0)
	bindings := &managedSidecarBindings{}
	if domains := bindings.semanticMetrics(ebusgateway.Config{}, at); len(domains) != 0 {
		t.Fatalf("disabled domains registered: %#v", domains)
	}
	// Each option selects its own domain.
	for name, cfg := range map[string]ebusgateway.Config{
		"pv":      {ModbusTCPConfig: ebusgateway.ModbusTCPConfig{Enabled: true}},
		"storage": {ModbusTCPConfig: ebusgateway.ModbusTCPConfig{GrowattBMSRS485: ebusgateway.GrowattBMSRS485Config{Enabled: true}}},
		"evse":    {PrometheusEVSEEnabled: true},
	} {
		if domains := bindings.semanticMetrics(cfg, at); len(domains) != 1 || domains[0].Name != name || domains[0].Available {
			t.Fatalf("%s startup outage was not represented as unavailable: %#v", name, domains)
		}
	}
}

// The raw Portal route exists only beside the single-endpoint tools.
func TestPortalRawModbusUsesOnlyTCPAvailableComposition(t *testing.T) {
	endpoint := ebusgateway.ModbusTCPConfig{Enabled: true, Endpoint: h08EndpointA, DialTimeout: time.Second}
	both := endpoint
	both.GrowattBMSRS485 = growattProductionConfig()
	for name, provider := range map[string]mcp.ModbusV1Provider{
		"disabled": newHostModbusMCPProvider(nil, ebusgateway.ModbusTCPConfig{}),
		"tcp-only": newHostModbusMCPProvider(nil, endpoint),
		"bms-only": batteryMCPProvider(),
		"tcp-bms":  newHostModbusMCPProvider(nil, both),
	} {
		t.Run(name, func(t *testing.T) {
			portalProvider := portalTCPModbusProvider(provider)
			wantTCP := name == "tcp-only" || name == "tcp-bms"
			if (portalProvider != nil) != wantTCP {
				t.Fatalf("portal provider=%T; want TCP=%t", portalProvider, wantTCP)
			}
			handler := portal.NewHandler(portal.Options{RawModbusEnabled: true, ModbusProvider: portalProvider})
			bootstrap := httptest.NewRecorder()
			handler.ServeHTTP(bootstrap, httptest.NewRequest(http.MethodGet, "/api/v1/bootstrap", nil))
			var payload struct {
				Capabilities map[string]any `json:"capabilities"`
			}
			if err := json.Unmarshal(bootstrap.Body.Bytes(), &payload); err != nil {
				t.Fatal(err)
			}
			if got := payload.Capabilities["modbus_raw_read"]; got != wantTCP {
				t.Fatalf("bootstrap capability=%#v", got)
			}
			raw := httptest.NewRecorder()
			handler.ServeHTTP(raw, httptest.NewRequest(http.MethodPost, "/api/v1/explorer/modbus/raw-read", nil))
			if wantTCP && raw.Code != http.StatusUnsupportedMediaType || !wantTCP && raw.Code != http.StatusNotFound {
				t.Fatalf("raw route status=%d wantTCP=%t", raw.Code, wantTCP)
			}
		})
	}
}

type scriptedMethod func(ctx context.Context, session driver.Session, input []byte) ([]byte, error)

// scriptedDrivers is a driver of the managed kind. An instance publishes at
// its start, unless it is silent, and answers the native methods given for it.
type scriptedDrivers struct {
	*surfaceDriverFactory
	metrics string
	silent  map[runtimecontrol.DriverID]bool
	methods map[runtimecontrol.DriverID]map[string]scriptedMethod
}

func (d *scriptedDrivers) Descriptor() driver.Descriptor {
	return driver.Descriptor{Kinds: []driver.DriverKind{driver.DriverKind(managedHostKind())}}
}

func (d *scriptedDrivers) Plan(config driver.Config) ([]driver.InstancePlan, error) {
	return []driver.InstancePlan{{Driver: driver.DriverKind(managedHostKind()), Instance: driver.InstanceKey(config.Instance)}}, nil
}

func (d *scriptedDrivers) Construct(_ context.Context, plan driver.InstancePlan) (driver.Instance, error) {
	return &scriptedInstance{drivers: d, key: plan.Instance}, nil
}

func (d *scriptedDrivers) TransportMetrics() string { return d.metrics }

type scriptedInstance struct {
	surfaceInstance
	drivers *scriptedDrivers
	key     driver.InstanceKey
}

func (i *scriptedInstance) Start(ctx context.Context, session driver.Session) error {
	id := runtimecontrol.DriverID(i.key)
	if !i.drivers.silent[id] {
		if err := i.drivers.publish(ctx, session, &surfaceInstanceState{key: i.key, resourceID: "resource:surface:" + string(i.key)}); err != nil {
			return err
		}
	}
	for name, answer := range i.drivers.methods[id] {
		if err := session.Native().Method(session.Native().Root(), hookMethodSpec(name), func(ctx context.Context, input []byte) ([]byte, error) {
			return answer(ctx, session, input)
		}); err != nil {
			return err
		}
	}
	return nil
}

// scriptedBindings opens and starts one host instance for each id.
func scriptedBindings(t *testing.T, drivers *scriptedDrivers, ids ...runtimecontrol.DriverID) *managedSidecarBindings {
	t.Helper()
	drivers.surfaceDriverFactory = newSurfaceDriverFactory(false)
	var instances []gatewayHostInstance
	for _, id := range ids {
		instances = append(instances, gatewayHostInstance{Kind: managedHostKind(), Instance: string(id), Enabled: true, statusID: id})
	}
	host := openPlannedHostForTest(t, instances, drivers)
	if err := host.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	bindings := &managedSidecarBindings{host: host}
	m06Wait(t, func() bool {
		for _, instance := range instances {
			if bindings.declarations().status(instance.statusID, hostInstanceRef(instance), 0).ObservedState != drivermanager.ObservedRunning {
				return false
			}
		}
		return true
	})
	return bindings
}

// scriptedAnswer gives one method that returns the current value of answer.
func scriptedAnswer(method string, answer *atomic.Value) map[string]scriptedMethod {
	return map[string]scriptedMethod{method: func(context.Context, driver.Session, []byte) ([]byte, error) {
		return []byte(answer.Load().(string)), nil
	}}
}

// publishBatteryPack publishes one pack with its service and read capability.
func publishBatteryPack(ctx context.Context, session driver.Session) error {
	tx, err := session.Publisher().Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Abort(ctx) }()
	slot, pack := "pack", semreg.ResourceID("resource:pack")
	basis, binding := []semreg.EvidenceRef{surfaceEvidence("pack")}, semreg.NativeBindingID("binding:pack")
	batch := semreg.PublicationBatch{
		SourceUpserts: []semreg.SourceDescriptor{{ProtocolID: "protocol.test", ProfileID: "profile.test", ProfileVersion: "1", RegistryEvidence: basis[0],
			StartedAt: surfaceTime(time.Now().Add(-time.Second)), State: semreg.SourceCurrent, Revision: "1"}},
		BindingUpserts:      []semreg.NativeBinding{{BindingID: binding, NativeResource: basis[0], State: semreg.BindingCurrent, Revision: "1"}},
		IdentityLinkUpserts: []semreg.IdentityLink{{BindingID: binding, Resource: &pack, State: semreg.LinkQualified, Basis: basis, Revision: "1"}},
		ResourceUpserts: []semreg.Resource{{ResourceID: pack, Kind: "resource.battery_pack", State: semreg.ResourceCurrent, Revision: "1",
			Anchor: semreg.ResourceAnchor{Class: semreg.AnchorEquipment, Basis: semreg.AnchorOperatorSlot, Slot: &slot, Evidence: basis},
			Origin: semreg.OriginRef{Kind: semreg.OriginOperator, OriginID: "origin:operator:pack", Evidence: basis}}},
	}
	surfacePublishCapability(&batch, pack, binding, gatewayPortalStorageDescriptor().Fields[0], basis[0])
	if err := tx.Stage(batch); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// batteryObservation is the driver's answer for one complete base read.
func batteryObservation(qualified bool) string {
	words := func(offset int, count int, set map[int]int) string {
		values := make([]int, count)
		for index, value := range set {
			values[index] = value
		}
		encoded, _ := json.Marshal(map[string]any{"Offset": offset, "Words": values})
		return string(encoded)
	}
	encoded, _ := json.Marshal(qualified)
	return `{"Status":{"Revision":{"Family":"1xSxxP ESS","FileRevision":"Rev2.01","HeaderVersion":"V2.0","CumulativeRevision":"2.02"}},"UnitID":9,"Qualified":` + string(encoded) +
		`,"Receipt":{"Wall":"2027-01-15T08:00:00.000000123Z"},"Slices":[` + strings.Join([]string{
		words(0x0001, 7, map[int]int{0: 0x0102, 1: 0x0304}),
		words(0x000d, 29, map[int]int{0: 0x0204, 1: 0x0301, 6: 2, 8: 75, 9: 5200, 10: 0xff9c, 11: 25, 13: 3200, 14: 5000, 17: 110}),
		words(0x0100, 12, map[int]int{0: 100, 1: 123, 2: 3300, 4: 512, 5: 5, 6: 6}),
		words(0x010d, 2, nil),
	}, ",") + `]}`
}

// TestBatteryReadsObserveTheBatteryFirst: the driver reads the battery only on
// request, so the status tool, the storage tool and the machine read of the
// battery asset each ask for one observation, and return nothing without one.
func TestBatteryReadsObserveTheBatteryFirst(t *testing.T) {
	var mu sync.Mutex
	observed, published, answer, failure := 0, false, batteryObservation(true), error(nil)
	drivers := &scriptedDrivers{silent: map[runtimecontrol.DriverID]bool{managedGrowattID: true}, methods: map[runtimecontrol.DriverID]map[string]scriptedMethod{managedGrowattID: {
		"observe-growatt-storage": func(ctx context.Context, session driver.Session, input []byte) ([]byte, error) {
			mu.Lock()
			defer mu.Unlock()
			observed++
			if string(input) != "{}" {
				return nil, errors.New("unexpected operand " + string(input))
			}
			if failure != nil {
				return nil, failure
			}
			if !published {
				if err := publishBatteryPack(ctx, session); err != nil {
					return nil, err
				}
				published = true
			}
			return []byte(answer), nil
		},
	}}}
	bindings := scriptedBindings(t, drivers, managedGrowattID)
	provider := newHostModbusMCPProvider(bindings, ebusgateway.ModbusTCPConfig{GrowattBMSRS485: growattProductionConfig()}).(hostModbusMCPProvider)
	expect := func(want int) {
		t.Helper()
		mu.Lock()
		defer mu.Unlock()
		if observed != want {
			t.Fatalf("%d battery observations; want %d", observed, want)
		}
	}
	ctx := context.Background()
	asset := string(managedInstanceAsset(managedGrowattID))

	current, err := provider.GrowattStorageSemanticCurrent(ctx)
	if err != nil || string(current.(hostSemanticCurrent).Snapshot.AssetID) != asset {
		t.Fatalf("storage current = %+v, %v", current, err)
	}
	expect(1)
	if raw, ok := bindings.batteryCurrentRead(ctx, asset); !ok || !strings.Contains(string(raw), asset) {
		t.Fatalf("machine storage read = %s, %t", raw, ok)
	}
	expect(2)
	if raw, ok := bindings.batteryCurrentRead(ctx, "asset:other"); ok {
		t.Fatalf("another asset returned %s", raw)
	}
	expect(2)

	server, err := mcp.NewServer(emptyMCPRegistry{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	mcp.RegisterModbusV1Tools(server, provider)
	body := string(characterizationMCPCall(t, server.Handler(), mcp.GrowattBMSRS485V202StatusGetTool, `{}`))
	for _, want := range []string{`\"unit_id\":9`, `\"mcu_software_version\":\"1.2\"`, `\"bms_company\":4`, `\"operating_state\":\"charging\"`, `\"soc_percent\":75`, `\"pack_voltage_volts\":52`,
		`\"pack_current_amps\":-1`, `\"temperature_celsius\":25`, `\"cumulative_charge_amp_hours\":0.5`, `\"cumulative_discharge_amp_hours\":0.6`, `\"data_timestamp\":\"2027-01-15T08:00:00.000000123Z\"`} {
		if !strings.Contains(body, want) {
			t.Errorf("status lacks %s: %s", want, body)
		}
	}
	expect(3)

	for name, refuse := range map[string]func(){
		"unqualified": func() { answer = batteryObservation(false) },
		"failed":      func() { failure = errors.New("the battery did not answer") },
	} {
		mu.Lock()
		answer, failure = batteryObservation(true), nil
		refuse()
		mu.Unlock()
		if _, err := provider.GrowattStorageSemanticCurrent(ctx); err == nil || failure != nil && err.Error() != failure.Error() {
			t.Errorf("%s: storage current error = %v", name, err)
		}
		if _, ok := bindings.batteryCurrentRead(ctx, asset); ok {
			t.Errorf("%s: the machine read served an older value", name)
		}
		if _, err := provider.GrowattBMSRS485V202(ctx); err == nil {
			t.Errorf("%s: the status tool served a value", name)
		}
	}
	expect(9)
}

// TestPortalStorageConfigurationReachesTheBattery takes a Portal storage
// configuration that names the configured battery asset from its validation to
// the read of the Portal client. The configured asset names only the battery.
func TestPortalStorageConfigurationReachesTheBattery(t *testing.T) {
	var observed atomic.Int64
	drivers := &scriptedDrivers{silent: map[runtimecontrol.DriverID]bool{managedGrowattID: true}, methods: map[runtimecontrol.DriverID]map[string]scriptedMethod{managedGrowattID: {
		"observe-growatt-storage": func(ctx context.Context, session driver.Session, _ []byte) ([]byte, error) {
			if observed.Add(1) == 1 {
				if err := publishBatteryPack(ctx, session); err != nil {
					return nil, err
				}
			}
			return []byte(batteryObservation(true)), nil
		},
	}}}
	bindings := scriptedBindings(t, drivers, managedGrowattID)
	reserved, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := reserved.Addr().String()
	if err := reserved.Close(); err != nil {
		t.Fatal(err)
	}
	certs, dir, battery := newM2MTLSCertificates(t), t.TempDir(), growattProductionConfig()
	cfg := ebusgateway.Config{
		ModbusTCPConfig: ebusgateway.ModbusTCPConfig{GrowattBMSRS485: battery},
		M2MGraphQL: ebusgateway.M2MGraphQLConfig{
			ListenAddr: address, ServerName: "m2m.gateway.test",
			ServerCertFile: certs.serverCertFile, ServerKeyFile: certs.serverKeyFile,
			AllowedAssets: []string{battery.AssetID},
		},
		PortalStorage: ebusgateway.PortalStorageConfig{
			SemanticEnabled: true, M2MURL: "https://" + address + "/graphql/m2m/v1", M2MServerName: "m2m.gateway.test",
			M2MCAFile:     certs.caFile,
			M2MClientCert: writeM2MPEM(t, dir, "client.pem", "CERTIFICATE", certs.goodClient.Certificate[0]),
			M2MClientKey:  writeM2MPEM(t, dir, "client-key.pem", "RSA PRIVATE KEY", x509.MarshalPKCS1PrivateKey(certs.goodClient.PrivateKey.(*rsa.PrivateKey))),
			AssetRef:      battery.AssetID,
		},
	}
	if err := cfg.ValidatePortalStorage(); err != nil {
		t.Fatal(err)
	}
	runtime, err := newM2MGraphQLRuntimeWithRoutes(cfg, bindings, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = runtime.Close() })
	read, err := newPortalStorageClient(cfg.PortalStorage)
	if err != nil {
		t.Fatal(err)
	}
	response, err := read(context.Background())
	if err != nil || strings.Contains(string(response.Body), `"errors"`) || !strings.Contains(string(response.Body), string(managedInstanceAsset(managedGrowattID))) {
		t.Fatalf("storage response = %s, %v", response.Body, err)
	}
	if got := observed.Load(); got != 1 {
		t.Fatalf("%d battery observations; want 1", got)
	}
	if raw, ok := bindings.storageCurrentRead(cfg)(context.Background(), "asset:other"); ok {
		t.Fatalf("another asset returned %s", raw)
	}
	cfg.ModbusTCPConfig.GrowattBMSRS485.Enabled = false
	if raw, ok := bindings.storageCurrentRead(cfg)(context.Background(), battery.AssetID); ok {
		t.Fatalf("the asset of a disabled block returned %s", raw)
	}
}

// TestTransportMetricsFollowTheDriverText: the answer ends with the driver's
// own text, and the text leaves with the composed surface.
func TestTransportMetricsFollowTheDriverText(t *testing.T) {
	const text = "# TYPE synthetic_transport_events_total counter\nsynthetic_transport_events_total{instance=\"one\"} 3\n"
	bindings := scriptedBindings(t, &scriptedDrivers{metrics: text}, managedChargerID)
	scrape := func() string {
		response := httptest.NewRecorder()
		newGatewayMetricsHandler(ebusgateway.NewBusObservabilityStore(ebusgateway.DefaultConfig()), nil).ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		return response.Body.String()
	}
	previous := gatewayComposedSurfaceState.Load()
	t.Cleanup(func() { gatewayComposedSurfaceState.Store(previous) })
	gatewayComposedSurfaceState.Store(nil)
	without := scrape()
	if strings.Contains(without, "synthetic_transport_events_total") {
		t.Fatal("the text appears without a composed host")
	}
	gatewayComposedSurfaceState.Store(&gatewayComposedSurface{declarations: bindings.declarations()})
	if got := scrape(); !strings.HasSuffix(got, text) || strings.Count(got, text) != 1 {
		t.Fatalf("metrics end with %q", got[max(0, len(got)-200):])
	}
}
