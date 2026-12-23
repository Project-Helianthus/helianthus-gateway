package main

import (
	"context"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"errors"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/drivermanager"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/m2mgraphql"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-gateway/portal"
	"github.com/Project-Helianthus/helianthus-gateway/portal/catalogv1"
	"github.com/Project-Helianthus/helianthus-gateway/portal/contributionv1"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/projection"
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
	bindings := &managedSidecarBindings{}
	if domains := bindings.semanticMetrics(ebusgateway.Config{}); len(domains) != 0 {
		t.Fatalf("disabled domains registered: %#v", domains)
	}
	// Each option selects its own domain.
	for name, cfg := range map[string]ebusgateway.Config{
		"pv":      {ModbusTCPConfig: ebusgateway.ModbusTCPConfig{Enabled: true}},
		"storage": {ModbusTCPConfig: ebusgateway.ModbusTCPConfig{GrowattBMSRS485: ebusgateway.GrowattBMSRS485Config{Enabled: true}}},
		"evse":    {PrometheusEVSEEnabled: true},
	} {
		if domains := bindings.semanticMetrics(cfg); len(domains) != 1 || domains[0].Name != name || domains[0].Available {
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
	// starts replaces the publication an instance makes at its start.
	starts  map[runtimecontrol.DriverID]func(context.Context, driver.Session) error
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
	if start := i.drivers.starts[id]; start != nil {
		if err := start(ctx, session); err != nil {
			return err
		}
	} else if !i.drivers.silent[id] {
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

// The recorded outputs. testdata/characterization holds what the surfaces
// served before the drivers owned the endpoints. Resource identities and times
// may differ from them; items, outcomes, losses, units, fact states and values
// may not.

func recordedFile(t *testing.T, name string) []byte {
	t.Helper()
	body, err := os.ReadFile("testdata/characterization/" + name)
	if err != nil {
		t.Fatal(err)
	}
	return body
}

type recordedCurrent struct {
	Snapshot   semreg.Snapshot
	Evaluation semreg.EvaluationView
	Selections []semreg.Selection
	Projection projection.ProjectionReport
}

// decodeRecordedCurrent reads one typed current from the answer of the tool or
// of the machine interface.
func decodeRecordedCurrent(t *testing.T, body []byte) recordedCurrent {
	t.Helper()
	var answer struct {
		Result struct{ Content []struct{ Text string } }
		Data   map[string]json.RawMessage
	}
	if err := json.Unmarshal(body, &answer); err != nil {
		t.Fatal(err)
	}
	if len(answer.Result.Content) == 1 {
		return decodeRecordedCurrent(t, []byte(answer.Result.Content[0].Text))
	}
	encoded, err := json.Marshal(answer.Data)
	if len(answer.Data) == 1 {
		for _, named := range answer.Data {
			encoded = named
		}
	}
	if err != nil {
		t.Fatal(err)
	}
	var current recordedCurrent
	if err := json.Unmarshal(encoded, &current); err != nil || current.Snapshot.SnapshotID == "" {
		t.Fatalf("no current in %.300s: %v", body, err)
	}
	return current
}

// entries lists what a consumer reads from the current, without identities and
// times.
func (c recordedCurrent) entries(t *testing.T) map[string]string {
	t.Helper()
	out := map[string]string{}
	put := func(name string, value any) {
		encoded, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		if _, twice := out[name]; twice {
			t.Fatalf("%s is listed twice", name)
		}
		out[name] = string(encoded)
	}
	put("manifest", c.Projection.Manifest)
	parts, facts := h08Parts(c.Snapshot), map[semreg.CandidateID]string{}
	for _, envelope := range c.Snapshot.Facts {
		for _, candidate := range envelope.Candidates {
			facts[candidate.CandidateID] = h08FactName(parts, envelope.Key)
		}
	}
	for name, value := range h08Published(t, c.Snapshot) {
		put("fact "+name, value)
	}
	for _, fact := range c.Evaluation.Facts {
		put("state "+facts[fact.CandidateID], []any{fact.Freshness, fact.EffectiveAvailability})
	}
	for _, item := range c.Projection.Dispositions {
		sources := []string{}
		for _, key := range item.SourceKeys {
			sources = append(sources, h08FactName(parts, key))
		}
		put("item "+string(item.ItemID), []any{item.Kind, item.Outcome, item.Reason, item.Loss, sources})
	}
	for _, selection := range c.Selections {
		put("selection "+h08FactName(parts, selection.Key), selection.PolicyID)
	}
	for _, service := range c.Snapshot.Services {
		name := "service " + string(service.Definition.ID)
		if out[name] == "" { // one instance for each phase
			put(name, []any{service.Definition, service.Qualification, service.Availability})
		}
	}
	for _, capability := range c.Snapshot.Capabilities {
		name := "capability " + string(capability.Definition.ID)
		if out[name] == "" {
			put(name, []any{capability.Definition, capability.Qualification, capability.Availability, capability.Constraints})
		}
	}
	return out
}

// accepted names the two ways in which a photovoltaic current differs from its
// recording. The registered driver maps further native states to generating and
// the cut does not name the native one, so the loss text names none. Each key
// has one candidate and the host read has no presentation policy, so no
// selection is stated.
func (c recordedCurrent) accepted() map[string]string {
	out := map[string]string{}
	for _, item := range c.Projection.Dispositions {
		if item.ItemID == "projection.gateway.pv.inverter.operating_state" {
			out["item "+string(item.ItemID)] = `["fact","transformed",null,[{"kind":"symbol","source_items":["inverter.operating_state"],"description":"symbol: native operating state mapped to generating","reversible":false}],["pv.status.operating pv.dimension.inverter"]]`
		}
	}
	for _, selection := range c.Selections {
		out["selection "+h08FactName(nil, selection.Key)] = ""
	}
	return out
}

// compareRecordedCurrent requires every recorded entry in the served current.
// The driver may publish more. An entry of accepted differs from the recording
// in exactly the way it states; an empty text means that the entry is absent.
func compareRecordedCurrent(t *testing.T, name string, recorded, served recordedCurrent, want int, accepted map[string]string) {
	t.Helper()
	before, now := recorded.entries(t), served.entries(t)
	if len(before) != want {
		t.Errorf("%s: %d recorded entries; want %d", name, len(before), want)
	}
	for key, value := range before {
		expected, named := accepted[key]
		if !named {
			expected = value
		} else if expected == value {
			t.Errorf("%s: %s does not differ from the recording", name, key)
		}
		if now[key] != expected {
			t.Errorf("%s: %s\n  served   %s\n  expected %s\n  recorded %s", name, key, now[key], expected, value)
		}
	}
	for key := range accepted {
		if _, ok := before[key]; !ok {
			t.Errorf("%s: %s is not recorded", name, key)
		}
	}
}

// republish publishes the facts, services and capabilities of a recorded
// snapshot again, received now, for the given resources. identities replaces
// recorded identity texts that are not resources of the host.
func republish(recorded semreg.Snapshot, identities map[string]semreg.ResourceID, resources ...semreg.Resource) func(context.Context, driver.Session) error {
	return func(ctx context.Context, session driver.Session) error {
		tx, err := session.Publisher().Begin(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Abort(ctx) }()
		now := time.Now()
		wall := surfaceTime(now)
		wall.ClockID = "wall.utc"
		mono := semreg.MonotonicPoint{ClockEpochID: "clock:recorded", Nanoseconds: "1000000000"}
		source := recorded.Sources[0]
		source.SourceID, source.SourceEpochID, source.StartedAt = "", "", surfaceTime(now.Add(-time.Second))
		binding, link := recorded.Bindings[0], semreg.IdentityLink{State: semreg.LinkQualified, Revision: "1"}
		link.BindingID, link.Resource, link.Basis = binding.BindingID, &resources[0].ResourceID, resources[0].Anchor.Evidence
		batch := semreg.PublicationBatch{SourceUpserts: []semreg.SourceDescriptor{source}, ResourceUpserts: resources, IdentityLinkUpserts: []semreg.IdentityLink{link},
			BindingUpserts: []semreg.NativeBinding{{BindingID: binding.BindingID, NativeResource: binding.NativeResource, State: semreg.BindingCurrent, Revision: "1"}}}
		epoch, generation, stamped := semreg.SourceEpochID("placeholder"), semreg.Uint64("1"), semreg.SourceID("placeholder")
		for _, envelope := range recorded.Facts {
			for _, candidate := range envelope.Candidates {
				candidate.Key.Dimensions = slices.Clone(candidate.Key.Dimensions)
				for i, dimension := range candidate.Key.Dimensions {
					if resource, ok := identities[*dimension.Value.Text]; ok {
						text := string(resource)
						candidate.Key.Dimensions[i].Value.Text = &text
					}
				}
				candidate.Times = semreg.Times{ReceivedAt: wall, ReceiptMonotonic: mono, EvaluatedAt: wall, EvaluateMonotonic: mono}
				candidate.SourceEpochID, candidate.DriverGeneration, candidate.Revision = &epoch, &generation, "1"
				candidate.Origin.SourceID, candidate.Origin.SourceEpochID = &stamped, &epoch
				batch.FactUpserts = append(batch.FactUpserts, candidate)
			}
		}
		for _, service := range recorded.Services {
			if service.Resource == nil {
				subject := identities[string(service.Definition.ID)]
				service.Resource = &subject
			}
			service.AssetID, service.SourceEpochID, service.DriverGeneration, service.Revision = "", "", "", "1"
			batch.ServiceUpserts = append(batch.ServiceUpserts, service)
		}
		for _, capability := range recorded.Capabilities {
			capability.AssetID, capability.SourceEpochID, capability.DriverGeneration, capability.Revision = "", "", "", "1"
			batch.CapabilityUpserts = append(batch.CapabilityUpserts, capability)
		}
		if err := tx.Stage(batch); err != nil {
			return err
		}
		return tx.Commit(ctx)
	}
}

// recordedBattery publishes a recorded battery publication again.
func recordedBattery(snapshot semreg.Snapshot) func(context.Context, driver.Session) error {
	resource := snapshot.Resources[0]
	resource.Revision = "1"
	return republish(snapshot, nil, resource)
}

// recordedCharger publishes a recorded charger publication again. The recording
// names no resources: the station, its EVSE and its connector are added.
func recordedCharger(snapshot semreg.Snapshot) func(context.Context, driver.Session) error {
	evidence := []semreg.EvidenceRef{surfaceEvidence("charger")}
	resource := func(kind string, class semreg.AnchorClass, parent semreg.ResourceID) semreg.Resource {
		slot := kind
		out := semreg.Resource{ResourceID: semreg.ResourceID("resource:recorded:" + kind), Kind: semreg.DefinitionID("resource." + kind), State: semreg.ResourceCurrent, Revision: "1",
			Anchor: semreg.ResourceAnchor{Class: class, Basis: semreg.AnchorOperatorSlot, Slot: &slot, Evidence: evidence},
			Origin: semreg.OriginRef{Kind: semreg.OriginOperator, OriginID: semreg.OriginID("origin:operator:" + kind), Evidence: evidence}}
		if parent != "" {
			out.Anchor.Parent = &parent
		}
		return out
	}
	station := resource("charging_station", semreg.AnchorEquipment, "")
	evse := resource("evse", semreg.AnchorComponent, station.ResourceID)
	connector := resource("connector", semreg.AnchorComponent, evse.ResourceID)
	return republish(snapshot, map[string]semreg.ResourceID{
		"evse-a": evse.ResourceID, "evse.service.evse": evse.ResourceID,
		"connector-a": connector.ResourceID, "evse.service.connector": connector.ResourceID,
	}, station, connector, evse)
}

// recordedDrivers runs the registered driver for the photovoltaic endpoint and
// the scripted one for the two serial instances, whose real endpoints open on
// Linux alone.
type recordedDrivers struct {
	*scriptedDrivers
	registered driver.Factory
}

func (d recordedDrivers) Plan(config driver.Config) ([]driver.InstancePlan, error) {
	if config.Instance == string(managedSunSpecID) {
		return d.registered.Plan(config)
	}
	return d.scriptedDrivers.Plan(config)
}

func (d recordedDrivers) Construct(ctx context.Context, plan driver.InstancePlan) (driver.Instance, error) {
	if plan.Instance == driver.InstanceKey(managedSunSpecID) {
		return d.registered.Construct(ctx, plan)
	}
	return d.scriptedDrivers.Construct(ctx, plan)
}

// recordedHost serves the three recorded sources from one host.
type recordedHost struct {
	bindings      *managedSidecarBindings
	contributions *gatewayPortalCatalogContributions
	cfg           ebusgateway.Config
}

func openRecordedHost(t *testing.T, battery, charger semreg.Snapshot) recordedHost {
	t.Helper()
	peer := h08ServePeer(t, "127.0.0.1:0")
	peer.image = recordedPVImage()
	cfg := ebusgateway.DefaultConfig()
	cfg.ModbusTCPConfig = withSerialBlocks(ebusgateway.ModbusTCPConfig{Enabled: true, Endpoint: peer.endpoint(), DialTimeout: time.Second})
	composed := composeModbusHost(cfg.ModbusTCPConfig, nil, h08Selected)
	if len(composed.instances) != 3 || len(composed.refused) != 0 {
		t.Fatalf("composition = %+v", composed)
	}
	var answer atomic.Value
	answer.Store(batteryObservation(true))
	factories := gatewayDriverFactories()
	registered := slices.IndexFunc(factories, func(factory driver.Factory) bool {
		return slices.Contains(factory.Descriptor().Kinds, driver.DriverKind(managedHostKind()))
	})
	drivers := recordedDrivers{registered: factories[registered], scriptedDrivers: &scriptedDrivers{surfaceDriverFactory: newSurfaceDriverFactory(false),
		methods: map[runtimecontrol.DriverID]map[string]scriptedMethod{managedGrowattID: scriptedAnswer("observe-growatt-storage", &answer)},
		starts:  map[runtimecontrol.DriverID]func(context.Context, driver.Session) error{managedGrowattID: recordedBattery(battery), managedChargerID: recordedCharger(charger)}}}
	host := openPlannedHostForTest(t, composed.instances, drivers)
	if err := host.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	contributions, err := newGatewayPortalCatalogContributions()
	if err != nil {
		t.Fatal(err)
	}
	contributions.bindHostTree(host.site.Tree())
	publishHostPortalDescriptors(contributions, composed)
	served := recordedHost{bindings: &managedSidecarBindings{host: host, sidecars: &managedSidecars{hostInstances: composed.instances}}, contributions: contributions, cfg: cfg}
	m06Wait(t, func() bool {
		for _, pack := range []contributionv1.PackRef{hostPVPack, hostStoragePack, hostEVSEPack} {
			currents, err := hostSemanticCurrents(context.Background(), host.site.Tree(), pack, time.Now)
			if err != nil || len(currents) != 1 || len(currents[0].Snapshot.Facts) == 0 {
				return false
			}
		}
		return true
	})
	return served
}

// tool answers one typed tool call.
func (h recordedHost) tool(t *testing.T, name string) recordedCurrent {
	t.Helper()
	server, err := mcp.NewServer(emptyMCPRegistry{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	mcp.RegisterModbusV1Tools(server, newHostModbusMCPProvider(h.bindings, h.cfg.ModbusTCPConfig))
	arguments := []byte("{}")
	if name == mcp.SemanticV1PVCurrentGetTool {
		var held struct {
			ProfileID string `json:"profile_id"`
			SampleID  string `json:"sample_id"`
		}
		if err := h.bindings.nativeRead(context.Background(), managedSunSpecID, "read-profile-observation", struct{}{}, &held); err != nil {
			t.Fatal(err)
		}
		if arguments, err = json.Marshal(held); err != nil {
			t.Fatal(err)
		}
	}
	return decodeRecordedCurrent(t, characterizationMCPCall(t, server.Handler(), name, string(arguments)))
}

// machine answers one typed read of the machine interface. The caller makes the
// certificates before it opens the host, because a slow key generation would
// otherwise age the telemetry past its freshness.
func (h recordedHost) machine(t *testing.T, certs m2mTLSCertificates, asset string, read func(*m2mgraphql.Client, context.Context) (m2mgraphql.Response, error)) recordedCurrent {
	t.Helper()
	dir, cfg := t.TempDir(), h.cfg
	cfg.M2MGraphQL = ebusgateway.M2MGraphQLConfig{ListenAddr: "127.0.0.1:0", ServerName: "m2m.gateway.test",
		ServerCertFile: certs.serverCertFile, ServerKeyFile: certs.serverKeyFile, AllowedAssets: []string{asset}}
	runtime, err := newM2MGraphQLRuntimeWithRoutes(cfg, h.bindings, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = runtime.Close() })
	client, err := m2mgraphql.NewClient(m2mgraphql.ClientConfig{
		URL: "https://" + runtime.Addr() + "/graphql/m2m/v1", ServerName: "m2m.gateway.test", CAFile: certs.caFile, AssetRef: asset,
		ClientCertFile: writeM2MPEM(t, dir, "client.pem", "CERTIFICATE", certs.goodClient.Certificate[0]),
		ClientKeyFile:  writeM2MPEM(t, dir, "client-key.pem", "RSA PRIVATE KEY", x509.MarshalPKCS1PrivateKey(certs.goodClient.PrivateKey.(*rsa.PrivateKey))),
	})
	if err != nil {
		t.Fatal(err)
	}
	response, err := read(client, context.Background())
	if err != nil || strings.Contains(string(response.Body), `"errors"`) {
		t.Fatalf("machine read = %s, %v", response.Body, err)
	}
	return decodeRecordedCurrent(t, response.Body)
}

// TestHostKeepsTheRecordedCurrents compares every recorded typed current with
// the answer of the same tool or machine read. The photovoltaic values come
// from the registered driver over TCP; the battery and the charger publication
// is the recorded one, published again.
func TestHostKeepsTheRecordedCurrents(t *testing.T) {
	battery, charger := decodeRecordedCurrent(t, recordedFile(t, "m2m/storage.json")), decodeRecordedCurrent(t, recordedFile(t, "m2m/evse.json"))
	certs := newM2MTLSCertificates(t)
	host := openRecordedHost(t, battery.Snapshot, charger.Snapshot)
	serial := host.cfg.ModbusTCPConfig
	for name, tc := range map[string]struct {
		served  recordedCurrent
		entries int
	}{
		"m2m/pv.json":                {host.machine(t, certs, string(managedInstanceAsset(managedSunSpecID)), (*m2mgraphql.Client).Current), 54},
		"consumers/mcp_pv.json":      {host.tool(t, mcp.SemanticV1PVCurrentGetTool), 54},
		"m2m/storage.json":           {host.machine(t, certs, serial.GrowattBMSRS485.AssetID, (*m2mgraphql.Client).StorageCurrent), 23},
		"consumers/mcp_storage.json": {host.tool(t, mcp.SemanticV1GrowattStorageCurrentGetTool), 23},
		"m2m/evse.json":              {host.machine(t, certs, serial.TeslaGen3HSC.AssetID, (*m2mgraphql.Client).EVSECurrent), 11},
		"consumers/mcp_evse.json":    {host.tool(t, mcp.SemanticV1EVSECurrentGetTool), 11},
	} {
		recorded := decodeRecordedCurrent(t, recordedFile(t, name))
		compareRecordedCurrent(t, name, recorded, tc.served, tc.entries, recorded.accepted())
	}
}

// TestHostKeepsTheRecordedWithheldItems: the soft starting state of the battery
// is withheld with the recorded loss. The cut states no reason for a charger
// limit the driver does not hold, so that item is absent instead of withheld.
func TestHostKeepsTheRecordedWithheldItems(t *testing.T) {
	battery, charger := decodeRecordedCurrent(t, recordedFile(t, "growatt_first_incarnation/mcp_publish4.json")), decodeRecordedCurrent(t, recordedFile(t, "tesla_owner_first_incarnation/mcp_sequence3.json"))
	publication := battery.Snapshot
	publication.Facts = slices.Clone(publication.Facts)
	direction := publication.Facts[0]
	direction.Key.FactID = "storage.status.charge_direction"
	candidate := direction.Candidates[0]
	candidate.Key, candidate.CandidateID = direction.Key, "candidate:recorded:direction"
	candidate.Value = &semreg.Value{Kind: semreg.ValueSymbol, Symbol: &semreg.Symbol{Namespace: direction.Key.FactID, Token: "starting", Known: true}}
	direction.Candidates = []semreg.FactCandidate{candidate}
	publication.Facts = append(publication.Facts, direction)
	host := openRecordedHost(t, publication, charger.Snapshot)
	compareRecordedCurrent(t, "soft starting", battery, host.tool(t, mcp.SemanticV1GrowattStorageCurrentGetTool), 21, nil)
	compareRecordedCurrent(t, "no allocated limit", charger, host.tool(t, mcp.SemanticV1EVSECurrentGetTool), 9, map[string]string{"item evse.limit.allocated_current": ""})
}

// TestScrapeKeepsTheRecordedSeries compares every recorded semantic series of
// the three domains, except the evidence age, which is a time.
func TestScrapeKeepsTheRecordedSeries(t *testing.T) {
	battery, charger := decodeRecordedCurrent(t, recordedFile(t, "m2m/storage.json")), decodeRecordedCurrent(t, recordedFile(t, "m2m/evse.json"))
	host := openRecordedHost(t, battery.Snapshot, charger.Snapshot)
	recorded := string(recordedFile(t, "consumers/prometheus_semantic.txt"))
	rendered := ebusgateway.RenderSemanticPrometheus(hostSemanticDomains(context.Background(), host.bindings.hostTree(), []contributionv1.PackRef{hostPVPack, hostStoragePack, hostEVSEPack}, time.Now), time.Now())
	compared := map[string]int{}
	for _, metric := range []string{"projection_available", "projection_item", "projection_loss", "fact_state", "fact_value", "open_conflicts"} {
		served := h08Series(rendered, "helianthus_semantic_"+metric)
		for labels, value := range h08Series(recorded, "helianthus_semantic_"+metric) {
			compared[metric]++
			if !slices.Equal(served[labels], value) {
				t.Errorf("%s{%s} = %q; recorded %q", metric, labels, served[labels], value)
			}
		}
	}
	if want := map[string]int{"projection_available": 3, "projection_item": 23, "projection_loss": 10, "fact_state": 20, "fact_value": 18, "open_conflicts": 20}; !maps.Equal(compared, want) {
		t.Errorf("compared series = %v; want %v", compared, want)
	}
	if strings.Contains(rendered, "\nhelianthus_semantic_render_overflow ") {
		t.Errorf("the scrape dropped input:\n%s", rendered)
	}
}

// TestPortalKeepsTheRecordedCatalog compares the recorded Portal capture and
// catalog with those of the host.
func TestPortalKeepsTheRecordedCatalog(t *testing.T) {
	battery, charger := decodeRecordedCurrent(t, recordedFile(t, "m2m/storage.json")), decodeRecordedCurrent(t, recordedFile(t, "m2m/evse.json"))
	host := openRecordedHost(t, battery.Snapshot, charger.Snapshot)
	source := newGatewayPortalCatalogSource(host.contributions).(*gatewayPortalCatalogSource)
	resources, fields, diagnostics, err := source.CaptureDiagnostics(time.Now)
	// The recorded battery publication has no read capability, so it had no row.
	if err != nil || len(diagnostics) != 1 || diagnostics[0].DriverID != "storage.primary" || diagnostics[0].Reason != "capability_unbound" {
		t.Fatalf("diagnostics = %+v, %v", diagnostics, err)
	}
	composer, err := host.contributions.composer(source)
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := composer.Catalog()
	if err != nil {
		t.Fatal(err)
	}
	var capture struct {
		Fields    []catalogv1.Field
		Resources []catalogv1.Resource
	}
	var recorded catalogv1.Catalog
	for name, value := range map[string]any{"portal_source_capture.json": &capture, "portal_catalog.json": &recorded} {
		if err := json.Unmarshal(recordedFile(t, "consumers/"+name), value); err != nil {
			t.Fatal(err)
		}
	}
	if !reflect.DeepEqual(catalog.Domains, recorded.Domains) || !reflect.DeepEqual(catalog.Contributions, recorded.Contributions) || !reflect.DeepEqual(catalog.Descriptors, recorded.Descriptors) || len(recorded.Descriptors) != 3 {
		t.Errorf("catalog domains = %+v\ncontributions = %+v\ndescriptors = %+v", catalog.Domains, catalog.Contributions, catalog.Descriptors)
	}
	if len(fields) != len(capture.Fields) || len(catalog.Fields) != len(recorded.Fields) || len(catalog.Actions) != len(recorded.Actions) || len(catalog.Quarantines) != len(recorded.Quarantines) {
		t.Errorf("fields = %+v, catalog = %+v", fields, catalog)
	}
	current := func(source catalogv1.Source) recordedCurrent {
		body, err := json.Marshal(map[string]any{"data": map[string]any{"snapshot": source.Snapshot, "evaluation": source.Evaluation, "selections": source.Selections, "projection": source.Projection}})
		if err != nil {
			t.Fatal(err)
		}
		return decodeRecordedCurrent(t, body)
	}
	for name, rows := range map[string][2][]catalogv1.Resource{"capture": {capture.Resources, resources}, "catalog": {recorded.Resources, catalog.Resources}} {
		before, served := rows[0], rows[1]
		if len(before) != 2 || len(served) != len(before) {
			t.Fatalf("%s: %d rows; recorded %d", name, len(served), len(before))
		}
		for i, old := range before {
			row, was := served[i], current(old.Source)
			compareRecordedCurrent(t, name+" "+row.ID, was, current(row.Source), map[string]int{"inverter": 54, "evse": 11}[old.ID], was.accepted())
			row.Source, old.Source = catalogv1.Source{}, catalogv1.Source{}
			if !reflect.DeepEqual(row, old) {
				t.Errorf("%s: row = %+v; recorded %+v", name, row, old)
			}
		}
	}
}

// TestBatteryLossesStayWithTheirFamily: the same facts from a source of another
// profile are exact, also in the starting direction.
func TestBatteryLossesStayWithTheirFamily(t *testing.T) {
	battery := decodeRecordedCurrent(t, recordedFile(t, "m2m/storage.json")).Snapshot
	outcomes := func(snapshot semreg.Snapshot) map[projection.ProjectionOutcome]int {
		counts := map[projection.ProjectionOutcome]int{}
		for _, item := range hostBatteryDispositions(snapshot, hostFactDispositions(snapshot, "storage")) {
			if err := item.Validate(); err != nil {
				t.Fatalf("%s: %v", item.ItemID, err)
			}
			if (item.Outcome == projection.ProjectionExact) != (len(item.Loss) == 0) {
				t.Errorf("%s is %s with %d losses", item.ItemID, item.Outcome, len(item.Loss))
			}
			counts[item.Outcome]++
		}
		return counts
	}
	starting := battery
	starting.Facts = slices.Clone(battery.Facts)
	state := slices.IndexFunc(starting.Facts, func(envelope semreg.FactEnvelope) bool { return envelope.Key.FactID == hostBatteryOperating })
	direction := starting.Facts[state]
	direction.Key.FactID = "storage.status.charge_direction"
	candidate := direction.Candidates[0]
	candidate.Value = &semreg.Value{Kind: semreg.ValueSymbol, Symbol: &semreg.Symbol{Namespace: direction.Key.FactID, Token: "starting", Known: true}}
	direction.Candidates = []semreg.FactCandidate{candidate}
	starting.Facts[state] = direction
	other := func(snapshot semreg.Snapshot) semreg.Snapshot {
		snapshot.Sources = slices.Clone(snapshot.Sources)
		snapshot.Sources[0].ProfileID = "profile.other"
		return snapshot
	}
	for name, tc := range map[string]struct {
		snapshot semreg.Snapshot
		want     map[projection.ProjectionOutcome]int
	}{
		"battery family": {battery, map[projection.ProjectionOutcome]int{projection.ProjectionTransformed: 4, projection.ProjectionExact: 3}},
		"starting":       {starting, map[projection.ProjectionOutcome]int{projection.ProjectionTransformed: 3, projection.ProjectionExact: 4, projection.ProjectionWithheld: 1}},
		"other family":   {other(battery), map[projection.ProjectionOutcome]int{projection.ProjectionExact: 7}},
		"other starting": {other(starting), map[projection.ProjectionOutcome]int{projection.ProjectionExact: 7}},
	} {
		if got := outcomes(tc.snapshot); !maps.Equal(got, tc.want) {
			t.Errorf("%s: outcomes = %v; want %v", name, got, tc.want)
		}
	}
}
