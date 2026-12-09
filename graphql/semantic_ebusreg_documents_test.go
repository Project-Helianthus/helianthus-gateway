package graphql

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"
	"time"
)

func TestRetainedDocumentsMatchTypedSetters(t *testing.T) {
	measure := 17.5
	tests := []struct {
		plane  string
		decode func(*testing.T, *LiveSemanticProvider, *LiveSemanticProvider)
	}{
		{"zones", func(t *testing.T, got, want *LiveSemanticProvider) {
			testRetainedDocument(t, "zones", []Zone{{ID: "2", Name: "synthetic zone"}}, got, want, (*LiveSemanticProvider).SetZones, (*LiveSemanticProvider).SetZonesFromCache, (*LiveSemanticProvider).Zones)
		}},
		{"dhw", func(t *testing.T, got, want *LiveSemanticProvider) {
			testRetainedDocument(t, "dhw", &DhwStatus{State: DhwState{CurrentTempC: &measure}}, got, want, (*LiveSemanticProvider).SetDHW, (*LiveSemanticProvider).SetDHWFromCache, (*LiveSemanticProvider).DHW)
		}},
		{"circuits", func(t *testing.T, got, want *LiveSemanticProvider) {
			testRetainedDocument(t, "circuits", []CircuitStatus{{Index: 2}}, got, want, (*LiveSemanticProvider).SetCircuits, (*LiveSemanticProvider).SetCircuitsFromCache, (*LiveSemanticProvider).Circuits)
		}},
		{"radio_devices", func(t *testing.T, got, want *LiveSemanticProvider) {
			testRetainedDocument(t, "radio_devices", []RadioDevice{{}}, got, want, (*LiveSemanticProvider).SetRadioDevices, (*LiveSemanticProvider).SetRadioDevicesFromCache, (*LiveSemanticProvider).RadioDevices)
		}},
		{"boiler_status", func(t *testing.T, got, want *LiveSemanticProvider) {
			testRetainedDocument(t, "boiler_status", &BoilerStatus{State: BoilerState{WaterPressureBar: &measure}}, got, want, (*LiveSemanticProvider).SetBoilerStatus, (*LiveSemanticProvider).SetBoilerStatusFromCache, (*LiveSemanticProvider).BoilerStatus)
		}},
		{"solar", func(t *testing.T, got, want *LiveSemanticProvider) {
			testRetainedDocument(t, "solar", &SolarStatus{CollectorTemperatureC: &measure}, got, want, (*LiveSemanticProvider).SetSolar, (*LiveSemanticProvider).SetSolarFromCache, (*LiveSemanticProvider).Solar)
		}},
		{"cylinders", func(t *testing.T, got, want *LiveSemanticProvider) {
			testRetainedDocument(t, "cylinders", []CylinderStatus{{Index: 2, TemperatureC: &measure}}, got, want, (*LiveSemanticProvider).SetCylinders, (*LiveSemanticProvider).SetCylindersFromCache, (*LiveSemanticProvider).Cylinders)
		}},
		{"function_module", func(t *testing.T, got, want *LiveSemanticProvider) {
			testRetainedDocument(t, "function_module", Fm5Interpretation{Mode: Fm5SemanticModeInterpreted, EvidenceRevision: "synthetic revision"}, got, want, (*LiveSemanticProvider).SetFM5Interpretation, (*LiveSemanticProvider).SetFM5InterpretationFromCache, (*LiveSemanticProvider).FM5Interpretation)
		}},
		{"schedules", func(t *testing.T, got, want *LiveSemanticProvider) {
			testRetainedDocument(t, "schedules", &ScheduleStatus{Programs: []ScheduleProgram{{Zone: 2}}}, got, want, (*LiveSemanticProvider).SetSchedules, (*LiveSemanticProvider).SetSchedules, (*LiveSemanticProvider).Schedules)
		}},
		{"adapter_hardware_info", func(t *testing.T, got, want *LiveSemanticProvider) {
			testRetainedDocument(t, "adapter_hardware_info", &AdapterHardwareInfo{FirmwareVersion: "synthetic"}, got, want, (*LiveSemanticProvider).SetAdapterHardwareInfo, (*LiveSemanticProvider).SetAdapterHardwareInfo, (*LiveSemanticProvider).AdapterHardwareInfo)
			identityAt := time.Date(2026, 1, 2, 3, 4, 5, 0, time.FixedZone("fixture", 3600))
			telemetryAt := identityAt.Add(time.Minute)
			doc, err := json.Marshal(AdapterHardwareInfo{LastIdentityQuery: &identityAt, LastTelemetryQuery: &telemetryAt})
			if err != nil {
				t.Fatal(err)
			}
			if err := got.ApplyRetainedDocument("adapter_hardware_info", false, doc); err != nil {
				t.Fatal(err)
			}
			info := got.AdapterHardwareInfo()
			if info == nil || info.LastIdentityQuery == nil || !info.LastIdentityQuery.Equal(identityAt) ||
				info.LastTelemetryQuery == nil || !info.LastTelemetryQuery.Equal(telemetryAt) {
				t.Fatalf("adapter query instants = %+v", info)
			}
		}},
	}
	for _, tc := range tests {
		t.Run(tc.plane, func(t *testing.T) { tc.decode(t, NewLiveSemanticProvider(), NewLiveSemanticProvider()) })
	}
}

func testRetainedDocument[T any](t *testing.T, plane string, value T, got, want *LiveSemanticProvider, live, cache func(*LiveSemanticProvider, T), read func(*LiveSemanticProvider) T) {
	t.Helper()
	doc, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	for _, fromCache := range []bool{true, false} {
		if fromCache {
			cache(want, value)
		} else {
			live(want, value)
		}
		if err := got.ApplyRetainedDocument(plane, fromCache, doc); err != nil {
			t.Fatal(err)
		}
		gotCache, gotLive := got.StartupEpochs()
		wantCache, wantLive := want.StartupEpochs()
		if !reflect.DeepEqual(read(got), read(want)) || gotCache != wantCache || gotLive != wantLive {
			t.Fatalf("from_cache=%t: got %#v at %d/%d, want %#v at %d/%d", fromCache, read(got), gotCache, gotLive, read(want), wantCache, wantLive)
		}
	}
}

func TestRetainedSystemDocumentMapsMeaningAndFailsClosed(t *testing.T) {
	provider := NewLiveSemanticProvider()
	doc := []byte(`{"State":{"OutdoorTemperatureDailyAverage":8.75},"Properties":{"FunctionModuleConfigurationCode":3},"Config":{"DhwBivalenceBound":{"ControllerAddress":21}}}`)
	if err := provider.ApplyRetainedDocument("system", true, doc); err != nil {
		t.Fatal(err)
	}
	got := provider.System()
	if got == nil || got.State.OutdoorTemperatureAvg24h == nil || *got.State.OutdoorTemperatureAvg24h != 8.75 ||
		got.Properties.ModuleConfigurationVR71 == nil || *got.Properties.ModuleConfigurationVR71 != 3 ||
		got.Config.DhwBivalenceBound == nil || got.Config.DhwBivalenceBound.ControllerAddress != 21 {
		t.Fatalf("system = %+v", got)
	}
	for _, plane := range []string{"system", "unknown"} {
		if err := provider.ApplyRetainedDocument(plane, false, []byte(`{"State":"invalid"}`)); err == nil {
			t.Fatalf("%s accepted an undeliverable document", plane)
		}
	}
	if !reflect.DeepEqual(provider.System(), got) {
		t.Fatal("an undeliverable document changed last-known state")
	}
	if err := provider.ApplyRetainedDocument("regulator_capability", false, []byte(`"unsupported"`)); err != nil {
		t.Fatal(err)
	}
}

func TestRetainedSystemDocumentKeepsBoundIdentity(t *testing.T) {
	provider := NewLiveSemanticProvider()
	fixtures := []string{
		`{"ControllerAddress":21,"ControllerRegistryIdentity":{"Valid":true,"Address":22,"Generation":7,"Manufacturer":"maker-a","DeviceID":"device-a","SoftwareVersion":"software-a","HardwareVersion":"hardware-a","SerialNumber":"fixture-a","MacAddress":"placeholder-a"}}`,
		`{"ControllerAddress":31,"ControllerRegistryIdentity":{"Valid":false,"Address":32,"Generation":8,"Manufacturer":"maker-b","DeviceID":"device-b","SoftwareVersion":"software-b","HardwareVersion":"hardware-b","SerialNumber":"fixture-b","MacAddress":"placeholder-b"}}`,
	}
	for i, fixture := range fixtures {
		var want ConfigBound
		var binding struct {
			ControllerAddress          byte
			ControllerRegistryIdentity json.RawMessage
		}
		if err := json.Unmarshal([]byte(fixture), &binding); err != nil {
			t.Fatal(err)
		}
		want.ControllerAddress = binding.ControllerAddress
		if err := json.Unmarshal(binding.ControllerRegistryIdentity, &want.ControllerRegistryIdentity); err != nil {
			t.Fatal(err)
		}
		doc := []byte(`{"Config":{"DhwBivalenceBound":` + fixture + `}}`)
		if err := provider.ApplyRetainedDocument("system", i == 0, doc); err != nil {
			t.Fatal(err)
		}
		status := provider.System()
		if status == nil || status.Config.DhwBivalenceBound == nil || *status.Config.DhwBivalenceBound != want {
			t.Fatalf("system bound after document %d = %+v, want %+v", i, status, want)
		}
	}
}

func TestPublishedDocumentsReachExistingHub(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	hub := NewBroadcastHub(nil)
	for _, test := range []struct {
		plane     string
		payload   any
		subscribe func(context.Context) (chan interface{}, error)
	}{
		{"zone", Zone{}, hub.SubscribeZones},
		{"dhw", &DhwStatus{}, hub.SubscribeDHW},
		{"energy", &EnergyTotals{}, hub.SubscribeEnergy},
		{"boiler_status", &BoilerStatus{}, hub.SubscribeBoiler},
		{"radio_devices", []RadioDevice{{}}, hub.SubscribeRadioDevices},
	} {
		t.Run(test.plane, func(t *testing.T) {
			stream, err := test.subscribe(ctx)
			if err != nil {
				t.Fatal(err)
			}
			doc, err := json.Marshal(test.payload)
			if err != nil {
				t.Fatal(err)
			}
			if err := hub.PublishDocument(test.plane, doc); err != nil {
				t.Fatal(err)
			}
			select {
			case got := <-stream:
				if !reflect.DeepEqual(got, test.payload) {
					t.Fatalf("publication = %#v; want %#v", got, test.payload)
				}
			case <-ctx.Done():
				t.Fatal("hub did not publish the document")
			}
		})
	}
}
