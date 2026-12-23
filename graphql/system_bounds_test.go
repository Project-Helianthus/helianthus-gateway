package graphql

import (
	"strings"
	"testing"

	"errors"
	ebuserrors "github.com/Project-Helianthus/helianthus-ebusgo/errors"
	"github.com/Project-Helianthus/helianthus-ebusreg/registry"
	vaillantsystem "github.com/Project-Helianthus/helianthus-ebusreg/vaillant/system"
	"github.com/Project-Helianthus/helianthus-gateway/internal/vaillant/systemconfig"
)

var (
	boundTestBASV0 = vaillantsystem.B524ControllerIdentity{EID: "BASV0", SoftwareRaw: "0217", HardwareRaw: "8803", APIVersion: "1", Revision: "1"}
	boundTestBASV2 = vaillantsystem.B524ControllerIdentity{EID: "BASV2", SoftwareRaw: "0507", HardwareRaw: "1704", APIVersion: "1", Revision: "1"}
)

func TestEncodeSystemConfigValueForControllerDHWBivalence(t *testing.T) {
	cases := []struct {
		name       string
		id         vaillantsystem.B524ControllerIdentity
		value      string
		wantErr    bool
		wantSubstr string
	}{
		{"BASV0 accepts 20", boundTestBASV0, "20", false, ""},
		{"BASV0 accepts -20", boundTestBASV0, "-20", false, ""},
		{"BASV0 rejects 21", boundTestBASV0, "21", true, "controller profile BASV0/SW0217/HW8803/API1.1 allows [-20, 20]"},
		{"BASV0 rejects 50", boundTestBASV0, "50", true, "allows [-20, 20]"},
		{"BASV0 rejects -21", boundTestBASV0, "-21", true, "allows [-20, 20]"},
		{"BASV2 falls to unmatched policy and accepts 20", boundTestBASV2, "20", false, ""},
		{"BASV2 accepts 21 under the unmatched policy", boundTestBASV2, "21", false, ""},
		{"BASV2 accepts 50 under the unmatched policy", boundTestBASV2, "50", false, ""},
		{"BASV2 rejects 51 under the unmatched policy", boundTestBASV2, "51", true, "conservative policy bound [-20, 50]"},
		{"unknown identity accepts 50", vaillantsystem.B524ControllerIdentity{}, "50", false, ""},
		{"unknown identity rejects 51", vaillantsystem.B524ControllerIdentity{}, "51", true, "conservative policy bound [-20, 50]"},
		{"unknown identity accepts 21", vaillantsystem.B524ControllerIdentity{}, "21", false, ""},
		{"unknown identity accepts 0", vaillantsystem.B524ControllerIdentity{}, "0", false, ""},
	}
	for _, tc := range cases {
		payload, spec, bound, err := systemconfig.EncodeSystemConfigValueForController(systemconfig.SystemConfigFieldDHWBivalencePoint, tc.value, tc.id)
		if bound == nil {
			t.Fatalf("%s: bound = nil; want the active bound for dhw_outdoor_bivalence_temperature_limit", tc.name)
		}
		if tc.wantErr {
			if err == nil {
				t.Errorf("%s: error = nil; want rejection (payload %x)", tc.name, payload)
				continue
			}
			if !errors.Is(err, ebuserrors.ErrInvalidPayload) {
				t.Errorf("%s: error %v does not wrap ErrInvalidPayload", tc.name, err)
			}
			if !strings.Contains(err.Error(), tc.wantSubstr) {
				t.Errorf("%s: error = %q; want substring %q", tc.name, err.Error(), tc.wantSubstr)
			}
			if payload != nil {
				t.Errorf("%s: rejected value still produced payload %x", tc.name, payload)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s: error = %v; want accepted", tc.name, err)
			continue
		}
		if len(payload) != 4 || spec.Group() != 0x00 || spec.Addr() != 0x0001 {
			t.Errorf("%s: payload=%x group=%#x addr=%#x; want 4-byte payload for GG00 RR0001", tc.name, payload, spec.Group(), spec.Addr())
		}
	}
}

func TestEncodeSystemConfigValueForControllerKeepsOtherSystemNumbers(t *testing.T) {
	// The other system numbers keep their fixed ranges for every identity and
	// carry no bound.
	identities := []vaillantsystem.B524ControllerIdentity{boundTestBASV0, boundTestBASV2, {}}
	cases := []struct {
		field string
		ok    []string
		bad   []string
	}{
		{"room_humidity_limit_maximum", []string{"30", "80"}, []string{"29", "81"}},
		{"heating_outdoor_bivalence_temperature_limit", []string{"-20", "30"}, []string{"-21", "31"}},
		{"heating_flow_temperature_setpoint_maximum_at_heat_pump_fault", []string{"20", "80"}, []string{"19", "81"}},
		{"dhw_flow_temperature_setpoint_maximum", []string{"15", "80"}, []string{"14", "81"}},
		{"installer_access_code", []string{"0", "999"}, []string{"1000"}},
	}
	for _, id := range identities {
		for _, tc := range cases {
			for _, value := range tc.ok {
				if _, _, bound, err := systemconfig.EncodeSystemConfigValueForController(tc.field, value, id); err != nil || bound != nil {
					t.Errorf("%s=%s id=%s: err=%v bound=%v; want accepted without a bound", tc.field, value, id.EID, err, bound)
				}
			}
			for _, value := range tc.bad {
				if _, _, bound, err := systemconfig.EncodeSystemConfigValueForController(tc.field, value, id); err == nil || bound != nil {
					t.Errorf("%s=%s id=%s: err=%v bound=%v; want rejected without a bound", tc.field, value, id.EID, err, bound)
				}
			}
		}
	}
	if got := systemconfig.SystemConfigFieldSpecs()["heating_outdoor_bivalence_temperature_limit"]; got.Min != -20 || got.Max != 30 {
		t.Fatalf("heating_outdoor_bivalence_temperature_limit spec changed: %+v", got)
	}
}

func TestSystemConfigFieldSpecDefaultIsConservative(t *testing.T) {
	// systemconfig.EncodeSystemConfigValue has no identity; it must never be wider than the
	// unmatched policy.
	if _, _, err := systemconfig.EncodeSystemConfigValue(systemconfig.SystemConfigFieldDHWBivalencePoint, "51"); err == nil {
		t.Fatal("identity-free encode accepted 51; want the released -20..50 default")
	}
	if _, _, err := systemconfig.EncodeSystemConfigValue(systemconfig.SystemConfigFieldDHWBivalencePoint, "50"); err != nil {
		t.Fatalf("identity-free encode rejected 50: %v", err)
	}
}

func TestDHWBivalenceBoundRegistrySnapshotConcurrentRegister(t *testing.T) {
	reg := registry.NewDeviceRegistry(nil)
	infos := []registry.DeviceInfo{
		{Address: 0x15, Manufacturer: "Vaillant", DeviceID: "BASV0", SoftwareVersion: "0217", HardwareVersion: "8803"},
		{Address: 0x15, Manufacturer: "Vaillant", DeviceID: "BASV2", SoftwareVersion: "0507", HardwareVersion: "1704"},
	}
	entry := reg.Register(infos[0])
	start, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		<-start
		for i := 0; i < 3000; i++ {
			if got := reg.Register(infos[i%len(infos)]); got != entry {
				t.Error("Register replaced the entry; test must exercise live entry updates")
				return
			}
		}
	}()
	defer func() { <-done }()
	close(start)
	for i := 0; i < 3000; i++ {
		identity := systemconfig.ControllerIdentityFromRegistry(reg)
		a, b := boundTestBASV0, boundTestBASV2
		a.APIVersion, a.Revision, b.APIVersion, b.Revision = "", "", "", ""
		if identity != a && identity != b {
			t.Fatalf("incoherent controller snapshot: %+v", identity)
		}
		bound := systemconfig.ResolveDHWBivalenceBound(identity)
		if bound != (ConfigBound{MinC: -20, MaxC: 50, Source: systemconfig.ConfigBoundSourceUnmatchedPolicy, Reason: systemconfig.ConfigBoundReasonUnknownProfile}) {
			t.Fatalf("bound = %+v; want conservative unmatched policy", bound)
		}
	}
}

func TestDHWBivalenceBoundRegistrySnapshotCanonicalPriority(t *testing.T) {
	reg := registry.NewDeviceRegistry(nil)
	for _, info := range []registry.DeviceInfo{
		{Address: 0x42, DeviceID: "off-canonical"},
		{Address: 0x35, DeviceID: "alternate"},
		{Address: 0x15, DeviceID: " basv0 ", SoftwareVersion: " 0217 ", HardwareVersion: " 8803 "},
	} {
		reg.Register(info)
	}
	want := vaillantsystem.B524ControllerIdentity{EID: "BASV0", SoftwareRaw: "0217", HardwareRaw: "8803"}
	if got := systemconfig.ControllerIdentityFromRegistry(reg); got != want {
		t.Fatalf("controller identity = %+v; want %+v", got, want)
	}
}
