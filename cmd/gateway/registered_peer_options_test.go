package main

import (
	"encoding/json"
	"errors"
	"flag"
	"maps"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

func TestRegisteredPeerOptions(t *testing.T) {
	var fixture struct {
		Kind, OperatorSocketFlag string
		AddonArgs                []string
		AddonOptions             map[string]any
		Cases                    []struct {
			Name, Refusal  string
			Addon, Enabled bool
			Args           []string
			Options        map[string]any
		}
	}
	stateRoot := filepath.Join(t.TempDir(), "peer-state")
	raw := readHostDeclarations(t, "peer-options.json")
	replacer := strings.NewReplacer("${stateRoot}", stateRoot, "${interface}", peerLoopbackInterface(t))
	if err := json.Unmarshal([]byte(replacer.Replace(string(raw))), &fixture); err != nil {
		t.Fatal(err)
	}
	factories := gatewayDriverFactories()
	index := slices.IndexFunc(factories, func(factory driver.Factory) bool {
		return slices.Contains(factory.Descriptor().Kinds, driver.DriverKind(fixture.Kind))
	})
	if index < 0 {
		t.Fatalf("no registered factory for %q", fixture.Kind)
	}
	factory := factories[index]
	binder, ok := factory.(interface {
		BindFlags(*flag.FlagSet) func() (bool, driver.Config)
	})
	if !ok {
		t.Fatalf("registered factory for %q does not bind flags", fixture.Kind)
	}
	for _, tc := range fixture.Cases {
		t.Run(tc.Name, func(t *testing.T) {
			args := tc.Args
			want := tc.Options
			if tc.Addon {
				args = append(slices.Clone(fixture.AddonArgs), args...)
				want = maps.Clone(fixture.AddonOptions)
				maps.Copy(want, tc.Options)
			}
			_, gatewayFlags := parseGatewayFlagSet(t, args...)
			factoryFlags := flag.NewFlagSet("registered-peer", flag.ContinueOnError)
			readOptions := binder.BindFlags(factoryFlags)
			if gatewayFlags.Lookup(fixture.OperatorSocketFlag) == nil || factoryFlags.Lookup(fixture.OperatorSocketFlag) != nil {
				t.Fatalf("the gateway must own %s", fixture.OperatorSocketFlag)
			}
			if err := factoryFlags.Parse(args); err != nil {
				t.Fatal(err)
			}
			if factoryFlags.NArg() != 0 || gatewayFlags.NArg() != 0 {
				t.Fatalf("unparsed arguments: factory=%v gateway=%v", factoryFlags.Args(), gatewayFlags.Args())
			}
			enabled, options := readOptions()
			var operands map[string]any
			if err := json.Unmarshal(options.Options, &operands); err != nil {
				t.Fatal(err)
			}
			for key, value := range want {
				if !reflect.DeepEqual(operands[key], value) {
					t.Errorf("driver option %s = %#v, want %#v", key, operands[key], value)
				}
			}
			if enabled != tc.Enabled || options.Enabled != tc.Enabled {
				t.Fatalf("driver enablement = (%t, %t), want %t", enabled, options.Enabled, tc.Enabled)
			}
			peer := gatewayHostInstance{
				Kind: fixture.Kind, Instance: "peer-fixture", Enabled: enabled,
				Transport: options.Transport, Options: options.Options,
			}
			assertRegisteredPeerPlan(t, factory, factories, peer, tc.Refusal)
			if _, err := os.Stat(stateRoot); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("planning touched the peer state root: %v", err)
			}
		})
	}
}

func assertRegisteredPeerPlan(t *testing.T, factory driver.Factory, factories []driver.Factory, peer gatewayHostInstance, refusal string) {
	t.Helper()
	if refusal != "" {
		_, err := factory.Plan(driver.Config{
			Instance: peer.Instance, Enabled: peer.Enabled, Transport: peer.Transport, Options: peer.Options,
		})
		if err == nil || !strings.Contains(err.Error(), refusal) {
			t.Fatalf("plan refusal = %v, want %q", err, refusal)
		}
		instances, refused := configuredHostInstances([]gatewayHostInstance{peer}, nil)
		if len(instances) != 0 || len(refused) != 1 || refused[0].id != declaredHostStatusID(hostInstanceRef(peer)) {
			t.Fatalf("invalid host input yielded %d instances and %v refusals", len(instances), refused)
		}
		return
	}
	instances, refused := configuredHostInstances([]gatewayHostInstance{peer}, nil)
	if len(instances) != 1 || len(refused) != 0 {
		t.Fatalf("valid host input yielded %d instances and %v refusals", len(instances), refused)
	}
	host := openPlannedHostForTest(t, instances, factories...)
	ref := hostInstanceRef(peer).String()
	var wantEnabled []string
	if peer.Enabled {
		wantEnabled = []string{ref}
	}
	if planned, enabled, unmatched := host.planned(), enabledHostRefs(host), host.Unmatched(); !slices.Equal(planned, []string{ref}) || !slices.Equal(enabled, wantEnabled) || len(unmatched) != 0 {
		t.Fatalf("planned = %v, enabled = %v, unmatched = %v, want %v planned and %v enabled", planned, enabled, unmatched, ref, wantEnabled)
	}
	t.Logf("%s planned with enabled=%t", ref, peer.Enabled)
}

func peerLoopbackInterface(t *testing.T) string {
	t.Helper()
	interfaces, err := net.Interfaces()
	if err != nil {
		t.Fatal(err)
	}
	for _, iface := range interfaces {
		if iface.Flags&net.FlagLoopback == 0 {
			continue
		}
		addresses, err := iface.Addrs()
		if err != nil {
			t.Fatal(err)
		}
		for _, address := range addresses {
			if ip, _, err := net.ParseCIDR(address.String()); err == nil && ip.Equal(net.IPv4(127, 0, 0, 1)) {
				return iface.Name
			}
		}
	}
	t.Fatal("local IPv4 loopback interface is required for peer planning")
	return ""
}
