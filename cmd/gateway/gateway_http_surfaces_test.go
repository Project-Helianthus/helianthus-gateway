package main

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/Project-Helianthus/helianthus-ebusreg/registry"
	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/graphql"
	"github.com/Project-Helianthus/helianthus-gateway/portal"
)

type httpSurfaceFixture struct {
	surface gatewayHTTPPortalSurface
}

func newHTTPSurfaceFixture(t *testing.T) httpSurfaceFixture {
	t.Helper()
	cfg := ebusgateway.DefaultConfig()
	cfg.GraphQLPath, cfg.SnapshotPath, cfg.SubscriptionPath, cfg.MCPPath = "/fixture/graphql", "/fixture/snapshot", "/fixture/subscriptions", "/fixture/mcp"
	cfg.PortalPV.SemanticEnabled, cfg.PortalStorage.SemanticEnabled = true, true
	cfg.PortalConfigRoot = t.TempDir()
	portalConfig := openGatewayPortalConfigRuntime(cfg)
	t.Cleanup(func() { _ = portalConfig.Close() })
	forwarded := func(context.Context) (portal.ForwardedResponse, error) {
		return portal.ForwardedResponse{Status: 204}, nil
	}
	return httpSurfaceFixture{surface: gatewayHTTPPortalSurface{
		cfg:                cfg,
		ebusProxyReadiness: func() string { return "READY" },
		busObservability:   newSyntheticHostStore(ebusgateway.DefaultConfig()),
		buildInfo:          gatewayBuildInfo{ReleaseVersion: "0.0.0-fixture", BuildID: "fixture-build"},
		portalConfig:       portalConfig,
		semanticPV:         forwarded,
		semanticStorage:    forwarded,
		storageAvailable:   true,
	}}
}

// httpSurfaceInlinePortalOptions is the Portal options literal that the HTTP
// server composed inline before the Portal surface had its own builder. It is
// the reference the named composition must reproduce.
func httpSurfaceInlinePortalOptions(s gatewayHTTPPortalSurface) portal.Options {
	cfg := s.cfg
	var getPortalBusObservability func() any
	if s.busObservability != nil {
		getPortalBusObservability = func() any {
			return s.busObservability.Snapshot().Summary
		}
	}
	opts := portal.Options{
		Config:                 s.portalConfig.callbacks(cfg, s.runtimeControl),
		GraphQLPath:            cfg.GraphQLPath,
		SnapshotPath:           cfg.SnapshotPath,
		SubscriptionPath:       cfg.SubscriptionPath,
		MCPPath:                cfg.MCPPath,
		Readiness:              gatewayPortalReadiness(s.peerStatus, s.ebusProxyReadiness),
		GatewayVersion:         s.buildInfo.ReleaseVersion,
		BuildID:                s.buildInfo.BuildID,
		SemanticPVEnabled:      cfg.PortalPV.SemanticEnabled,
		SemanticStorageEnabled: cfg.PortalStorage.SemanticEnabled && s.storageAvailable,
		SemanticPV:             s.semanticPV,
		SemanticStorage:        s.semanticStorage,
		ReadInstallation:       gatewayPortalInstallation(gatewayComposedTree),
		GetBusObservability:    getPortalBusObservability,
	}
	return opts
}

// httpSurfacePortalView evaluates every field of the options: values are kept,
// functions are invoked on fixed inputs, and functions that would forward a
// request are compared by identity. A Portal option field this view does not
// know fails the test, so a new field cannot escape the comparison.
func httpSurfacePortalView(t *testing.T, opts portal.Options) map[string]any {
	t.Helper()
	view := map[string]any{}
	value := reflect.ValueOf(opts)
	for i := 0; i < value.NumField(); i++ {
		name := value.Type().Field(i).Name
		field := value.Field(i)
		if field.Kind() != reflect.Func && field.Kind() != reflect.Pointer {
			view[name] = field.Interface()
			continue
		}
		if field.IsNil() {
			view[name] = "<nil>"
			continue
		}
		switch name {
		case "Config":
			callbacks := opts.Config
			record, err := callbacks.Read(context.Background())
			view[name+".Read"] = fmt.Sprint(record, err)
			view[name+".Bindings"] = callbacks.Bindings != nil
			view[name+".Update"] = callbacks.Update != nil
			view[name+".Drivers"] = callbacks.Drivers(context.Background(), nil)
		case "Contributions":
			view[name] = *opts.Contributions
		case "SharedSemanticView":
			view[name] = "<set>"
		case "Readiness":
			view[name] = opts.Readiness()
		case "ReadInstallation":
			view[name] = fmt.Sprint(opts.ReadInstallation(context.Background()))
		case "GetBusObservability":
			view[name] = opts.GetBusObservability()
		case "SemanticPV", "SemanticStorage":
			view[name] = field.Pointer()
		default:
			t.Fatalf("Portal option %s is not covered by the comparison", name)
		}
	}
	return view
}

func TestGatewayHTTPSurfacesPortalOptionsMatchInlineComposition(t *testing.T) {
	fixture := newHTTPSurfaceFixture(t)
	// The second configuration takes every absent-collaborator branch.
	sparse := fixture.surface
	sparse.storageAvailable, sparse.busObservability = false, nil
	sparse.cfg.PortalPV.SemanticEnabled = false
	for name, surface := range map[string]gatewayHTTPPortalSurface{"composed": fixture.surface, "sparse": sparse} {
		options, err := newGatewayHTTPPortalOptions(surface)
		if err != nil {
			t.Fatal(err)
		}
		gotView := httpSurfacePortalView(t, options)
		wantView := httpSurfacePortalView(t, httpSurfaceInlinePortalOptions(surface))
		if !reflect.DeepEqual(gotView, wantView) {
			for key := range wantView {
				if !reflect.DeepEqual(gotView[key], wantView[key]) {
					t.Errorf("%s %s: got %#v want %#v", name, key, gotView[key], wantView[key])
				}
			}
			t.Fatalf("%s Portal options differ from the inline composition", name)
		}
	}
	got, err := newGatewayHTTPPortalOptions(fixture.surface)
	if err != nil {
		t.Fatal(err)
	}
	gotView := httpSurfacePortalView(t, got)
	// The fixture must reach every branch the comparison relies on.
	if got.ReadInstallation == nil {
		t.Fatal("fixture options lost the installation read")
	}
	if got.GetBusObservability == nil || got.Config == nil {
		t.Fatal("fixture options lost a composed collaborator")
	}

	// The comparison is not vacuous: a changed composition is reported.
	changed := fixture.surface
	changed.storageAvailable = false
	changed.cfg.MCPPath = "/fixture/other"
	if reflect.DeepEqual(httpSurfacePortalView(t, httpSurfaceInlinePortalOptions(changed)), gotView) {
		t.Fatal("comparison accepted a different composition")
	}
	withoutStore := fixture.surface
	withoutStore.busObservability = nil
	options, err := newGatewayHTTPPortalOptions(withoutStore)
	if err != nil || options.GetBusObservability != nil {
		t.Fatalf("no bus store must leave the bus read unset: err=%v", err)
	}
}

func TestGatewayHTTPSurfacesRejectMissingPortalWiring(t *testing.T) {
	for name, mutate := range map[string]func(*gatewayHTTPPortalSurface){
		"portal configuration": func(s *gatewayHTTPPortalSurface) { s.portalConfig = nil },
	} {
		t.Run(name, func(t *testing.T) {
			surface := newHTTPSurfaceFixture(t).surface
			mutate(&surface)
			options, err := newGatewayHTTPPortalOptions(surface)
			if err == nil || !strings.Contains(err.Error(), name+" missing for http portal surface") {
				t.Fatalf("err = %v; want missing %s", err, name)
			}
			if !reflect.DeepEqual(httpSurfaceOptionPresence(options), httpSurfaceOptionPresence(portal.Options{})) {
				t.Fatal("rejected Portal surface returned composed options")
			}
		})
	}
}

func httpSurfaceOptionPresence(opts portal.Options) []bool {
	value := reflect.ValueOf(opts)
	present := make([]bool, value.NumField())
	for i := range present {
		present[i] = !value.Field(i).IsZero()
	}
	return present
}

// The members of the heating driver whose names carry its vendor.
const (
	driverErrorsMethod         = "vaillant_errors"
	driverMonitorMethod        = "vaillant_live_monitor"
	driverMonitorSessionMethod = "vaillant_live_monitor_session"
	driverRegulatorAttribute   = "query.vaillant_regulator_capability"
)

func TestGatewayHTTPSurfacesServerRejectsMissingWiring(t *testing.T) {
	reg := registry.NewDeviceRegistry(nil)
	builder := graphql.NewBuilder(reg, nil)
	hub := graphql.NewBroadcastHub(nil)
	cfg := ebusgateway.DefaultConfig()
	cfg.HTTPAddr = "127.0.0.1:0"
	for name, inputs := range map[string]struct {
		builder *graphql.Builder
		hub     *graphql.BroadcastHub
		want    string
	}{
		"builder": {nil, hub, "graphql builder missing for http server"},
		"hub":     {builder, nil, "graphql broadcast hub missing for http server"},
	} {
		t.Run(name, func(t *testing.T) {
			server, advertiser, err := startHTTPServer(context.Background(), cfg, inputs.builder, inputs.hub,
				nil, nil, nil, nil, nil, nil, nil, nil, gatewayBuildInfo{}, nil, nil)
			if server != nil || advertiser != nil || err == nil || err.Error() != inputs.want {
				t.Fatalf("server=%v advertiser=%v err=%v; want %q", server, advertiser, err, inputs.want)
			}
		})
	}
}
