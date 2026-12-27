package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/big"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

// The inverter dongle cases run the configured driver at its own request
// spacing, so one start takes minutes. Every time bound comes from the length
// of the replayed schedule.

type inverterDongleScenario struct {
	plantLoggerScenario
	Case   string
	GapMS  int `json:"gap_ms"`
	Cycles []struct {
		Steps []struct {
			Unit              byte
			Request, Response []byte
		}
	}
}

func loadInverterDongleScenario(t *testing.T) inverterDongleScenario {
	t.Helper()
	paths, err := filepath.Glob("testdata/*/*.json")
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range paths {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var scenario inverterDongleScenario
		if json.Unmarshal(raw, &scenario) != nil || scenario.Case != "inverter_dongle" {
			continue
		}
		scenario.Replay = path
		if len(scenario.Cycles) != 1 || len(scenario.Cycles[0].Steps) == 0 || scenario.GapMS <= 0 {
			t.Fatal("incomplete replay schedule")
		}
		return scenario
	}
	t.Fatal("no inverter dongle replay")
	return inverterDongleScenario{}
}

func (scenario inverterDongleScenario) gap() time.Duration {
	return time.Duration(scenario.GapMS) * time.Millisecond
}

// acquisition is the time the spacing alone takes for one complete start.
func (scenario inverterDongleScenario) acquisition() time.Duration {
	return time.Duration(len(scenario.Cycles[0].Steps)-1) * scenario.gap()
}

func (scenario inverterDongleScenario) schedule() []plantLoggerWireKey {
	keys := make([]plantLoggerWireKey, 0, len(scenario.Cycles[0].Steps))
	for _, step := range scenario.Cycles[0].Steps {
		keys = append(keys, plantLoggerWireKey{step.Unit, string(step.Request)})
	}
	return keys
}

type inverterDongleHost struct {
	plantLoggerReads
	ctx context.Context
}

// inverterDongleFactory is a registered factory whose built instances are
// wrapped. Its stated startup requirement and everything it builds are unchanged.
type inverterDongleFactory struct {
	driver.Factory
	wrap func(driver.Instance) driver.Instance
}

func (f inverterDongleFactory) Construct(ctx context.Context, plan driver.InstancePlan) (driver.Instance, error) {
	instance, err := f.Factory.Construct(ctx, plan)
	if err != nil {
		return nil, err
	}
	return f.wrap(instance), nil
}

func (f inverterDongleFactory) StartupRequirement(config driver.Config, cleanup time.Duration) (time.Duration, error) {
	if source, ok := f.Factory.(startupRequirementSource); ok {
		return source.StartupRequirement(config, cleanup)
	}
	return 0, nil
}

func inverterDongleFactories(wrap func(driver.Instance) driver.Instance) []driver.Factory {
	factories := gatewayDriverFactories()
	for i := range factories {
		factories[i] = inverterDongleFactory{factories[i], wrap}
	}
	return factories
}

// inverterDongleUnconfirmed closes its driver and reports that close as
// unconfirmed: the synthetic failed close.
type inverterDongleUnconfirmed struct{ driver.Instance }

func (i inverterDongleUnconfirmed) Stop(ctx context.Context) driver.CloseReport {
	i.Instance.Stop(ctx)
	return driver.CloseReport{Err: errors.New("synthetic unconfirmed close")}
}

// open starts the configured instances through the gateway's host assembly and
// binds the served MCP and GraphQL surfaces. bound limits the whole use of the
// host.
func (scenario inverterDongleScenario) open(t *testing.T, addresses map[string]string, bound time.Duration, factories ...driver.Factory) inverterDongleHost {
	t.Helper()
	if len(factories) == 0 {
		factories = gatewayDriverFactories()
	}
	cfg := scenario.configuration(t, addresses)
	ctx, cancel := context.WithTimeout(t.Context(), bound)
	t.Cleanup(cancel)
	contributions, err := newGatewayPortalCatalogContributions()
	if err != nil {
		t.Fatal(err)
	}
	sidecars := prepareManagedSidecars(ctx, cfg, newTestSemanticHub(t), rctlGUID, contributions, nil)
	records := h08HostRecords(sidecars)
	if len(records) != len(addresses) {
		t.Fatalf("%d configured records for %d peers", len(records), len(addresses))
	}
	host, err := openGatewayHost(ctx, t.TempDir()+"/runtime_state.json", records, factories...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		closeCtx, end := context.WithTimeout(context.Background(), rctlBound)
		defer end()
		// A host that holds an unconfirmed close may say so when it closes; any
		// other host closes cleanly.
		quarantined := false
		catalog, _ := host.site.WatchLifecycleCatalog()
		for _, status := range catalog.Drivers {
			quarantined = quarantined || status.SafetyQuarantined
		}
		err := host.Close(closeCtx)
		if err != nil && (!quarantined || !strings.Contains(err.Error(), "native close is unproven")) {
			t.Errorf("host close with quarantine %v: %v", quarantined, err)
		}
	})
	if err := host.Start(ctx); err != nil {
		t.Fatal(err)
	}
	contributions.bindHostTree(host.site.Tree())
	bindings := &managedSidecarBindings{sidecars: sidecars, host: host}
	t.Cleanup(resetGatewayComposedSurfaces)
	bindGatewayComposedSurfaces(bindings.host, nil)
	builder, broadcast := composedSurfaceHTTPParts()
	providers, err := newHTTPControlPlaneProviders(cfg, builder, broadcast, nil, nil, nil, nil, nil,
		gatewayBuildInfo{ReleaseVersion: "0.0.0-fixture"}, nil, &gatewayRuntimeControl{hub: newTestSemanticHub(t)})
	if err != nil {
		t.Fatal(err)
	}
	if err := attachGatewaySemanticGraph(providers.mcpServer); err != nil {
		t.Fatal(err)
	}
	return inverterDongleHost{plantLoggerReads{scenario.plantLoggerScenario, bindings, providers.mcpServer.Handler(), providers.queryHandler}, ctx}
}

// await returns the status of an instance once it is in the wanted state.
func (h inverterDongleHost) await(t *testing.T, label string, want life.ObservedState) life.Status {
	t.Helper()
	declarations := h.bindings.declarations()
	ref := declarations.refs[h.scenario.InstanceIDs[label]]
	for {
		status, changed, err := h.bindings.host.site.Watch(ref)
		if err != nil {
			t.Fatal(err)
		}
		if status.ObservedState == want {
			return status
		}
		if want == life.ObservedRunning && (status.ObservedState == life.ObservedBackoff || status.ObservedState == life.ObservedFailed) {
			t.Fatalf("%s: the start did not complete: %s %s", label, status.ObservedState, status.Reason)
		}
		select {
		case <-changed:
		case <-h.ctx.Done():
			t.Fatalf("%s: waiting for %s, last state %s: %v", label, want, status.ObservedState, h.ctx.Err())
		}
	}
}

// decide records one lifecycle decision and waits for the wanted state within
// the time bound of the host, which covers a complete start.
func (h inverterDongleHost) decide(t *testing.T, label string, method life.Method, via, want life.ObservedState) life.Status {
	t.Helper()
	plantLoggerDecision(t, h.plantLoggerReads, label, method, via)
	return h.await(t, label, want)
}

// attributes reads attributes of one node of an instance through /mcp as
// "value unit qualifier", with the instance scope checked. It reads the named
// ones, or every one when no name is given. A node that the tree does not serve
// has none, and a member without a served value reads as its status.
func (h inverterDongleHost) attributes(t *testing.T, label, node string, names ...string) map[string]string {
	t.Helper()
	root := h.instanceNode(t, h.scenario.InstanceIDs[label])
	path, err := root.Child(driver.NodeID(node))
	if err != nil {
		t.Fatal(err)
	}
	var page struct {
		Members []struct {
			Kind string
			Key  *driver.MemberKey
		}
		Next string
	}
	result := h.mcpCall(t, "driver_members_list", map[string]any{
		"namespace": managedHostKind(), "instance": root.Instance, "node": path.NodeID(),
		"kind": "attribute", "page_size": 200,
	})
	if result.isError {
		return nil
	}
	plantLoggerDecode(t, result, &page)
	if page.Next != "" {
		t.Fatal("native fixture attributes exceed one page")
	}
	values := make(map[string]string, len(page.Members))
	for _, member := range page.Members {
		key := member.Key
		if key == nil || key.Namespace != driver.NamespaceID(managedHostKind()) || key.Instance != root.Instance ||
			string(key.Node) != string(path.NodeID()) {
			t.Fatalf("%s native member scope: %+v", label, key)
		}
		name := string(key.Local)
		// A unit attribute carries its profile name as a three part prefix.
		if parts := strings.SplitN(name, ".", 4); len(parts) == 4 {
			name = parts[3]
		}
		if len(names) != 0 && !slices.Contains(names, name) {
			continue
		}
		var answer struct {
			Descriptor struct{ Instance struct{ Instance string } }
			Value      struct {
				Status  string
				Encoded []byte
			}
		}
		plantLoggerDecode(t, h.mcpCall(t, "driver_member_get", map[string]any{"key": key}), &answer)
		if answer.Descriptor.Instance.Instance != string(root.Instance) {
			t.Fatalf("%s native member %s is described for another instance", label, key.Local)
		}
		if len(answer.Value.Encoded) == 0 {
			values[name] = answer.Value.Status
			continue
		}
		var point struct {
			Unit, Validity, Sign string
			Value                json.RawMessage
		}
		if err := json.Unmarshal(answer.Value.Encoded, &point); err != nil {
			t.Fatal(err)
		}
		value := ""
		var scaled struct {
			Coefficient string
			Exponent    int `json:"exponent10"`
		}
		if json.Unmarshal(point.Value, &value) != nil && json.Unmarshal(point.Value, &scaled) == nil && scaled.Coefficient != "" {
			value = fmt.Sprintf("%se%d", scaled.Coefficient, scaled.Exponent)
		}
		if _, repeated := values[name]; repeated {
			t.Fatalf("%s: duplicate native attribute %s", label, name)
		}
		values[name] = strings.Join(strings.Fields(value+" "+point.Unit+" "+point.Validity+" "+point.Sign), " ")
	}
	return values
}

// requireNative reads the named attributes of one node and compares them.
func (h inverterDongleHost) requireNative(t *testing.T, label, node string, want map[string]string) {
	t.Helper()
	got := h.attributes(t, label, node, slices.Collect(maps.Keys(want))...)
	if !maps.Equal(got, want) {
		t.Errorf("%s %s native attributes: %v, want %v", label, node, got, want)
	}
}

type inverterDongleKey struct{ fact, kind, slot string }

type inverterDongleQuantity struct {
	value, resource, source, epoch string
	generation                     uint64
	received                       time.Time
}

// quantities returns every live numeric observation of the snapshot by fact and
// resource, after checking its source, quality and receipt.
func (h inverterDongleHost) quantities(t *testing.T, label string, graph bool) map[inverterDongleKey]inverterDongleQuantity {
	t.Helper()
	asset := h.semantic(t, label, graph).Assets[0]
	if asset.Snapshot == nil || asset.Reason != "" {
		t.Fatalf("%s has no live snapshot: %s", label, asset.Reason)
	}
	found := make(map[inverterDongleKey]inverterDongleQuantity)
	for _, fact := range asset.Snapshot.Facts {
		key := inverterDongleKey{fact: fact.Key.ID}
		resource := ""
		for _, dimension := range fact.Key.Dimensions {
			for _, node := range asset.Snapshot.Resources {
				if node.ID == dimension.Value.Text {
					key.kind, key.slot, resource = node.Kind, node.Anchor.Slot, node.ID
				}
			}
		}
		for _, candidate := range fact.Candidates {
			// A derived observation names no source of its own.
			if candidate.Value == nil || candidate.Value.Quantity == nil || candidate.Origin.Source == "" {
				continue
			}
			current := false
			for _, source := range asset.Snapshot.Sources {
				if source.ID == candidate.Origin.Source && source.Epoch == candidate.Origin.Epoch && source.State == "current" {
					current = source.Protocol == h.scenario.SourceProtocol && source.Profile == h.scenario.Family
				}
			}
			q := candidate.Value.Quantity
			value, ok := new(big.Rat).SetString(fmt.Sprintf("%se%d", q.Number.Coefficient, q.Number.Exponent))
			nanos, timeErr := strconv.ParseInt(candidate.Times.Received.Nanos, 10, 64)
			generation, genErr := strconv.ParseUint(candidate.Generation, 10, 64)
			if _, repeated := found[key]; repeated || !current || !ok || resource == "" || timeErr != nil || genErr != nil ||
				nanos <= 0 || generation == 0 || candidate.Quality.Validity != "good" || candidate.Quality.Availability != "available" {
				t.Fatalf("%s: unexpected live candidate for %+v: %+v", label, key, candidate)
			}
			found[key] = inverterDongleQuantity{value.RatString() + " " + q.Unit, resource,
				candidate.Origin.Source, candidate.Origin.Epoch, generation, time.Unix(0, nanos).UTC()}
		}
	}
	return found
}

// inverterDongleWant lists the plant, unit and meter observations of one
// complete acquisition of the replay.
func inverterDongleWant(plant, label string) map[inverterDongleKey]string {
	unit, inverter := label+"/1", label+"/1#1"
	want := map[inverterDongleKey]string{
		{"pv.system.active_power", "resource.pv_system", plant}:                    "6900 unit.watt",
		{"pv.ac.aggregate_active_power", "resource.inverter", inverter}:            "466 unit.watt",
		{"pv.dc.aggregate_power", "resource.inverter", inverter}:                   "486 unit.watt",
		{"pv.nameplate.production_nominal_maximum", "resource.inverter", inverter}: "8800 unit.watt",
		{"pv.energy.generated", "resource.pv_system", unit}:                        "54000000000 unit.joule",
		{"pv.energy.yield_day", "resource.pv_system", unit}:                        "1332000 unit.joule",
		{"infrastructure.energy.export", "resource.meter", unit}:                   "4444416000 unit.joule",
		{"infrastructure.energy.import", "resource.meter", unit}:                   "2355552000 unit.joule",
	}
	for phase, values := range map[string][3]string{
		"phase_a": {"2301/10", "128/25", "-1100"},
		"phase_b": {"1151/5", "513/100", "-1150"},
		"phase_c": {"2303/10", "257/50", "-1150"},
	} {
		want[inverterDongleKey{"infrastructure.ac.voltage", "resource.phase", phase}] = values[0] + " unit.volt"
		want[inverterDongleKey{"infrastructure.ac.current", "resource.phase", phase}] = values[1] + " unit.ampere"
		want[inverterDongleKey{"infrastructure.ac.active_power", "resource.phase", phase}] = values[2] + " unit.watt"
	}
	return want
}

// inverterDongleRequireServed checks the expected observations and that the
// plant and meter resources carry nothing else: the replay gives no plant energy
// and no total meter power on the semantic surface.
func inverterDongleRequireServed(t *testing.T, plant string, got map[inverterDongleKey]inverterDongleQuantity, want map[inverterDongleKey]string) {
	t.Helper()
	for key, value := range want {
		if served, ok := got[key]; !ok || served.value != value {
			t.Errorf("%+v: served %q (present %v), want %q", key, served.value, ok, value)
		}
	}
	for key := range got {
		if _, expected := want[key]; !expected && (key.slot == plant || key.kind == "resource.meter" || key.kind == "resource.phase") {
			t.Errorf("unexpected plant or meter observation: %+v %q", key, got[key].value)
		}
	}
}

// inverterDongleIdentification is the number of replay requests that precede the plant reads.
const inverterDongleIdentification = 10

func TestComposedInverterDongleReads(t *testing.T) {
	scenario := loadInverterDongleScenario(t)

	// An instance that states a requirement raises the startup budget, and no
	// other instance changes it.
	t.Run("configuration", func(t *testing.T) {
		contributions, err := newGatewayPortalCatalogContributions()
		if err != nil {
			t.Fatal(err)
		}
		cfg := scenario.configuration(t, map[string]string{"roof": h08OfflineAddress(t)})
		records := h08HostRecords(prepareManagedSidecars(t.Context(), cfg, newTestSemanticHub(t), rctlGUID, contributions, nil))
		if len(records) != 1 {
			t.Fatalf("%d configured records", len(records))
		}
		budget := func(change func(*gatewayHostInstance), initial time.Duration) time.Duration {
			record := records[0]
			change(&record)
			host := gatewayHostConfig(t.TempDir()+"/runtime_state.json", []gatewayHostInstance{record})
			host.StartupBudget = initial
			applyStartupRequirements(&host, gatewayDriverFactories())
			return host.StartupBudget
		}
		unchanged := func(*gatewayHostInstance) {}
		paced := budget(unchanged, 0)
		t.Logf("startup budget %s for a schedule of %s", paced, scenario.acquisition())
		if paced < scenario.acquisition()+life.DefaultOperationBudget {
			t.Fatalf("startup budget %s does not cover the %s schedule and publication", paced, scenario.acquisition())
		}
		if got := budget(unchanged, 2*paced); got != 2*paced {
			t.Fatalf("a longer startup budget was replaced by %s", got)
		}
		for name, change := range map[string]func(*gatewayHostInstance){
			"disabled":   func(r *gatewayHostInstance) { r.Enabled = false },
			"other kind": func(r *gatewayHostInstance) { r.Kind = "unregistered" },
			"rejected":   func(r *gatewayHostInstance) { r.Options = json.RawMessage(`{`) },
		} {
			if got := budget(change, 0); got != 0 {
				t.Errorf("%s instance raised the startup budget to %s", name, got)
			}
		}
	})

	t.Run("identity_conflict", func(t *testing.T) {
		const label = "barn"
		conflict := scenario.Responses["identity_conflict"]
		peer := scenario.serve(t, "127.0.0.1:0", func(frame plantLoggerFrame, reply []byte, _ <-chan struct{}) []byte {
			if conflict.matches(frame) {
				return conflict.Reply
			}
			return reply
		})
		h := scenario.open(t, map[string]string{label: peer.listener.Addr().String()}, scenario.acquisition())
		h.await(t, label, life.ObservedRunning)
		plantLoggerQuiet(t, peer, func() {
			status := h.status(t, h.scenario.InstanceIDs[label])
			if status.Qualified || status.Disposition != "INSUFFICIENT_EVIDENCE" || len(status.Children) != 0 {
				t.Fatalf("identity conflict was admitted: %+v", status)
			}
			root := h.instanceNode(t, h.scenario.InstanceIDs[label])
			node, err := root.Child(driver.NodeID("read-cycle"))
			if err != nil {
				t.Fatal(err)
			}
			var answer struct{ Value struct{ Encoded []byte } }
			plantLoggerDecode(t, h.mcpCall(t, "driver_member_get", map[string]any{"key": driver.MemberKey{
				Namespace: driver.NamespaceID(managedHostKind()), Instance: root.Instance,
				Node: driver.NodeID(node.NodeID()), Local: "last-cycle",
			}}), &answer)
			var cycle struct {
				Outcome, Reason string
				Gateway         struct{ CardReason string }
			}
			if err := json.Unmarshal(answer.Value.Encoded, &cycle); err != nil {
				t.Fatal(err)
			}
			if cycle.Outcome != "INSUFFICIENT_EVIDENCE" || cycle.Reason != "gateway_identity_mismatch" ||
				cycle.Gateway.CardReason != "BASIC_IDENTITY_CONFLICT" {
				t.Fatalf("refusal is not explicit: %+v", cycle)
			}
			for _, node := range []string{string(h.scenario.InstanceIDs[label]), label + "/1", label + "/1/meter"} {
				if values := h.attributes(t, label, node); len(values) != 0 {
					t.Fatalf("the refused instance serves native values on %q: %v", node, values)
				}
			}
			for _, graph := range []bool{false, true} {
				asset := h.semantic(t, label, graph).Assets[0]
				if asset.Snapshot != nil || asset.Reason != "semantic.read.reason.snapshot_unavailable" {
					t.Fatalf("the refused instance published: graph %v, reason %q", graph, asset.Reason)
				}
			}
		})
		// The refusal stops before any plant, unit or meter value read.
		_, frames := peer.traffic()
		keys := make([]plantLoggerWireKey, 0, len(frames))
		for _, frame := range frames {
			keys = append(keys, frame.key)
		}
		if !slices.Equal(keys, scenario.schedule()[:inverterDongleIdentification]) {
			t.Fatalf("requests of the refused instance: %d, want the %d identification reads", len(keys), inverterDongleIdentification)
		}
	})

	t.Run("acquisition", func(t *testing.T) {
		const healthy, faulted = "roof", "shed"
		degraded := scenario.Responses["degraded"]
		peers := map[string]*plantLoggerPeer{
			healthy: scenario.serve(t, "127.0.0.1:0", nil),
			faulted: scenario.serve(t, "127.0.0.1:0", func(frame plantLoggerFrame, reply []byte, _ <-chan struct{}) []byte {
				if degraded.matches(frame) {
					return degraded.Reply
				}
				return reply
			}),
		}
		// Without the gateway's own budget the host keeps its 30 second default,
		// so these paced starts complete only if the host opened by the gateway
		// received the requirement the driver states.
		budget := gatewayStartupBudget
		t.Cleanup(func() { gatewayStartupBudget = budget })
		gatewayStartupBudget = 0
		h := scenario.open(t, map[string]string{
			healthy: peers[healthy].listener.Addr().String(), faulted: peers[faulted].listener.Addr().String(),
		}, 2*scenario.acquisition())
		gatewayStartupBudget = budget
		h.await(t, healthy, life.ObservedRunning)
		h.await(t, faulted, life.ObservedRunning)

		t.Run("normal", func(t *testing.T) {
			connections, frames := peers[healthy].traffic()
			keys := make([]plantLoggerWireKey, 0, len(frames))
			for i, frame := range frames {
				keys = append(keys, frame.key)
				if i > 0 && frame.at.Sub(frames[i-1].at) < scenario.gap()*9/10 {
					t.Errorf("request %d followed its predecessor after %s", i, frame.at.Sub(frames[i-1].at))
				}
			}
			// The schedule addresses the identity unit and the one configured unit.
			if connections != 1 || !slices.Equal(keys, scenario.schedule()) {
				t.Fatalf("acquisition: %d connections, %d requests, want the replay schedule of %d",
					connections, len(keys), len(scenario.schedule()))
			}
			status := h.status(t, h.scenario.InstanceIDs[healthy])
			if status.Family != scenario.Family || !status.Qualified || status.Disposition != "COMPLETE" || len(status.Children) != 1 {
				t.Fatalf("native identity: %+v", status)
			}
			child := status.child(t, 1)
			if child.Evidence != "CURRENT" || child.Reason != "read" || child.Resource == "" || child.IdentityLinkState != "qualified" {
				t.Fatalf("native unit: %+v", child)
			}
			plant := string(h.scenario.InstanceIDs[healthy])
			want := inverterDongleWant(plant, healthy)

			t.Run("native_mcp", func(t *testing.T) {
				plantLoggerQuiet(t, peers[healthy], func() {
					// Consumption and grid exchange are on the wire and are not served.
					served := h.attributes(t, healthy, plant)
					if !maps.Equal(served, map[string]string{
						"plant.plant_ac_power": "6.9 kW VALUE", "plant.plant_dc_input_power": "7.25 kW VALUE",
					}) {
						t.Errorf("plant attributes: %v", served)
					}
					h.requireNative(t, healthy, healthy+"/1", map[string]string{
						"active_power": "0.466 kW VALUE", "input_power": "0.486 kW VALUE",
						"rated_power": "8 kW VALUE", "active_limit": "8.8 kW VALUE",
						"energy_accumulated": "15000 kWh VALUE",
					})
					h.requireNative(t, healthy, healthy+"/1/meter", map[string]string{
						"active_power": "34e2 W positive_export", "export_active_energy": "123456e-2 kWh",
						"import_active_energy": "65432e-2 kWh", "phase_a_voltage": "2301e-1 V",
						"phase_a_current": "512e-2 A", "phase_a_active_power": "11e2 W positive_export",
					})
					root := h.instanceNode(t, h.scenario.InstanceIDs[healthy])
					node, err := root.Child(driver.NodeID(healthy + "/1"))
					if err != nil {
						t.Fatal(err)
					}
					wrong := driver.MemberKey{Namespace: driver.NamespaceID(managedHostKind()),
						Instance: driver.InstanceKey(h.scenario.InstanceIDs[faulted]), Node: driver.NodeID(node.NodeID()), Local: "last-cycle"}
					if result := h.mcpCall(t, "driver_member_get", map[string]any{"key": wrong}); !result.isError {
						t.Error("a native key with another instance was accepted")
					}
				})
			})
			var served map[inverterDongleKey]inverterDongleQuantity
			for _, surface := range []struct {
				name  string
				graph bool
			}{{"semantic_mcp", false}, {"graphql", true}} {
				t.Run(surface.name, func(t *testing.T) {
					plantLoggerQuiet(t, peers[healthy], func() {
						got := h.quantities(t, healthy, surface.graph)
						inverterDongleRequireServed(t, plant, got, want)
						for key := range want {
							if !got[key].received.Equal(status.CompletedAt) {
								t.Errorf("%+v observed at %s, acquisition completed at %s", key, got[key].received, status.CompletedAt)
							}
						}
						if id := got[inverterDongleKey{"pv.ac.aggregate_active_power", "resource.inverter", healthy + "/1#1"}].resource; id != child.Resource {
							t.Errorf("unit resource %q differs from the native resource %q", id, child.Resource)
						}
						if served != nil && !maps.Equal(served, got) {
							t.Error("the two semantic surfaces differ")
						}
						served = got
					})
				})
			}
		})

		t.Run("degraded", func(t *testing.T) {
			plantLoggerQuiet(t, peers[faulted], func() {
				child := h.status(t, h.scenario.InstanceIDs[faulted]).child(t, 1)
				if child.Evidence != "STALE" || child.Reason != "child_exception" {
					t.Fatalf("the refused read gave no explicit reason: %+v", child)
				}
				h.requireNative(t, faulted, faulted+"/1", map[string]string{
					"active_power": "kW UNKNOWN", "input_power": "kW UNKNOWN", "energy_accumulated": "15000 kWh VALUE",
				})
				plant := string(h.scenario.InstanceIDs[faulted])
				want := inverterDongleWant(plant, faulted)
				delete(want, inverterDongleKey{"pv.ac.aggregate_active_power", "resource.inverter", faulted + "/1#1"})
				delete(want, inverterDongleKey{"pv.dc.aggregate_power", "resource.inverter", faulted + "/1#1"})
				for _, graph := range []bool{false, true} {
					got := h.quantities(t, faulted, graph)
					inverterDongleRequireServed(t, plant, got, want)
					for key := range got {
						if key.fact == "pv.ac.aggregate_active_power" || key.fact == "pv.dc.aggregate_power" {
							t.Errorf("a value without evidence was served: %+v %q", key, got[key].value)
						}
					}
				}
			})
		})
	})
}

func TestComposedInverterDongleLifecycle(t *testing.T) {
	scenario := loadInverterDongleScenario(t)

	// A stop during the first acquisition ends it long before its budget.
	t.Run("stop_during_acquisition", func(t *testing.T) {
		const label = "barn"
		peer := scenario.serve(t, "127.0.0.1:0", nil)
		h := scenario.open(t, map[string]string{label: peer.listener.Addr().String()}, scenario.acquisition())
		m06Wait(t, func() bool { _, frames := peer.traffic(); return len(frames) >= 2 })
		plantLoggerDecision(t, h.plantLoggerReads, label, life.MethodStop, life.ObservedStopped)
		m06Wait(t, func() bool { return peer.joined(0) })
		plantLoggerQuiet(t, peer, func() {
			asset := h.semantic(t, label, true).Assets[0]
			if asset.Snapshot != nil || asset.Reason == "" {
				t.Fatal("a stopped start published")
			}
		})
		if connections, frames := peer.traffic(); connections != 1 || len(frames) >= inverterDongleIdentification {
			t.Fatalf("stopped start: %d connections, %d requests", connections, len(frames))
		}
	})

	// A stop in mid acquisition whose close the driver cannot confirm leaves the
	// instance quarantined, so the host admits no successor.
	t.Run("unconfirmed_close", func(t *testing.T) {
		const label = "barn"
		peer := scenario.serve(t, "127.0.0.1:0", nil)
		h := scenario.open(t, map[string]string{label: peer.listener.Addr().String()}, scenario.acquisition(),
			inverterDongleFactories(func(instance driver.Instance) driver.Instance {
				return inverterDongleUnconfirmed{instance}
			})...)
		m06Wait(t, func() bool { _, frames := peer.traffic(); return len(frames) >= 2 })
		plantLoggerDecision(t, h.plantLoggerReads, label, life.MethodStop, life.ObservedFailed)
		failed := h.await(t, label, life.ObservedFailed)
		if failed.Reason != life.ReasonCloseUnconfirmed || !failed.SafetyQuarantined || failed.Epoch == "" || failed.Generation != 1 {
			t.Fatalf("unconfirmed close: %+v", failed)
		}
		m06Wait(t, func() bool { return peer.joined(0) })
		declarations := h.bindings.declarations()
		ref := declarations.refs[h.scenario.InstanceIDs[label]]
		stopped, err := declarations.snapshot(ref)
		if err != nil {
			t.Fatal(err)
		}
		_, sent := peer.traffic()
		var refusal *life.Refusal
		for {
			_, err = declarations.setDesired(h.ctx, ref, life.MethodStart, stopped.DesiredRevision)
			// The stopped state may be served before its work slot is pruned.
			if !errors.As(err, &refusal) || refusal.Code != life.RefusalTransitionBusy || h.ctx.Err() != nil {
				break
			}
			time.Sleep(time.Millisecond)
		}
		if !errors.As(err, &refusal) || refusal.Code != life.RefusalFailedPrecondition || refusal.Row != 7 {
			t.Fatalf("a restart after an unconfirmed close was not refused: %v", err)
		}
		plantLoggerQuiet(t, peer, func() {
			after, err := declarations.snapshot(ref)
			if err != nil || after.ObservedState != life.ObservedFailed || !after.SafetyQuarantined ||
				after.Epoch != failed.Epoch || after.Generation != failed.Generation {
				t.Fatalf("a successor generation followed an unconfirmed close: %+v after %+v, %v", after, failed, err)
			}
			for _, graph := range []bool{false, true} {
				asset := h.semantic(t, label, graph).Assets[0]
				if asset.Snapshot != nil || asset.Reason == "" {
					t.Fatal("a stopped start published after its unconfirmed close")
				}
			}
		})
		if connections, frames := peer.traffic(); connections != 1 || len(frames) != len(sent) || len(frames) >= inverterDongleIdentification {
			t.Fatalf("unconfirmed close: %d connections, %d requests after %d", connections, len(frames), len(sent))
		}
	})

	const target, sibling, offline = "recovery", "sibling", "offline"
	successor, retired := scenario.Responses["successor"], scenario.Responses["retired"]
	var arm atomic.Bool
	held := make(chan plantLoggerFrame, 1)
	release := make(chan struct{})
	healthy := scenario.serve(t, "127.0.0.1:0", nil)
	peer := scenario.serve(t, "127.0.0.1:0", func(frame plantLoggerFrame, reply []byte, done <-chan struct{}) []byte {
		if frame.connection == 1 && successor.matches(frame) {
			return successor.Reply
		}
		if frame.connection != 0 || !retired.matches(frame) || !arm.Load() {
			return reply
		}
		select {
		case held <- frame:
		case <-done:
			return nil
		}
		select {
		case <-release:
			return retired.Reply
		case <-done:
			return nil
		}
	})
	h := scenario.open(t, map[string]string{
		sibling: healthy.listener.Addr().String(), target: peer.listener.Addr().String(), offline: h08OfflineAddress(t),
	}, 4*scenario.acquisition())
	firstFailure := h.await(t, offline, life.ObservedBackoff)
	if firstFailure.Reason != life.ReasonRetryScheduled {
		t.Fatalf("offline instance did not schedule a retry: %+v", firstFailure)
	}
	running := h.await(t, target, life.ObservedRunning)
	h.await(t, sibling, life.ObservedRunning)
	energy := func(label string) inverterDongleKey {
		return inverterDongleKey{"pv.energy.generated", "resource.pv_system", label + "/1"}
	}
	var before inverterDongleQuantity
	t.Run("partial_failure", func(t *testing.T) {
		plantLoggerQuiet(t, healthy, func() {
			for _, graph := range []bool{false, true} {
				got := h.quantities(t, sibling, graph)
				inverterDongleRequireServed(t, string(h.scenario.InstanceIDs[sibling]), got,
					inverterDongleWant(string(h.scenario.InstanceIDs[sibling]), sibling))
				before = got[energy(sibling)]
				failed := h.semantic(t, offline, graph).Assets[0]
				if failed.Snapshot != nil || failed.Reason == "" {
					t.Fatal("the unreachable instance was served as live")
				}
			}
		})
		status, err := h.bindings.declarations().snapshot(h.bindings.declarations().refs[h.scenario.InstanceIDs[offline]])
		if err != nil || status.ObservedState == life.ObservedRunning || status.Epoch != firstFailure.Epoch ||
			status.NextAttempt <= firstFailure.NextAttempt || status.Revision <= firstFailure.Revision {
			t.Fatalf("no further bounded start of the unreachable instance: %+v after %+v, %v", status, firstFailure, err)
		}
	})

	initial := h.quantities(t, target, true)[energy(target)]
	if initial.value != "54000000000 unit.joule" || initial.source == before.source || initial.resource == before.resource {
		t.Fatalf("initial observation: %+v, sibling %+v", initial, before)
	}
	_, startup := peer.traffic()
	arm.Store(true)
	select {
	case <-held:
	case <-h.ctx.Done():
		t.Fatal("the periodic read did not reach the first connection")
	}
	connections, oldTraffic := peer.traffic()
	if connections != 1 || len(oldTraffic) <= len(startup) {
		t.Fatalf("held refresh: %d connections, %d requests after %d", connections, len(oldTraffic), len(startup))
	}

	var fresh inverterDongleQuantity
	if !t.Run("reset", func(t *testing.T) {
		plantLoggerDecision(t, h.plantLoggerReads, target, life.MethodStop, life.ObservedStopped)
		successorStatus := h.decide(t, target, life.MethodStart, life.ObservedStarting, life.ObservedRunning)
		// A restart opens a new lifecycle epoch, whose generations count from one.
		if successorStatus.Epoch == running.Epoch || successorStatus.Epoch == "" || successorStatus.Generation != 1 ||
			successorStatus.Revision <= running.Revision {
			t.Fatalf("restart did not open a new lifecycle generation: %+v after %+v", successorStatus, running)
		}
		fresh = h.quantities(t, target, true)[energy(target)]
		// Source generations are local to their epoch.
		if fresh.value != "57600000000 unit.joule" || fresh.resource != initial.resource || fresh.source != initial.source ||
			fresh.epoch == initial.epoch || !fresh.received.After(initial.received) {
			t.Fatalf("restart did not establish fresh data in a successor scope: %+v -> %+v", initial, fresh)
		}
	}) {
		return
	}
	t.Run("stale_generation", func(t *testing.T) {
		close(release)
		m06Wait(t, func() bool { return peer.joined(0) })
		plantLoggerQuiet(t, peer, func() {
			for _, graph := range []bool{false, true} {
				got := h.quantities(t, target, graph)
				if got[energy(target)] != fresh {
					t.Fatalf("the retired reply changed the successor observation: %+v -> %+v", fresh, got[energy(target)])
				}
				for key, quantity := range got {
					if quantity.value == "61200000000 unit.joule" {
						t.Fatalf("a retired value was served: %+v", key)
					}
				}
			}
			h.requireNative(t, target, target+"/1", map[string]string{
				"energy_accumulated": "16000 kWh VALUE",
			})
		})
		connections, frames := peer.traffic()
		old := 0
		for _, frame := range frames {
			if frame.connection == 0 {
				old++
			}
		}
		if connections != 2 || old != len(oldTraffic) {
			t.Fatalf("retired transport reopened or sent after the stop: %d connections, %d old requests", connections, old)
		}
	})
	t.Run("cleanup", func(t *testing.T) {
		plantLoggerDecision(t, h.plantLoggerReads, target, life.MethodStop, life.ObservedStopped)
		m06Wait(t, func() bool { return peer.joined(1) })
		plantLoggerQuiet(t, peer, func() {
			for _, graph := range []bool{false, true} {
				stopped := h.semantic(t, target, graph).Assets[0]
				if stopped.Snapshot != nil || stopped.Reason != "semantic.read.reason.source_unavailable" {
					t.Fatalf("stopped source remains live: %s", stopped.Reason)
				}
			}
			if served := h.attributes(t, target, target+"/1", "active_power", "energy_accumulated"); !maps.Equal(served, map[string]string{
				"active_power": "unavailable", "energy_accumulated": "unavailable",
			}) {
				t.Fatalf("stopped instance still serves native values: %v", served)
			}
		})
		plantLoggerRequireState(t, h.plantLoggerReads, sibling, life.ObservedRunning)
		after := h.quantities(t, sibling, true)[energy(sibling)]
		if after.value != before.value || after.source != before.source || after.epoch != before.epoch ||
			after.resource != before.resource || after.generation != before.generation {
			t.Fatalf("healthy sibling changed: %+v -> %+v", before, after)
		}
		if connections, _ := peer.traffic(); connections != 2 {
			t.Fatalf("cleanup reopened the stopped source: %d connections", connections)
		}
		if connections, _ := healthy.traffic(); connections != 1 {
			t.Fatalf("healthy sibling opened %d connections", connections)
		}
	})
}
