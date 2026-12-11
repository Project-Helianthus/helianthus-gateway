package mcp

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/Project-Helianthus/helianthus-ebusreg/registry"
	"github.com/Project-Helianthus/helianthus-eebusreg/eebusraw"
	"github.com/Project-Helianthus/helianthus-gateway/internal/vaillant/b503session"
	estd "github.com/Project-Helianthus/helianthus-gateway/mcp/ebusstandard"
)

type toolClass string

const (
	toolClassCoreStable    toolClass = "core_stable"
	toolClassLegacy        toolClass = "legacy_alias"
	toolClassReservedDraft toolClass = "reserved_draft"
	toolClassExperimental  toolClass = "experimental"
)

func toolClassificationPolicy() map[string]toolClass {
	return map[string]toolClass{
		toolRuntimeStatusGetName:         toolClassCoreStable,
		toolBusSummaryGetName:            toolClassReservedDraft,
		toolBusMessagesListName:          toolClassReservedDraft,
		toolBusPeriodicityListName:       toolClassReservedDraft,
		toolBusProtocolSpecimensListName: toolClassReservedDraft,
		toolWatchSummaryGetName:          toolClassReservedDraft,
		// Raw 07 04 identification evidence (#1017); graduates to GraphQL
		// (busIdentificationEvidence), so it must be core stable.
		toolBusIdentificationEvidenceListName: toolClassCoreStable,
		toolSemanticZonesGetName:              toolClassCoreStable,
		toolSemanticCircuitsGetName:           toolClassCoreStable,
		toolSemanticRadioGetName:              toolClassCoreStable,
		toolSemanticFM5ModeGetName:            toolClassCoreStable,
		toolSemanticFM5InterpretationGetName:  toolClassCoreStable,
		toolSemanticSolarGetName:              toolClassCoreStable,
		toolSemanticCylindersGetName:          toolClassCoreStable,
		toolSemanticDHWGetName:                toolClassCoreStable,
		toolSemanticEnergyGetName:             toolClassCoreStable,
		toolSemanticBoilerGetName:             toolClassCoreStable,
		toolSemanticSystemGetName:             toolClassCoreStable,
		toolSemanticSchedulesGetName:          toolClassCoreStable,
		toolSemanticSchedulesSetZoneName:      toolClassCoreStable,
		toolSemanticSchedulesSetDhwName:       toolClassCoreStable,
		toolSemanticSystemSetConfigName:       toolClassCoreStable,
		toolSemanticBoilerSetConfigName:       toolClassCoreStable,
		toolSemanticAdapterInfoGetName:        toolClassCoreStable,
		toolSemanticSnapshotName:              toolClassCoreStable,
		toolSnapshotCaptureName:               toolClassCoreStable,
		toolSnapshotDropName:                  toolClassCoreStable,
		toolDevicesV1Name:                     toolClassCoreStable,
		toolDeviceGetV1Name:                   toolClassCoreStable,
		toolPlanesListV1Name:                  toolClassCoreStable,
		toolMethodsListV1Name:                 toolClassCoreStable,
		toolInvokeV1Name:                      toolClassCoreStable,

		estd.ToolServicesList: toolClassCoreStable,
		estd.ToolCommandsList: toolClassCoreStable,
		estd.ToolCommandGet:   toolClassCoreStable,
		estd.ToolDecode:       toolClassCoreStable,

		// Owner-only raw eeBUS command surface (execution-plans#71).
		strings.ReplaceAll(string(eebusraw.ToolV1FeaturesGet), ".", "_"):       toolClassCoreStable,
		strings.ReplaceAll(string(eebusraw.ToolV1FeaturesDataGet), ".", "_"):   toolClassCoreStable,
		strings.ReplaceAll(string(eebusraw.ToolV1FeaturesDataSet), ".", "_"):   toolClassCoreStable,
		strings.ReplaceAll(string(eebusraw.ToolV1MutationsGet), ".", "_"):      toolClassCoreStable,
		strings.ReplaceAll(string(eebusraw.ToolV1MutationsRollback), ".", "_"): toolClassCoreStable,
		// Vaillant B503 surface (M2a_GATEWAY_MCP / execution-plans#19).
		// Provider-scoped namespace parallel to ebus_standard; tools surface
		// a dedicated capability signal (meta.capabilities.vaillant_b503).
		toolVaillantB503ErrorsGetName:         toolClassCoreStable,
		toolVaillantB503ErrorsHistoryGetName:  toolClassCoreStable,
		toolVaillantB503ErrorsHistoryListName: toolClassCoreStable,
		toolVaillantB503ServiceCurrentGetName: toolClassCoreStable,
		toolVaillantB503ServiceHistoryGetName: toolClassCoreStable,
		toolVaillantB503LiveMonitorName:       toolClassCoreStable,
		toolVaillantB503LiveSessionGetName:    toolClassCoreStable,
		GrowattProtocolIIV1IdentityGetTool:    toolClassCoreStable,
		// G5 runtime lifecycle host tools (#1227, D4): ordinary MCP, no
		// experimental namespace. Classification is per-tool maturity and
		// implies no GraphQL face; D4 adds no lifecycle GraphQL surface.
		RuntimeControlListTool:    toolClassCoreStable,
		RuntimeControlGetTool:     toolClassCoreStable,
		RuntimeControlStartTool:   toolClassCoreStable,
		RuntimeControlStopTool:    toolClassCoreStable,
		RuntimeControlRestartTool: toolClassCoreStable,
	}
}

// testInstallB503ForClassification wires the Vaillant B503 tools onto
// server using no-op stubs. Used by TestToolClassificationPolicy so the
// production-wiring ebus.v1.vaillant.* tool names are checked against
// toolClassificationPolicy() in CI.
func testInstallB503ForClassification(server *Server) {
	mgr := b503session.New(
		b503session.TransportKey{AdapterInstanceID: "classification-test", TransportEpoch: 1},
		0,
		nil,
	)
	RegisterVaillantB503Tools(server, VaillantB503Options{
		Operations:    LegacyB503Operations(&stubB503Dispatcher{}, mgr),
		DefaultTarget: 0x08,
	})
}

func isReservedDraftTool(name string) bool {
	switch name {
	case toolBusSummaryGetName, toolBusMessagesListName, toolBusPeriodicityListName, toolBusProtocolSpecimensListName, toolWatchSummaryGetName:
		return true
	default:
		return false
	}
}

func TestToolClassificationPolicy(t *testing.T) {
	reg := &testRegistry{entries: make(map[byte]registry.DeviceEntry)}
	server, err := NewServer(reg, &testInvoker{})
	if err != nil {
		t.Fatalf("NewServer error = %v", err)
	}
	// Install production-wired dynamic tools so the policy check covers the
	// registered operator inventory, not only the default NewServer tools.
	testInstallB503ForClassification(server)
	server.SetBusObservabilityProvider(&testBusObservabilityProvider{snapshot: BusObservabilitySnapshot{}})
	server.SetIdentificationEvidenceProvider(testIdentificationEvidenceProvider{})
	registerGrowattProtocolIIV1Tool(server, &growattProtocolIIV1FixtureProvider{modbusV1FixtureProvider: &modbusV1FixtureProvider{}})
	if err := server.RegisterEEBusV1CommandRouter(&issue749TypedRouter{}); err != nil {
		t.Fatalf("RegisterEEBusV1CommandRouter error = %v", err)
	}
	if err := RegisterRuntimeControlTools(server, &rcFake{}); err != nil {
		t.Fatalf("RegisterRuntimeControlTools error = %v", err)
	}

	res := doRPC(t, issue743OperatorHandler(t, server), rpcRequest{JSONRPC: "2.0", ID: 1, Method: "tools/list", Params: nil})
	if res.Error != nil {
		t.Fatalf("tools/list error = %+v", res.Error)
	}
	resultMap, ok := res.Result.(map[string]any)
	if !ok {
		t.Fatalf("tools/list result type = %T; want map", res.Result)
	}
	tools, ok := resultMap["tools"].([]any)
	if !ok {
		t.Fatalf("tools/list tools type = %T; want []any", resultMap["tools"])
	}

	busTools := []string{
		toolBusSummaryGetName,
		toolBusMessagesListName,
		toolBusPeriodicityListName,
		toolBusProtocolSpecimensListName,
		toolBusIdentificationEvidenceListName,
	}
	for _, name := range busTools {
		if !hasToolName(tools, name) {
			t.Fatalf("classification inventory missing bus tool %q", name)
		}
	}

	classification := toolClassificationPolicy()
	for _, name := range busTools {
		t.Run("missing classification/"+name, func(t *testing.T) {
			policy := toolClassificationPolicy()
			delete(policy, name)
			if err := validateToolClassificationInventory(tools, policy); err == nil || !strings.Contains(err.Error(), name+" missing classification") {
				t.Fatalf("missing classification error = %v; want rejection of %s", err, name)
			}
		})
		t.Run("unknown classification/"+name, func(t *testing.T) {
			policy := toolClassificationPolicy()
			policy[name] = toolClass("unknown")
			if err := validateToolClassificationInventory(tools, policy); err == nil || !strings.Contains(err.Error(), name+" has unknown classification") {
				t.Fatalf("unknown classification error = %v; want rejection of %s", err, name)
			}
		})
	}
	t.Run("unclassified tool", func(t *testing.T) {
		inventory := append([]any(nil), tools...)
		inventory = append(inventory, map[string]any{"name": "ebus.v1.bus.unclassified"})
		if err := validateToolClassificationInventory(inventory, classification); err == nil || !strings.Contains(err.Error(), "ebus.v1.bus.unclassified missing classification") {
			t.Fatalf("unclassified tool error = %v; want rejection", err)
		}
	})

	if err := validateToolClassificationInventory(tools, classification); err != nil {
		t.Fatal(err)
	}

	experimentalCount := 0
	runtimeControlCount := 0
	for _, raw := range tools {
		toolMap, ok := raw.(map[string]any)
		if !ok {
			t.Fatalf("tool entry type = %T; want map", raw)
		}
		name, _ := toolMap["name"].(string)
		class, ok := classification[name]
		if !ok {
			t.Fatalf("tool %q missing classification", name)
		}
		if isReservedDraftTool(name) && class != toolClassReservedDraft {
			t.Fatalf("reserved draft tool %q classified as %q; want %q", name, class, toolClassReservedDraft)
		}
		if strings.HasPrefix(name, "ebus.v1.") && !isReservedDraftTool(name) && class != toolClassCoreStable {
			t.Fatalf("tool %q is v1 but classified as %q", name, class)
		}
		if strings.HasPrefix(name, "ebus.experimental.") {
			if class != toolClassExperimental {
				t.Fatalf("experimental tool %q must be classified experimental, got %q", name, class)
			}
			experimentalCount++
		}
		if strings.HasPrefix(name, "helianthus_") {
			if !strings.HasPrefix(name, "helianthus_runtime_") || class != toolClassCoreStable {
				t.Fatalf("host tool %q classified %q; want a core stable helianthus.runtime tool", name, class)
			}
			runtimeControlCount++
		}
	}

	if runtimeControlCount != len(runtimeControlToolNames) {
		t.Fatalf("helianthus.runtime tool count = %d; want %d", runtimeControlCount, len(runtimeControlToolNames))
	}

	if experimentalCount != 0 {
		t.Fatalf("experimental tool count = %d; want 0 in showroom surface", experimentalCount)
	}
}

// validateToolClassificationInventory checks the enumerated inventory, including
// provider-installed tools, rather than only the policy's declared keys.
func validateToolClassificationInventory(tools []any, classification map[string]toolClass) error {
	var failures []error
	for _, raw := range tools {
		tool, ok := raw.(map[string]any)
		if !ok {
			failures = append(failures, fmt.Errorf("tool entry type = %T; want map", raw))
			continue
		}
		name, _ := tool["name"].(string)
		class, ok := classification[name]
		if !ok {
			failures = append(failures, fmt.Errorf("tool %s missing classification", name))
			continue
		}
		switch class {
		case toolClassCoreStable, toolClassLegacy, toolClassReservedDraft, toolClassExperimental:
		default:
			failures = append(failures, fmt.Errorf("tool %s has unknown classification %q", name, class))
		}
	}
	return errors.Join(failures...)
}

func TestBusObservabilityToolClassificationReservation(t *testing.T) {
	reg := &testRegistry{entries: make(map[byte]registry.DeviceEntry)}
	server, err := NewServer(reg, &testInvoker{})
	if err != nil {
		t.Fatalf("NewServer error = %v", err)
	}
	server.SetBusObservabilityProvider(&testBusObservabilityProvider{
		snapshot: BusObservabilitySnapshot{
			Summary: &BusSummary{
				Status: &BusObservabilityStatus{
					Capability: BusObservabilityCapability{PassiveState: "unavailable"},
				},
			},
		},
	})
	server.SetWatchSummaryProvider(&testWatchSummaryProvider{
		summary: WatchSummary{
			Degraded: WatchSummaryDegraded{
				ShadowingEnabled: true,
			},
		},
	})

	res := doRPC(t, server.Handler(), rpcRequest{JSONRPC: "2.0", ID: 1, Method: "tools/list", Params: nil})
	if res.Error != nil {
		t.Fatalf("tools/list error = %+v", res.Error)
	}
	resultMap, ok := res.Result.(map[string]any)
	if !ok {
		t.Fatalf("tools/list result type = %T; want map", res.Result)
	}
	tools, ok := resultMap["tools"].([]any)
	if !ok {
		t.Fatalf("tools/list tools type = %T; want []any", resultMap["tools"])
	}

	classification := toolClassificationPolicy()
	for _, name := range []string{
		toolBusSummaryGetName,
		toolBusMessagesListName,
		toolBusPeriodicityListName,
		toolWatchSummaryGetName,
		toolBusProtocolSpecimensListName,
	} {
		if !hasToolName(tools, name) {
			t.Fatalf("tools list missing reserved draft tool %q", name)
		}
		if class := classification[name]; class != toolClassReservedDraft {
			t.Fatalf("classification[%q] = %q; want %q", name, class, toolClassReservedDraft)
		}
	}
}
