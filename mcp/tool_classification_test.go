package mcp

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/Project-Helianthus/helianthus-ebusreg/registry"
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
		toolRuntimeStatusGetName: toolClassCoreStable,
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

func TestToolClassificationPolicy(t *testing.T) {
	reg := &testRegistry{entries: make(map[byte]registry.DeviceEntry)}
	server, err := NewServer(reg, &testInvoker{})
	if err != nil {
		t.Fatalf("NewServer error = %v", err)
	}
	// Install production-wired dynamic tools so the policy check covers the
	// registered inventory, not only the default NewServer tools.
	if err := RegisterRuntimeControlTools(server, &rcFake{}); err != nil {
		t.Fatalf("RegisterRuntimeControlTools error = %v", err)
	}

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

	hostTools := []string{toolRuntimeStatusGetName, RuntimeControlListTool, RuntimeControlStartTool}
	for _, name := range hostTools {
		if !hasToolName(tools, name) {
			t.Fatalf("classification inventory missing host tool %q", name)
		}
	}

	classification := toolClassificationPolicy()
	for _, name := range hostTools {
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
		inventory = append(inventory, map[string]any{"name": "helianthus_runtime_unclassified"})
		if err := validateToolClassificationInventory(inventory, classification); err == nil || !strings.Contains(err.Error(), "helianthus_runtime_unclassified missing classification") {
			t.Fatalf("unclassified tool error = %v; want rejection", err)
		}
	})

	if err := validateToolClassificationInventory(tools, classification); err != nil {
		t.Fatal(err)
	}

	hostCount := 0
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
		if strings.HasPrefix(name, "helianthus_") {
			if !strings.HasPrefix(name, "helianthus_runtime_") || class != toolClassCoreStable {
				t.Fatalf("host tool %q classified %q; want a core stable helianthus.runtime tool", name, class)
			}
			hostCount++
		}
	}

	// The lifecycle tools and the status read share the host namespace.
	if hostCount != len(runtimeControlToolNames)+1 {
		t.Fatalf("helianthus.runtime tool count = %d; want %d", hostCount, len(runtimeControlToolNames)+1)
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
