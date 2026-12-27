package mcp

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"testing"

	"github.com/Project-Helianthus/helianthus-ebusreg/registry"
)

type toolSchemaSignature struct {
	Name       string `json:"name"`
	SchemaHash string `json:"schema_hash"`
}

func TestToolInventoryGoldenSignatures(t *testing.T) {
	reg := &testRegistry{entries: make(map[byte]registry.DeviceEntry)}
	server, err := NewServer(reg, &testInvoker{})
	if err != nil {
		t.Fatalf("NewServer error = %v", err)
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

	actual := make([]toolSchemaSignature, 0, len(tools))
	for _, raw := range tools {
		toolMap, ok := raw.(map[string]any)
		if !ok {
			t.Fatalf("tool entry type = %T; want map", raw)
		}
		name, _ := toolMap["name"].(string)
		schema := toolMap["inputSchema"]
		actual = append(actual, toolSchemaSignature{
			Name:       name,
			SchemaHash: hashData(schema),
		})
	}
	sort.Slice(actual, func(i, j int) bool { return actual[i].Name < actual[j].Name })

	// Pin schemas to the separately published descriptor contract, computing hashes from its exact schemas.
	var documented []map[string]any
	if err := json.Unmarshal(namingDocumentedTools(t, "## Current default registration contract"), &documented); err != nil {
		t.Fatal(err)
	}
	expected := make([]toolSchemaSignature, 0, len(documented))
	for _, tool := range documented {
		blob, err := json.Marshal(tool["inputSchema"])
		if err != nil {
			t.Fatal(err)
		}
		expected = append(expected, toolSchemaSignature{Name: tool["name"].(string), SchemaHash: fmt.Sprintf("%x", sha256.Sum256(blob))})
	}
	sort.Slice(expected, func(i, j int) bool { return expected[i].Name < expected[j].Name })

	if len(expected) == 0 {
		blob, _ := json.MarshalIndent(actual, "", "  ")
		t.Fatalf("golden signatures not initialized:\n%s", string(blob))
	}
	if !reflect.DeepEqual(actual, expected) {
		wantBlob, _ := json.MarshalIndent(expected, "", "  ")
		gotBlob, _ := json.MarshalIndent(actual, "", "  ")
		t.Fatalf("tool signature drift\nwant:\n%s\ngot:\n%s", string(wantBlob), string(gotBlob))
	}
}
