package main

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"strings"
	"testing"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semhub"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/graph"
)

func newTestSemanticHub(t *testing.T) *semhub.Hub {
	t.Helper()
	hub, err := preflightSemanticHub(ebusgateway.Config{}, true)
	if err != nil {
		t.Fatal(err)
	}
	return hub
}

// The configured drivers declare their identities to the SemReg host, so the
// hub starts without a source whatever the options enable.
func TestPreflightSemanticHubDeclaresNoDriverIdentity(t *testing.T) {
	for name, cfg := range map[string]ebusgateway.Config{
		"disabled": {},
		"enabled":  {ModbusTCPConfig: ebusgateway.ModbusTCPConfig{GrowattBMSRS485: growattProductionConfig(), TeslaGen3HSC: teslaRetainedConfig()}},
	} {
		hub, err := preflightSemanticHub(cfg, true)
		if err != nil || hub == nil || len(hub.Sources()) != 0 {
			t.Fatalf("%s: hub=%v err=%v", name, hub, err)
		}
	}
}

// preflightCalls lists, in source order, the calls to the named functions in
// every non-test file of this package, with the enclosing function of each.
func preflightCalls(t *testing.T, names ...string) []string {
	t.Helper()
	want := map[string]bool{}
	for _, name := range names {
		want[name] = true
	}
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	calls := []string{}
	for _, path := range files {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			ast.Inspect(fn.Body, func(node ast.Node) bool {
				call, ok := node.(*ast.CallExpr)
				if !ok {
					return true
				}
				name := ""
				switch callee := call.Fun.(type) {
				case *ast.Ident:
					name = callee.Name
				case *ast.SelectorExpr:
					name = callee.Sel.Name
				}
				if want[name] {
					calls = append(calls, fn.Name.Name+":"+name)
				}
				return true
			})
		}
	}
	return calls
}

// The process shell has one entry to the preflight, which composes the
// pairings and then the operator records exactly once each.
func TestSemanticHubPreflightCallsEachCompositionSeamOnce(t *testing.T) {
	got := strings.Join(preflightCalls(t, "NewSemanticPVClass", "composeSemanticPairings", "composeOperatorRecords"), ",")
	want := "preflightSemanticHub:composeSemanticPairings,preflightSemanticHub:composeOperatorRecords"
	if got != want {
		t.Errorf("composition calls=%s want %s", got, want)
	}
	if got, want := strings.Join(preflightCalls(t, "preflightSemanticHub"), ","), "acquireRunConfiguration:preflightSemanticHub"; got != want {
		t.Errorf("preflight calls=%s want %s", got, want)
	}
}

// The empty seams compose nothing: the preflight declares no asset and the
// hub reports the pinned catalog digest.
func TestSemanticHubPreflightComposesNothing(t *testing.T) {
	for name, cfg := range map[string]ebusgateway.Config{
		"disabled": {},
		"enabled":  {ModbusTCPConfig: ebusgateway.ModbusTCPConfig{GrowattBMSRS485: growattProductionConfig(), TeslaGen3HSC: teslaRetainedConfig()}},
	} {
		t.Run(name, func(t *testing.T) {
			if err := composeSemanticPairings(newTestSemanticHub(t), cfg); err != nil {
				t.Fatalf("pairings=%v", err)
			}
			if err := composeOperatorRecords(newTestSemanticHub(t), cfg, true); err != nil {
				t.Fatalf("operator records=%v", err)
			}
			hub, err := preflightSemanticHub(cfg, true)
			if err != nil {
				t.Fatal(err)
			}
			state, err := hub.GraphState()
			if err != nil {
				t.Fatal(err)
			}
			if state.CatalogDigest != graph.PinnedDigest || len(state.Assets) != 0 {
				t.Fatalf("graph state=%+v", state)
			}
		})
	}
}
