package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Project-Helianthus/helianthus-gateway/graphql"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semanticoperations"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semanticoperations/semoptest"
)

func m56SemanticOperationBody(t *testing.T, request semanticoperations.Request) []byte {
	t.Helper()
	input := fmt.Sprintf(`{"asset_id":%q,"binding_id":%q,"capability_instance_id":%q,
	  "operation":{"pack":{"id":%q,"version":%q},"id":%q,"version":%q},
	  "arguments":[{"id":"fixture.field.level","value":{"kind":"boolean","boolean":true}}],
	  "expected_semantic_revision":%q,"expected_capability_revision":%q,"expected_capability_instance_revision":%q,
	  "expected_source_epoch_id":%q,"expected_driver_generation":%q,"preconditions":[],"timeout_ms":1000}`,
		request.AssetID, request.BindingID, request.CapabilityInstanceID,
		request.Operation.Pack.ID, request.Operation.Pack.Version, request.Operation.ID, request.Operation.Version,
		request.ExpectedSemanticRevision, request.ExpectedCapabilityRevision, request.ExpectedCapabilityInstanceRevision,
		request.ExpectedSourceEpochID, request.ExpectedDriverGeneration)
	body, err := json.Marshal(map[string]any{
		"query":     `mutation($input: semantic_operation_input!) { semantic_operation(input: $input) { status kernel_outcome delivery reason } }`,
		"variables": map[string]json.RawMessage{"input": json.RawMessage(input)},
	})
	if err != nil {
		t.Fatal(err)
	}
	return body
}

type m56GatewayResponse struct {
	Data   map[string]any `json:"data"`
	Errors []struct {
		Extensions map[string]any `json:"extensions"`
	} `json:"errors"`
}

func m56GatewayPost(t *testing.T, builder *graphql.Builder, body []byte) m56GatewayResponse {
	t.Helper()
	handler, err := graphql.NewInvokeHandler(builder, emptyLateInvokeRegistry{}, emptyLateInvoker{})
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, "/graphql", bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	var response m56GatewayResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatalf("response %q: %v", recorder.Body.String(), err)
	}
	return response
}

// The production composition installs the route over the host tree. While no
// host is open it answers UNAVAILABLE with a null result.
func TestM56GatewayCompositionInstallsHostRoute(t *testing.T) {
	resetGatewayComposedSurfaces()
	t.Cleanup(resetGatewayComposedSurfaces)
	builder := graphql.NewBuilder(nil, nil)
	if err := installGatewaySemanticOperationRoute(builder); err != nil {
		t.Fatalf("installGatewaySemanticOperationRoute() = %v", err)
	}
	response := m56GatewayPost(t, builder, m56SemanticOperationBody(t, semoptest.New(t).Request()))
	if len(response.Errors) != 1 || response.Errors[0].Extensions["code"] != string(semanticoperations.CodeUnavailable) || response.Data["semantic_operation"] != nil {
		t.Fatalf("response = %+v; want UNAVAILABLE with a null result", response)
	}
	if err := installGatewaySemanticOperationRoute(nil); err == nil {
		t.Fatal("a missing builder must fail composition")
	}
}

// startHTTPServer installs the route before the GraphQL handlers exist, and the
// installed router reads the bound host tree on each request.
func TestM56GatewayHTTPServerInstallsRouteBeforeHandlers(t *testing.T) {
	file, err := parser.ParseFile(token.NewFileSet(), "gateway_http_server.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	owner := httpProviderCompositionOwner(t)
	functions := map[string]*ast.FuncDecl{owner.Name.Name: owner}
	for _, declaration := range file.Decls {
		if function, ok := declaration.(*ast.FuncDecl); ok {
			functions[function.Name.Name] = function
		}
	}
	callsIn := func(function string) []*ast.CallExpr {
		var calls []*ast.CallExpr
		ast.Inspect(functions[function], func(node ast.Node) bool {
			if call, ok := node.(*ast.CallExpr); ok {
				calls = append(calls, call)
			}
			return true
		})
		return calls
	}
	render := types.ExprString
	install, handlers := -1, -1
	for index, call := range callsIn("newHTTPControlPlaneProviders") {
		name := render(call.Fun)
		if name == "installGatewaySemanticOperationRoute" && install < 0 {
			install = index
			if len(call.Args) != 1 || render(call.Args[0]) != "builder" {
				t.Fatalf("installGatewaySemanticOperationRoute arguments = %d", len(call.Args))
			}
		}
		if name == "newHTTPControlPlaneSemanticHandlers" && handlers < 0 {
			handlers = index
		}
	}
	if install < 0 || handlers < 0 || install > handlers {
		t.Fatalf("install call %d, handler construction %d; want install first", install, handlers)
	}
	composed := false
	for _, call := range callsIn("installGatewaySemanticOperationRoute") {
		if render(call.Fun) != "builder.SetSemanticOperationRouter" || len(call.Args) != 1 {
			continue
		}
		address, _ := call.Args[0].(*ast.UnaryExpr)
		if address == nil {
			continue
		}
		router, _ := address.X.(*ast.CompositeLit)
		if router == nil || render(router.Type) != "hostSemanticOperationRouter" || len(router.Elts) != 1 {
			continue
		}
		field, _ := router.Elts[0].(*ast.KeyValueExpr)
		composed = field != nil && render(field.Key) == "tree" && render(field.Value) == "gatewayComposedTree"
	}
	if !composed {
		t.Fatal("production composition must install the host route over the composed tree")
	}
}
