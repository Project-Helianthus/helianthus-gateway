//go:build monitor_session_fixture && !release

package main

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"testing"

	gatewaycore "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/graphql"
	graphqlgo "github.com/graphql-go/graphql"
)

func TestB503RegisteredFactorySettledMonitor(t *testing.T) {
	const target = 21
	const probeFrame = "10>15 b503:0001"
	const monitorFrame = "10>15 b503:0003"
	for _, reverse := range []bool{false, true} {
		name := "MCP enable, GraphQL read and disable"
		if reverse {
			name = "GraphQL enable, MCP disable"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)
			factory, frames := newLentHeatingFactory(nil).NewB503SyntheticFixture(t, heatingInstanceKey)
			previousFactory := activeHeatingFactory
			activeHeatingFactory = factory
			t.Cleanup(func() { activeHeatingFactory = previousFactory })

			surface := httpSurfaceMCPFixture(t)
			decoy := &pf02Wire{connectedBarrierWire: connectedBarrierWire{connectedCountingWire: newConnectedPublicationWire()}}
			cfg := connectedPublicationConfig()
			cfg.Transport = decoy
			gateway, err := gatewaycore.New(ctx, cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := gateway.Close(); err != nil {
					t.Error(err)
				}
			})
			gateway.Start(ctx)
			surface.gateway = gateway
			surface.sourceProvider = func() (byte, bool) { return gatewaySource, true }
			if err := installGatewayHTTPMCPSurface(surface); err != nil {
				t.Fatal(err)
			}
			schema, err := graphql.NewQuerySchema(surface.builder)
			if err != nil {
				t.Fatal(err)
			}
			handler := surface.server.Handler()

			runGraph := func(query string) *graphqlgo.Result {
				return graphqlgo.Do(graphqlgo.Params{Schema: schema, RequestString: query, Context: ctx})
			}
			graphData := func(query, field string) map[string]any {
				t.Helper()
				result := runGraph(query)
				if len(result.Errors) != 0 {
					t.Fatalf("GraphQL %s errors: %+v", field, result.Errors)
				}
				return result.Data.(map[string]any)[field].(map[string]any)
			}
			assertSession := func(state string, owned bool) {
				t.Helper()
				args := fmt.Sprintf(`{"target_address":%d}`, target)
				envelope := mcpCallToolEnvelope(t, handler, b503SessionTool, args)
				graph := graphData(b503SessionQuery, "session")
				for _, data := range []map[string]any{envelope["data"].(map[string]any), graph} {
					if data["state"] != state || data["owned"] != owned {
						t.Fatalf("session = %+v, want %s owned=%t", data, state, owned)
					}
				}
			}
			assertFrames := func(want ...string) {
				t.Helper()
				if got := frames(); !slices.Equal(got, want) {
					t.Fatalf("driver frames = %v, want %v", got, want)
				}
				if got := decoy.sent(); got != (pf02WireActivity{}) {
					t.Fatalf("gateway transport activity = %+v, want zero", got)
				}
			}
			assertGraphError := func(action, token string, address byte, field, code string) {
				t.Helper()
				result := runGraph(fmt.Sprintf(b503MonitorQuery, action, token, address, field))
				if len(result.Errors) != 1 || result.Errors[0].Message != "b503mcp: "+code {
					t.Fatalf("GraphQL %s at %d errors = %+v, want %s", action, address, result.Errors, code)
				}
			}

			if reverse {
				query := fmt.Sprintf(b503MonitorQuery, "enable", "", target, "issuer_token")
				token, _ := graphData(query, "monitor")["issuer_token"].(string)
				if token == "" {
					t.Fatal("GraphQL enable did not issue an ownership token")
				}
				assertSession("Active", true)
				assertFrames(monitorFrame)
				if got := callSharedMonitor(t, handler, "disable", token, target)["disabled"]; got != true {
					t.Fatalf("MCP disable = %v, want true", got)
				}
				assertSession("Idle", false)
				assertFrames(monitorFrame)
				return
			}

			assertSession("Idle", false)
			assertFrames(probeFrame)
			token, _ := callSharedMonitor(t, handler, "enable", "", target)["issuer_token"].(string)
			if token == "" {
				t.Fatal("MCP enable did not issue an ownership token")
			}
			assertSession("Active", true)
			assertFrames(monitorFrame)
			assertGraphError("enable", "", target, "issuer_token", "UNKNOWN")
			assertGraphError("disable", token+"-other", target, "disabled", "SESSION_BUSY")
			assertGraphError("disable", token, 8, "disabled", "SESSION_BUSY")
			assertSession("Active", true)
			assertFrames()
			query := fmt.Sprintf(b503MonitorQuery, "read", token, target, "raw_hex")
			if got := graphData(query, "monitor")["raw_hex"]; got != "ab01" {
				t.Fatalf("GraphQL monitor data = %v, want ab01", got)
			}
			assertFrames(monitorFrame)
			query = fmt.Sprintf(b503MonitorQuery, "disable", token, target, "disabled")
			if got := graphData(query, "monitor")["disabled"]; got != true {
				t.Fatalf("GraphQL disable = %v, want true", got)
			}
			assertSession("Idle", false)
			assertGraphError("read", token, target, "raw_hex", "SESSION_BUSY")
			assertFrames(monitorFrame)
			assertGraphError("enable", "", target, "issuer_token", "UNKNOWN")
			assertFrames()
		})
	}
}

func callSharedMonitor(t *testing.T, handler http.Handler, action, token string, target byte) map[string]any {
	t.Helper()
	args := fmt.Sprintf(`{"action":%q,"issuer_token":%q,"target_address":%d}`, action, token, target)
	return mcpCallToolEnvelope(t, handler, b503MonitorTool, args)["data"].(map[string]any)
}
