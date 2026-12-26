package main

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-gateway/mcp/ebusstandard"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

const (
	commandBridgeProtocol = ebusgateway.TransportEbusdTCP
	commandBridgeAlias    = "ebusd"
	standardNamespace     = "ebus_standard"
	standardServicesTool  = ebusstandard.ToolServicesList
)

// The MCP catalog tools answer with pinned documents.
func TestStandardCatalogToolDocumentsArePinned(t *testing.T) {
	surface := newHTTPSurfaceFixture(t).surface
	server := surface.mcpServer
	previousFactory := activeHeatingFactory
	activeHeatingFactory = newOwningHeatingFactory()
	t.Cleanup(func() { activeHeatingFactory = previousFactory })
	t.Cleanup(clearResponderCapability)
	if err := installGatewayHTTPMCPSurface(gatewayHTTPMCPSurface{
		server: server, builder: surface.builder, cfg: &surface.cfg,
	}); err != nil {
		t.Fatal(err)
	}
	knownID := standardNamespace + ".service_data.start_counts"
	// Each digest pins the full MCP envelope, excluding the request timestamp.
	for _, tc := range []struct {
		tool, args     string
		envelopeSHA256 string
	}{
		{
			tool:           standardServicesTool,
			args:           `{}`,
			envelopeSHA256: "ae5a1edf83c9e1a06fdf7ae668177f924da0f47c70f4a2feb527b34d36f18fc4",
		},
		{
			tool:           ebusstandard.ToolCommandsList,
			args:           `{"pb":3}`,
			envelopeSHA256: "c40c7a958bcf9235702927fc470f9157610a23f8a977e21cc884d62ad04d1e56",
		},
		{
			tool:           ebusstandard.ToolCommandGet,
			args:           `{"id":"` + knownID + `"}`,
			envelopeSHA256: "2a1e3ba6f744d5d44f85710accebcf0422b10fe797324f2a973dfbb6b8c61c30",
		},
		{
			tool:           ebusstandard.ToolDecode,
			args:           `{"pb":3,"sb":4,"direction":"request","frame_type":"addressed","payload_hex":"0102"}`,
			envelopeSHA256: "3ba826a8ce5781bf0e8835255aaa474b668b7ca47916cb5208fc0ba67ea1dc23",
		},
	} {
		t.Run(tc.tool, func(t *testing.T) {
			mcpEnvelope := catalogEnvelopeWithoutTimestamp(t, standardToolEnvelope(t, server.Handler(), tc.tool, tc.args))
			if digest := fmt.Sprintf("%x", sha256.Sum256([]byte(mcpEnvelope))); digest != tc.envelopeSHA256 {
				t.Fatalf("MCP envelope SHA-256 = %s, want %s\nMCP envelope: %s", digest, tc.envelopeSHA256, mcpEnvelope)
			}
			var env struct {
				Data  map[string]any
				Error any
			}
			if err := json.Unmarshal([]byte(mcpEnvelope), &env); err != nil || env.Error != nil || env.Data["namespace"] != standardNamespace {
				t.Fatalf("catalog response = %s (%v)", mcpEnvelope, err)
			}
		})
	}
}

func catalogEnvelopeWithoutTimestamp(t *testing.T, body []byte) string {
	t.Helper()
	var env map[string]json.RawMessage
	if err := json.Unmarshal(body, &env); err != nil {
		t.Fatal(err)
	}
	var meta map[string]json.RawMessage
	if err := json.Unmarshal(env["meta"], &meta); err != nil {
		t.Fatal(err)
	}
	if len(meta["data_timestamp"]) == 0 {
		t.Fatal("catalog envelope is missing data_timestamp")
	}
	delete(meta, "data_timestamp")
	env["meta"] = mustMarshalResponderFixture(t, meta)
	return string(mustMarshalResponderFixture(t, env))
}

func TestResponderFactoryDocumentAndPublicEnvelopes(t *testing.T) {
	const endpoint = "fixture.invalid:9999"
	const serialPath = "/dev/ttyExample"
	bridge := string(commandBridgeProtocol)
	mixedCase := strings.NewReplacer("b", "B", "s", "S", "tcp", "TcP")
	previousFactory := activeHeatingFactory
	t.Cleanup(func() { activeHeatingFactory = previousFactory })
	t.Cleanup(clearResponderCapability)
	for _, tc := range []struct {
		name, protocol, network, endpoint string
		active                            string
		blocked                           bool
	}{
		{"ENH TCP", "enh", "tcp", endpoint, "ENH", false},
		{"ENS TCP", "ens", "tcp", endpoint, "ENS", false},
		{"ENH adapter-direct address", "enh", "tcp", "adapter-direct://" + endpoint, "ENH", true},
		{"ENS adapter-direct address", "ens", "tcp", "adapter-direct-ens://" + endpoint, "ENS", true},
		{"ENH bare serial path", "enh", "", serialPath, "ENH", true},
		{"ENH explicit TCP with device-shaped path", "enh", "tcp", serialPath, "ENH", false},
		{"ENS TCP URI with configured protocol", "ens", "", "ens://" + endpoint, "ENS", false},
		{"ENS TCP URI without configured protocol", "", "", "ens://" + endpoint, "", false},
		{"command bridge with ENH endpoint", commandBridgeAlias, "tcp", "enh://" + endpoint, bridge, false},
		{"command bridge alias", commandBridgeAlias, "tcp", endpoint, bridge, true},
		{"command bridge mixed-case alias", " " + mixedCase.Replace(commandBridgeAlias) + " ", "tcp", endpoint, bridge, true},
		{"command bridge canonical", bridge, "tcp", endpoint, bridge, true},
		{"command bridge mixed-case canonical", " " + mixedCase.Replace(bridge) + " ", "tcp", endpoint, bridge, true},
		{"plain UDP", "udp-plain", "udp", endpoint, "", false},
		{"plain TCP", "tcp-plain", "tcp", endpoint, "", false},
		{"adapter-direct protocol", "adapter-direct", "tcp", endpoint, "", false},
		{"empty protocol", "", "tcp", endpoint, "", false},
		{"unknown protocol", "unknown", "tcp", endpoint, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Planning alone exercises the real factory document without opening a transport.
			factory := newOwningHeatingFactory()
			activeHeatingFactory = factory
			plan := func(key, protocol, network, address string) {
				t.Helper()
				doc := mustMarshalResponderFixture(t, map[string]string{"protocol": protocol, "network": network, "address": address})
				plans, err := factory.Plan(driver.Config{Instance: key, Enabled: true, Transport: doc})
				if err != nil || len(plans) != 1 || string(plans[0].Instance) != key {
					t.Fatalf("Plan(%q) = %v, %v", key, plans, err)
				}
			}
			plan("primary", tc.protocol, tc.network, tc.endpoint)
			plan("other", "enh", "tcp", endpoint)
			wantDocument, wantPublic := expectedResponderEncodings(tc.active, tc.blocked)
			document, present, err := factory.StandardResponderCapability("primary")
			if err != nil || present != (wantDocument != "") || string(document) != wantDocument {
				t.Fatalf("factory document = (%s, %t, %v)\nwant = %s", document, present, err, wantDocument)
			}

			surface := httpSurfaceMCPFixture(t)
			surface.cfg.TransportConfig.Protocol = ebusgateway.TransportProtocol(tc.protocol)
			// This fixture has no live transport. A configured-only builder would
			// incorrectly claim support for the blocked cases.
			if err := installGatewayHTTPMCPSurface(surface); err != nil {
				t.Fatal(err)
			}
			assertStandardResponderSurfaces(t, surface.server, wantPublic)
		})
	}
}

func TestResponderInstallationReadsInstanceOwnership(t *testing.T) {
	previousFactory := activeHeatingFactory
	t.Cleanup(func() { activeHeatingFactory = previousFactory })
	t.Cleanup(clearResponderCapability)

	t.Run("before planning", func(t *testing.T) {
		surface := httpSurfaceMCPFixture(t)
		surface.cfg.TransportConfig.Protocol = ebusgateway.TransportENH
		surface.cfg.TransportConfig.Address = "adapter-direct://fixture.invalid:9999"
		activeHeatingFactory = newOwningHeatingFactory()
		if err := installGatewayHTTPMCPSurface(surface); err != nil {
			t.Fatal(err)
		}
		assertStandardResponderSurfaces(t, surface.server, "")
	})
}

func assertStandardResponderSurfaces(t *testing.T, server *mcp.Server, want string) {
	t.Helper()
	for _, surface := range []struct{ tool, args string }{
		{standardServicesTool, `{}`},
		{ebusstandard.ToolCommandsList, `{"pb":5}`},
		{ebusstandard.ToolCommandGet, `{"id":"fixture-unknown"}`},
		{ebusstandard.ToolDecode, `{"pb":5,"sb":4,"direction":"master_to_slave","frame_type":"MM","payload_hex":""}`},
	} {
		t.Run(surface.tool, func(t *testing.T) {
			assertResponderMember(t, standardToolEnvelope(t, server.Handler(), surface.tool, surface.args), want)
		})
	}
}

// These expectations encode the typed document and the legacy public member
// directly. Neither expectation passes through the production composer.
func expectedResponderEncodings(active string, blocked bool) (document, public string) {
	if active == "" {
		return "", ""
	}
	const (
		surfaces     = `["FF_03","FF_04","FF_05","FF_06"]`
		muxCode      = "transport_mux_bypass"
		bridgeCode   = "command_bridge_no_companion_listen"
		muxReason    = "runtime transport does not satisfy ResponderTransport (e.g. adapter-direct mux)"
		bridgeReason = commandBridgeAlias + " command bridge does not expose a responder-role emission primitive"
	)
	makeRow := func(transport, state, scope, list, reason string) (string, string) {
		publicReason := "null"
		if reason != "" {
			publicReason = fmt.Sprintf("%q", reason)
		}
		return fmt.Sprintf(`{"transport":%q,"state":%q,"scope":%q,"surfaces":%s,"reason":%q}`, transport, state, scope, list, reason),
			fmt.Sprintf(`{"reason":%s,"scope":%q,"state":%q,"surfaces":%s,"transport":%q}`, publicReason, scope, state, list, transport)
	}
	rowState, rowScope, rowSurfaces, rowReason := "supported", "partial", surfaces, ""
	if blocked {
		rowState, rowScope, rowSurfaces, rowReason = "blocked", "none", "[]", muxCode
	}
	enhTyped, enhPublic := makeRow("ENH", rowState, rowScope, rowSurfaces, rowReason)
	ensTyped, ensPublic := makeRow("ENS", rowState, rowScope, rowSurfaces, rowReason)
	bridgeTyped, bridgePublic := makeRow(string(commandBridgeProtocol), "blocked", "none", "[]", bridgeCode)
	activeCode, activeReason := "", ""
	switch {
	case active == string(commandBridgeProtocol):
		rowScope, rowSurfaces, activeCode, activeReason = "none", "[]", bridgeCode, bridgeReason
	case blocked:
		activeCode, activeReason = muxCode, muxReason
	}
	typedRefusal, publicRefusal := "", "null"
	if activeCode != "" {
		publicRefusal = fmt.Sprintf(`{"code":%q,"reason":%q}`, activeCode, activeReason)
		typedRefusal = `,"refusal":` + publicRefusal
	}
	return fmt.Sprintf(`{"version":"v1","active":{"transport":%q,"scope":%q,"surfaces":%s%s},"transports":[%s,%s,%s]}`,
			active, rowScope, rowSurfaces, typedRefusal, enhTyped, ensTyped, bridgeTyped),
		fmt.Sprintf(`{"active":{"refusal":%s,"scope":%q,"surfaces":%s,"transport":%q},"transports":[%s,%s,%s],"version":"v1"}`,
			publicRefusal, rowScope, rowSurfaces, active, enhPublic, ensPublic, bridgePublic)
}

func clearResponderCapability() {
	ebusstandard.SetResponderCapabilityProvider(nil)
}
