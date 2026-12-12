package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	ebusgoTransport "github.com/Project-Helianthus/helianthus-ebusgo/transport"
	"github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-gateway/mcp/ebusstandard"
	"github.com/Project-Helianthus/helianthus-gateway/portal"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

const (
	commandBridgeProtocol = ebusgateway.TransportEbusdTCP
	commandBridgeAlias    = "ebusd"
	standardNamespace     = "ebus_standard"
	standardServicesTool  = ebusstandard.ToolServicesList
)

// muxBypassTransport is a RawTransport that does NOT satisfy
// ResponderTransport. It models the adapter-direct mux's active path
// (cmd/gateway/main.go wireAdapterDirect -> mux.ActiveTransport()): the
// live transport implements RawTransport but has no SendResponderBytes
// primitive. Used in the Codex-P1 regression tests below.
type muxBypassTransport struct{}

func (muxBypassTransport) ReadByte() (byte, error)     { return 0, nil }
func (muxBypassTransport) Write(p []byte) (int, error) { return len(p), nil }
func (muxBypassTransport) Close() error                { return nil }

// responderCapableTransport is a RawTransport that ALSO satisfies
// ResponderTransport. Used to pin the "genuine ENH" branch: config says
// enh AND the live instance exposes the responder send primitive.
type responderCapableTransport struct{ muxBypassTransport }

func (responderCapableTransport) SendResponderBytes(payload []byte) (int, error) {
	return len(payload), nil
}

// Compile-time guards: these assertions codify the test contract so a
// future refactor of either interface breaks the tests at build time,
// not at runtime.
var (
	_ ebusgoTransport.RawTransport       = muxBypassTransport{}
	_ ebusgoTransport.RawTransport       = responderCapableTransport{}
	_ ebusgoTransport.ResponderTransport = responderCapableTransport{}
)

// TestResponderCapabilityProvider_CanonicalENH pins invariant I2 for the
// ENH raw alias: buildResponderCapabilityProvider MUST canonicalise to
// the "ENH" label that literally appears in transports[].
func TestResponderCapabilityProvider_CanonicalENH(t *testing.T) {
	provider := buildResponderCapabilityProvider(ebusgateway.Config{
		TransportConfig: ebusgateway.TransportConfig{
			Protocol: ebusgateway.TransportENH,
		},
	}, nil)
	if provider == nil {
		t.Fatalf("provider is nil; want non-nil for ENH")
	}
	cap := provider()
	if cap.Active.Transport != "ENH" {
		t.Fatalf("active.transport = %q; want %q", cap.Active.Transport, "ENH")
	}
	assertActiveInTransports(t, cap)
	if cap.Active.Scope != "partial" {
		t.Fatalf("ENH active.scope = %q; want %q", cap.Active.Scope, "partial")
	}
}

// TestResponderCapabilityProvider_CanonicalENS mirrors the ENH test for
// ENS.
func TestResponderCapabilityProvider_CanonicalENS(t *testing.T) {
	provider := buildResponderCapabilityProvider(ebusgateway.Config{
		TransportConfig: ebusgateway.TransportConfig{
			Protocol: ebusgateway.TransportENS,
		},
	}, nil)
	if provider == nil {
		t.Fatalf("provider is nil; want non-nil for ENS")
	}
	cap := provider()
	if cap.Active.Transport != "ENS" {
		t.Fatalf("active.transport = %q; want %q", cap.Active.Transport, "ENS")
	}
	assertActiveInTransports(t, cap)
	if cap.Active.Scope != "partial" {
		t.Fatalf("ENS active.scope = %q; want %q", cap.Active.Scope, "partial")
	}
}

// TestResponderCapabilityProvider_CanonicalEbusdTCP exercises both the
// canonical "ebusd-tcp" literal and the "ebusd" alias that the transport
// parser accepts. Both MUST resolve to active.transport = "ebusd-tcp"
// (matching the transports[] row label exactly).
func TestResponderCapabilityProvider_CanonicalEbusdTCP(t *testing.T) {
	for _, raw := range []ebusgateway.TransportProtocol{
		commandBridgeProtocol,
		ebusgateway.TransportProtocol(commandBridgeAlias),
		ebusgateway.TransportProtocol("EBUSD"),
		ebusgateway.TransportProtocol("  ebusd-tcp  "),
	} {
		provider := buildResponderCapabilityProvider(ebusgateway.Config{
			TransportConfig: ebusgateway.TransportConfig{
				Protocol: raw,
			},
		}, nil)
		if provider == nil {
			t.Fatalf("raw=%q: provider is nil; want non-nil", raw)
		}
		cap := provider()
		if cap.Active.Transport != "ebusd-tcp" {
			t.Fatalf("raw=%q: active.transport = %q; want %q", raw, cap.Active.Transport, "ebusd-tcp")
		}
		assertActiveInTransports(t, cap)
		if cap.Active.Scope != "none" {
			t.Fatalf("raw=%q: active.scope = %q; want %q", raw, cap.Active.Scope, "none")
		}
		if cap.Active.Refusal == nil || cap.Active.Refusal.Code != "command_bridge_no_companion_listen" {
			t.Fatalf("raw=%q: active.refusal = %+v; want code=command_bridge_no_companion_listen", raw, cap.Active.Refusal)
		}
	}
}

// TestResponderCapabilityProvider_UnknownTransport_OmitsCapability locks
// the fail-closed absence contract (§4.3 rule 1). Any transport string
// that does not canonicalise to ENH/ENS/ebusd-tcp MUST cause
// buildResponderCapabilityProvider to return nil, so the envelope
// composer omits meta.capabilities.responder entirely. This preserves
// I1 (exactly three rows at v1.1) without violating I2 (active must be
// in transports[]).
func TestResponderCapabilityProvider_UnknownTransport_OmitsCapability(t *testing.T) {
	for _, raw := range []ebusgateway.TransportProtocol{
		ebusgateway.TransportProtocol("banana"),
		ebusgateway.TransportProtocol("udp-plain"),
		ebusgateway.TransportProtocol("tcp-plain"),
		ebusgateway.TransportProtocol("adapter-direct"),
		ebusgateway.TransportProtocol(""),
	} {
		provider := buildResponderCapabilityProvider(ebusgateway.Config{
			TransportConfig: ebusgateway.TransportConfig{
				Protocol: raw,
			},
		}, nil)
		if provider != nil {
			t.Fatalf("raw=%q: provider is non-nil (active=%+v); want nil so envelope omits capability", raw, provider().Active)
		}
	}
}

// assertActiveInTransports is the local I2 guard: active.transport MUST
// literally appear as one of the transports[] row labels.
func assertActiveInTransports(t *testing.T, cap ebusstandard.ResponderCapability) {
	t.Helper()
	if len(cap.Transports) != 3 {
		t.Fatalf("transports[] has %d rows; want 3 (I1 at v1.1)", len(cap.Transports))
	}
	for _, row := range cap.Transports {
		if row.Transport == cap.Active.Transport {
			return
		}
	}
	var labels []string
	for _, row := range cap.Transports {
		labels = append(labels, row.Transport)
	}
	t.Fatalf("I2 violated: active.transport=%q not in transports[]=%v", cap.Active.Transport, labels)
}

// TestResponderCapabilityProvider_AdapterDirect_WithoutResponderSupport_DowngradesToNone
// locks the Codex P1 fix on PR #509. The adapter-direct URI mode keeps
// cfg.TransportConfig.Protocol == "enh" while wireAdapterDirect installs
// a mux.ActiveTransport() that does NOT satisfy ResponderTransport. The
// provider must downgrade active.scope to "none" with an explicit
// refusal, NOT over-advertise "partial" from the config string alone.
func TestResponderCapabilityProvider_AdapterDirect_WithoutResponderSupport_DowngradesToNone(t *testing.T) {
	provider := buildResponderCapabilityProvider(ebusgateway.Config{
		TransportConfig: ebusgateway.TransportConfig{
			Protocol: ebusgateway.TransportENH,
		},
	}, muxBypassTransport{})
	if provider == nil {
		t.Fatalf("provider is nil; want non-nil with explicit refusal")
	}
	cap := provider()
	if cap.Active.Transport != "ENH" {
		t.Fatalf("active.transport = %q; want %q (I2 — enum literal preserved)", cap.Active.Transport, "ENH")
	}
	if cap.Active.Scope != "none" {
		t.Fatalf("active.scope = %q; want %q (mux bypass must downgrade from partial)", cap.Active.Scope, "none")
	}
	if len(cap.Active.Surfaces) != 0 {
		t.Fatalf("active.surfaces = %v; want [] (no surfaces when scope=none)", cap.Active.Surfaces)
	}
	if cap.Active.Refusal == nil {
		t.Fatalf("active.refusal = nil; want non-nil with transport_mux_bypass code")
	}
	if cap.Active.Refusal.Code != "transport_mux_bypass" {
		t.Fatalf("active.refusal.code = %q; want %q", cap.Active.Refusal.Code, "transport_mux_bypass")
	}
	if cap.Active.Refusal.Reason == "" {
		t.Fatalf("active.refusal.reason is empty; want explanatory string about ResponderTransport")
	}
	assertActiveInTransports(t, cap)
}

// TestResponderCapabilityProvider_ENH_WithActualResponderSupport_ReportsPartial
// pins the positive path: config=enh AND the live instance satisfies
// ResponderTransport (the canonical ENH transport in production). The
// provider must emit scope=partial with surfaces FF_03..FF_06.
func TestResponderCapabilityProvider_ENH_WithActualResponderSupport_ReportsPartial(t *testing.T) {
	provider := buildResponderCapabilityProvider(ebusgateway.Config{
		TransportConfig: ebusgateway.TransportConfig{
			Protocol: ebusgateway.TransportENH,
		},
	}, responderCapableTransport{})
	if provider == nil {
		t.Fatalf("provider is nil; want non-nil for genuine ENH")
	}
	cap := provider()
	if cap.Active.Transport != "ENH" {
		t.Fatalf("active.transport = %q; want %q", cap.Active.Transport, "ENH")
	}
	if cap.Active.Scope != "partial" {
		t.Fatalf("active.scope = %q; want %q (genuine ENH responder)", cap.Active.Scope, "partial")
	}
	if len(cap.Active.Surfaces) != 4 {
		t.Fatalf("active.surfaces = %v; want 4 FF_0x surfaces", cap.Active.Surfaces)
	}
	if cap.Active.Refusal != nil {
		t.Fatalf("active.refusal = %+v; want nil on genuine ENH path", cap.Active.Refusal)
	}
	assertActiveInTransports(t, cap)
}

// TestResponderCapabilityProvider_MuxBypass_DowngradesMatchingTransportRow
// locks the Codex round-3 P1 finding on PR #509: when active is
// downgraded to scope=none because the runtime mux does not satisfy
// ResponderTransport, the matching transports[] row MUST also be
// downgraded to state="blocked", scope="none", surfaces=[],
// reason="transport_mux_bypass". Otherwise a consumer joining
// active.transport to the row set sees contradictory metadata
// (active.scope=none but row.scope=partial), violating invariant I3.
//
// Per Interpretation A (the adapter-direct mux is a shared runtime
// wrapper across ENH/ENS upstreams), both ENH and ENS rows downgrade
// whenever the bypass is detected regardless of which canonical enum
// is active. The ebusd-tcp row is left untouched with its own reason.
func TestResponderCapabilityProvider_MuxBypass_DowngradesMatchingTransportRow(t *testing.T) {
	for _, canonical := range []ebusgateway.TransportProtocol{
		ebusgateway.TransportENH,
		ebusgateway.TransportENS,
	} {
		provider := buildResponderCapabilityProvider(ebusgateway.Config{
			TransportConfig: ebusgateway.TransportConfig{Protocol: canonical},
		}, muxBypassTransport{})
		if provider == nil {
			t.Fatalf("canonical=%q: provider is nil", canonical)
		}
		cap := provider()
		if len(cap.Transports) != 3 {
			t.Fatalf("canonical=%q: transports[] has %d rows; want 3 (I1)", canonical, len(cap.Transports))
		}

		var enhRow, ensRow, ebusdRow *ebusstandard.TransportRow
		for i := range cap.Transports {
			row := &cap.Transports[i]
			switch row.Transport {
			case "ENH":
				enhRow = row
			case "ENS":
				ensRow = row
			case "ebusd-tcp":
				ebusdRow = row
			}
		}
		if enhRow == nil || ensRow == nil || ebusdRow == nil {
			t.Fatalf("canonical=%q: missing expected row (ENH=%v ENS=%v ebusd-tcp=%v)", canonical, enhRow, ensRow, ebusdRow)
		}

		// Both ENH and ENS rows must be downgraded — the mux is shared.
		for _, row := range []*ebusstandard.TransportRow{enhRow, ensRow} {
			if row.State != "blocked" {
				t.Fatalf("canonical=%q: %s row.state = %q; want %q", canonical, row.Transport, row.State, "blocked")
			}
			if row.Scope != "none" {
				t.Fatalf("canonical=%q: %s row.scope = %q; want %q", canonical, row.Transport, row.Scope, "none")
			}
			if len(row.Surfaces) != 0 {
				t.Fatalf("canonical=%q: %s row.surfaces = %v; want []", canonical, row.Transport, row.Surfaces)
			}
			if row.Reason != "transport_mux_bypass" {
				t.Fatalf("canonical=%q: %s row.reason = %q; want %q", canonical, row.Transport, row.Reason, "transport_mux_bypass")
			}
		}

		// ebusd-tcp row must be untouched (its own state/reason).
		if ebusdRow.State != "blocked" || ebusdRow.Scope != "none" {
			t.Fatalf("canonical=%q: ebusd-tcp row state/scope disturbed: %+v", canonical, ebusdRow)
		}
		if ebusdRow.Reason != "command_bridge_no_companion_listen" {
			t.Fatalf("canonical=%q: ebusd-tcp row.reason = %q; want %q (must NOT be overwritten by mux bypass)", canonical, ebusdRow.Reason, "command_bridge_no_companion_listen")
		}

		assertActiveInTransports(t, cap)
		assertI3ActiveScopeMatchesRow(t, cap)
	}
}

// assertI3ActiveScopeMatchesRow is the invariant I3 guard:
// active.scope MUST equal transports[x].scope where x.transport ==
// active.transport.
func assertI3ActiveScopeMatchesRow(t *testing.T, cap ebusstandard.ResponderCapability) {
	t.Helper()
	for _, row := range cap.Transports {
		if row.Transport == cap.Active.Transport {
			if row.Scope != cap.Active.Scope {
				t.Fatalf("I3 violated: active.transport=%q active.scope=%q but row.scope=%q",
					cap.Active.Transport, cap.Active.Scope, row.Scope)
			}
			return
		}
	}
	// I2 would have flagged absence already; safe to return.
}

// TestResponderCapabilityProvider_I3_ActiveScopeEqualsTransportRowScope
// sweeps every canonical-protocol × transport-instance branch and
// asserts invariant I3 holds unconditionally.
func TestResponderCapabilityProvider_I3_ActiveScopeEqualsTransportRowScope(t *testing.T) {
	cases := []struct {
		name     string
		protocol ebusgateway.TransportProtocol
		instance ebusgoTransport.RawTransport
	}{
		{"ENH/nil", ebusgateway.TransportENH, nil},
		{"ENH/responder-capable", ebusgateway.TransportENH, responderCapableTransport{}},
		{"ENH/mux-bypass", ebusgateway.TransportENH, muxBypassTransport{}},
		{"ENS/nil", ebusgateway.TransportENS, nil},
		{"ENS/responder-capable", ebusgateway.TransportENS, responderCapableTransport{}},
		{"ENS/mux-bypass", ebusgateway.TransportENS, muxBypassTransport{}},
		{"ebusd-tcp/nil", ebusgateway.TransportEbusdTCP, nil},
		{"ebusd-tcp/mux-bypass", ebusgateway.TransportEbusdTCP, muxBypassTransport{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			provider := buildResponderCapabilityProvider(ebusgateway.Config{
				TransportConfig: ebusgateway.TransportConfig{Protocol: tc.protocol},
			}, tc.instance)
			if provider == nil {
				t.Fatalf("provider is nil for %s", tc.name)
			}
			cap := provider()
			assertActiveInTransports(t, cap)
			assertI3ActiveScopeMatchesRow(t, cap)
		})
	}
}

// TestResponderCapabilityProvider_ENS_WithMuxBypass_ReportsNone mirrors
// the ENH mux-bypass test for ENS: --address=adapter-direct-ens:// can
// keep Protocol=="ens" but the mux active transport still does not
// satisfy ResponderTransport. Must downgrade to scope=none.
func TestResponderCapabilityProvider_ENS_WithMuxBypass_ReportsNone(t *testing.T) {
	provider := buildResponderCapabilityProvider(ebusgateway.Config{
		TransportConfig: ebusgateway.TransportConfig{
			Protocol: ebusgateway.TransportENS,
		},
	}, muxBypassTransport{})
	if provider == nil {
		t.Fatalf("provider is nil; want non-nil with explicit refusal")
	}
	cap := provider()
	if cap.Active.Transport != "ENS" {
		t.Fatalf("active.transport = %q; want %q", cap.Active.Transport, "ENS")
	}
	if cap.Active.Scope != "none" {
		t.Fatalf("active.scope = %q; want %q (ENS mux bypass)", cap.Active.Scope, "none")
	}
	if cap.Active.Refusal == nil || cap.Active.Refusal.Code != "transport_mux_bypass" {
		t.Fatalf("active.refusal = %+v; want code=transport_mux_bypass", cap.Active.Refusal)
	}
	assertActiveInTransports(t, cap)
}

// TestM5Portal_EbusStandardServer_WiredInProduction asserts that the
// gateway bootstrap hands the MCP sub-server into portal.Options. The
// production wiring in main.go does:
//
//	portal.NewHandler(portal.Options{
//	    ...
//	    EbusStandardServer: mcpServer.EbusStandardServer(),
//	})
//
// This smoke test mirrors that exact assignment. If mcp.NewServer stops
// installing the ebus_standard sub-server, or if the accessor goes nil,
// this test fails — preventing the regression flagged by Codex P1 on
// PR #507 (portal.Options.EbusStandardServer omitted -> all four
// /api/v1/ebus-standard/* routes return 404 in the real gateway process
// despite tests with fakes passing).
func TestM5Portal_EbusStandardServer_WiredInProduction(t *testing.T) {
	mcpServer, err := mcp.NewServer(emptyMCPRegistry{}, nil)
	if err != nil {
		t.Fatalf("mcp.NewServer: %v", err)
	}

	sub := mcpServer.EbusStandardServer()
	if sub == nil {
		t.Fatalf("mcpServer.EbusStandardServer() is nil — RegisterEbusStandardTools not installed inside NewServer")
	}

	// Exercise the exact assignment main.go uses. This must compile:
	// mcp.EbusStandardSubServer -> portal.PortalEbusStandardServer
	// (structural-typing compatibility is load-bearing — if either
	// interface drifts, the production wiring breaks at build time.)
	opts := standardPortalOptions(mcpServer)
	if opts.EbusStandardServer == nil {
		t.Fatalf("portal.Options.EbusStandardServer is nil after assignment")
	}

	// Dispatch a live call through the assigned interface to verify the
	// method set reaches the real catalog, not a typed-nil wrapper.
	data := opts.EbusStandardServer.ServicesList()
	if data == nil {
		t.Fatalf("EbusStandardServer.ServicesList() returned nil — catalog not reachable")
	}
	if ns, ok := data["namespace"].(string); !ok || ns != standardNamespace {
		t.Fatalf("ServicesList() namespace = %v, want %s", data["namespace"], standardNamespace)
	}
}

func TestResponderFactoryDocumentAndPublicEnvelopes(t *testing.T) {
	const endpoint = "fixture.invalid:9999"
	const serialPath = "/dev/ttyExample"
	bridge := string(commandBridgeProtocol)
	mixedCase := strings.NewReplacer("b", "B", "s", "S", "tcp", "TcP")
	previousFactory, previousConnection := activeHeatingFactory, activeHeatingConnection
	activeHeatingConnection = nil
	t.Cleanup(func() { activeHeatingFactory, activeHeatingConnection = previousFactory, previousConnection })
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
			factory := newLentHeatingFactory(nil)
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

func TestResponderInstallationKeepsLendingAuthority(t *testing.T) {
	previousFactory, previousConnection := activeHeatingFactory, activeHeatingConnection
	t.Cleanup(func() { activeHeatingFactory, activeHeatingConnection = previousFactory, previousConnection })
	t.Cleanup(clearResponderCapability)

	t.Run("before planning", func(t *testing.T) {
		surface := httpSurfaceMCPFixture(t)
		surface.cfg.TransportConfig.Protocol = ebusgateway.TransportENH
		surface.cfg.TransportConfig.Address = "adapter-direct://fixture.invalid:9999"
		surface.gateway.Transport = muxBypassTransport{}
		activeHeatingConnection = newHeatingConnection()
		activeHeatingFactory = newLentHeatingFactory(activeHeatingConnection.lend)
		if err := installGatewayHTTPMCPSurface(surface); err != nil {
			t.Fatal(err)
		}
		_, want := expectedResponderEncodings("ENH", true)
		assertStandardResponderSurfaces(t, surface.server, want)

		// The same unplanned factory has no answer in a driver-owned composition.
		activeHeatingConnection = nil
		surface = httpSurfaceMCPFixture(t)
		if err := installGatewayHTTPMCPSurface(surface); err != nil {
			t.Fatal(err)
		}
		assertStandardResponderSurfaces(t, surface.server, "")
	})
	for _, tc := range []struct {
		name    string
		lending bool
		lent    bool
	}{
		{"between ready generations", true, false},
		{"running lent instance", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			surface := httpSurfaceMCPFixture(t)
			surface.cfg.TransportConfig.Protocol = ebusgateway.TransportENS
			surface.gateway.Transport = responderCapableTransport{}
			factory := &responderFactoryFixture{lent: tc.lent, lookupErr: fmt.Errorf("document must not be read")}
			installGatewayResponderCapability(*surface.cfg, surface.gateway, factory, tc.lending)
			_, want := expectedResponderEncodings("ENS", false)
			assertStandardResponderSurfaces(t, surface.server, want)
			if tc.lending && len(factory.ownershipKeys) != 0 {
				t.Fatalf("active lending connection made ownership calls: %v", factory.ownershipKeys)
			}
			if !tc.lending {
				assertResponderLookup(t, factory, false)
			} else if len(factory.lookupKeys) != 0 {
				t.Fatalf("active lending connection made document calls: %v", factory.lookupKeys)
			}
		})
	}
}

func assertStandardResponderSurfaces(t *testing.T, server *mcp.Server, want string) {
	t.Helper()
	handler := portal.NewHandler(standardPortalOptions(server))
	prefix := "/api/v1/" + strings.ReplaceAll(standardNamespace, "_", "-") + "/"
	for _, surface := range []struct{ tool, args, route string }{
		{standardServicesTool, `{}`, "services"},
		{ebusstandard.ToolCommandsList, `{"pb":5}`, "commands?pb=5"},
		{ebusstandard.ToolCommandGet, `{"id":"fixture-unknown"}`, "command?id=fixture-unknown"},
		{ebusstandard.ToolDecode, `{"pb":5,"sb":4,"direction":"master_to_slave","frame_type":"MM","payload_hex":""}`, "decode?pb=5&sb=4&direction=master_to_slave&frame_type=MM&payload_hex="},
	} {
		t.Run(surface.route, func(t *testing.T) {
			assertResponderMember(t, standardToolEnvelope(t, server.Handler(), surface.tool, surface.args), want)
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, prefix+surface.route, nil))
			if recorder.Code != http.StatusOK {
				t.Fatalf("Portal %s returned %d: %s", surface.route, recorder.Code, recorder.Body.String())
			}
			assertResponderMember(t, recorder.Body.Bytes(), want)
		})
	}
}

func standardPortalOptions(server *mcp.Server) portal.Options {
	return portal.Options{EbusStandardServer: server.EbusStandardServer()}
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
