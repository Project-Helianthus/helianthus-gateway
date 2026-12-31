package main

import (
	"bytes"
	"context"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/releasecheck"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semanticview"
	"github.com/Project-Helianthus/helianthus-gateway/m2mgraphql"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-gateway/portal/catalogv1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/host"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/graph"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/projection"
)

const (
	graphPeerDevice  = "synthetic-energy-peer"
	graphPeerSibling = "synthetic-sibling"
	graphPeerLens    = "lens.energy_flow"
)

// composedGraphPeers is one composed host serving the graph and the Portal for
// two configured energy-manager peers of one family.
type composedGraphPeers struct {
	t                *testing.T
	ctx              context.Context
	primary, sibling *composedEnergyPeer
	handler          http.Handler
	sidecars         *managedSidecarBindings
	clock            *haClock
}

// graphPeerVehicleFixture adds a connected vehicle below the first EVSE of the
// shared two-EVSE peer: one EV entity and its commissioning use case.
func graphPeerVehicleFixture(t *testing.T, fixture energyPeerFixture, device string) energyPeerFixture {
	t.Helper()
	address := fmt.Sprintf(`[{"device":"d:_n:%s"},{"entity":[1,1]}]`, device)
	replace := func(document, old, new string) string {
		t.Helper()
		if strings.Count(document, old) != 1 {
			t.Fatalf("peer fixture does not hold %q once", old)
		}
		return strings.Replace(document, old, new, 1)
	}
	fixture.Discovery = replace(fixture.Discovery, `%s,%s,%s]},{"featureInformation`,
		`%s,%s,%s,[{"description":[{"entityAddress":`+address+`},{"entityType":"EV"}]}]]},{"featureInformation`)
	fixture.UseCases = replace(fixture.UseCases, `%s,%s]`,
		`%s,%s,[{"address":`+address+`},{"actor":"EV"},{"useCaseSupport":[[{"useCaseName":"evCommissioningAndConfiguration"},{"useCaseVersion":"1.0.1"},{"useCaseAvailable":true},{"scenarioSupport":[1]},{"useCaseDocumentSubRevision":"release"}]]}]]`)
	return fixture
}

// startComposedGraphPeers composes the configured host and its served GraphQL,
// MCP, Portal and Portal catalog routes, and acquires both peers over their own
// synthetic wires. Only the host clock is replaced, so that it can be held while
// the surfaces are read: a power reading of these peers is fresh for two
// seconds. The first peer has a connected vehicle; the sibling has none and
// reports other values. Both notify their readings at the held instant.
func startComposedGraphPeers(t *testing.T) *composedGraphPeers {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	t.Cleanup(cancel)
	var fixture energyPeerFixture
	raw, err := os.ReadFile("testdata/offline_acceptance/energy_peer.json")
	energyPeerRequire(t, err)
	energyPeerRequire(t, json.Unmarshal(raw, &fixture))
	vehicle := graphPeerVehicleFixture(t, fixture, graphPeerDevice)
	watts, siblingWatts := [2]int{3711, 4857}, [2]int{6217, 7441}
	wire := startEnergyPeerWire(t, &vehicle, graphPeerDevice, watts, [2]int{3923, 5147})
	options := energyPeerOptions(t, wire)
	usePeerFlags(t, options...)
	siblingWire := startEnergyPeerWire(t, &fixture, graphPeerSibling, siblingWatts, [2]int{6841, 7559})
	siblingOptions := energyPeerOptions(t, siblingWire)
	siblingRef := life.Ref{Driver: peerRef.Driver, Instance: graphPeerSibling}
	cfg, flags := parseGatewayFlagSet(t, energyPeerDeclaration(t, siblingOptions, siblingRef))
	old := flag.CommandLine
	flag.CommandLine = flags
	t.Cleanup(func() { flag.CommandLine = old })

	hub := newTestSemanticHub(t)
	sidecars := prepareManagedSidecars(ctx, cfg, hub, rctlGUID, nil)
	factories := gatewayDriverFactories()
	clock := &haClock{start: time.Now()}
	config := gatewayHostConfig(filepath.Join(energyPeerDir(t), "runtime-state.json"), sidecars.hostInstances)
	config.Clock = clock
	applyStartupRequirements(&config, factories)
	energyPeerRequire(t, gatewayTrustedHostConfig(&config))
	site, err := host.Open(ctx, config, factories...)
	energyPeerRequire(t, err)
	declarations := &declaredInstanceSnapshots{
		refs: map[runtimecontrol.DriverID]life.Ref{}, assets: configuredInstanceAssets(sidecars.hostInstances),
		snapshot: site.Snapshot, watch: site.WatchLifecycleCatalog, setDesired: site.SetDesired,
	}
	opened := &gatewayHost{site: site, stateDir: config.StateDir, declarations: declarations,
		driverHomes: soleDriverHomes(sidecars.hostInstances, site.Runtime().Plan().Instances)}
	for _, instance := range sidecars.hostInstances {
		ref := hostInstanceRef(instance)
		opened.configured = append(opened.configured, ref)
		if instance.statusID != "" {
			declarations.refs[instance.statusID] = ref
		}
	}
	t.Cleanup(func() {
		clock.hold(false)
		closeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := opened.Close(closeCtx); err != nil {
			t.Error(err)
		}
	})
	energyPeerRequire(t, opened.Start(ctx))
	energyPeerRequire(t, site.WaitInitial(ctx))

	contributions, err := newGatewayPortalCatalogContributions()
	energyPeerRequire(t, err)
	source := newGatewayPortalCatalogSource(contributions).(*gatewayPortalCatalogSource)
	source.now = clock.Now
	bindGatewayComposedSurfaces(opened, source)
	t.Cleanup(resetGatewayComposedSurfaces)
	pagesCtx, stopPages := context.WithCancel(ctx)
	pages := opened.followDriverPages(pagesCtx, contributions, factories)
	t.Cleanup(func() { stopPages(); <-pages })
	handler := graphPeerRoutes(t, cfg, &gatewayRuntimeControl{hub: hub}, source, clock)

	primary := &composedEnergyPeer{t: t, ctx: ctx, wire: wire, host: opened, sidecars: sidecars, ref: peerRef,
		surface: managedReplaySurface{t: t, mux: handler}, address: peerAddress(t, options)}
	sibling := *primary
	sibling.wire, sibling.ref, sibling.address = siblingWire, siblingRef, peerAddress(t, siblingOptions)
	link := watchPortalPeerMeasurement(ctx, wire, 0)
	siblingLink := watchPortalPeerMeasurement(ctx, siblingWire, 0)
	began := time.Now().Add(-time.Minute)
	pairPeerTestPartner(t, ctx, opened.site, wire.ski)
	measurement := acceptPortalPeerMeasurement(t, ctx, link)
	primary.acquisition(false, watts, began)
	sibling.pair()
	siblingMeasurement := acceptPortalPeerMeasurement(t, ctx, siblingLink)
	sibling.acquisition(false, siblingWatts, began)
	m06Wait(t, func() bool { return len(contributions.snapshot().Accepted) == 2 })

	clock.hold(true)
	at := clock.Now()
	for _, peer := range []struct {
		measurement *portalPeerMeasurement
		watts       [2]int
		peer        *composedEnergyPeer
	}{{measurement, watts, primary}, {siblingMeasurement, siblingWatts, &sibling}} {
		for index, value := range peer.watts {
			peer.measurement.counter++
			haPeerSend(t, peer.measurement.link, haNotification(t, peer.measurement.reply, peer.measurement.counter, index+1, peer.watts[0], value))
		}
		peer.peer.acquisition(false, peer.watts, at)
	}
	return &composedGraphPeers{t: t, ctx: ctx, primary: primary, sibling: &sibling, handler: handler,
		sidecars: &managedSidecarBindings{sidecars: sidecars, host: opened}, clock: clock}
}

// requireProductionGraphPeers runs the gateway itself over two synthetic peers,
// so that run assembles the host, mounts the HTTP routes and starts the machine
// GraphQL listener. Both configured peers have to reach the served graph and the
// served Portal catalog with their own resources, the typed charger read of that
// listener has to report each of them, the snapshot reads and the lens reads of
// the served GraphQL and MCP routes have to report each of them, and the mounted
// Portal has to state the shared semantic read that its client requires. The
// first peer has a connected vehicle, and the traversal and lens reads of those
// routes have to hold its connector's relations to the vehicle and to the
// session. The clock runs, so no reading is compared here.
func requireProductionGraphPeers(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	t.Cleanup(cancel)
	var fixture energyPeerFixture
	raw, err := os.ReadFile("testdata/offline_acceptance/energy_peer.json")
	energyPeerRequire(t, err)
	energyPeerRequire(t, json.Unmarshal(raw, &fixture))
	vehicle := graphPeerVehicleFixture(t, fixture, graphPeerDevice)
	wire := startEnergyPeerWire(t, &vehicle, graphPeerDevice, [2]int{3711, 4857}, [2]int{3923, 5147})
	options := energyPeerOptions(t, wire)
	usePeerFlags(t, options...)
	siblingWire := startEnergyPeerWire(t, &fixture, graphPeerSibling, [2]int{6217, 7441}, [2]int{6841, 7559})
	siblingRef := life.Ref{Driver: peerRef.Driver, Instance: graphPeerSibling}
	cfg, flags := parseGatewayFlagSet(t, energyPeerDeclaration(t, energyPeerOptions(t, siblingWire), siblingRef))
	commandLine := flag.CommandLine
	flag.CommandLine = flags
	t.Cleanup(func() { flag.CommandLine = commandLine })
	root := energyPeerDir(t)
	cfg.HTTPAddr, cfg.MDNSAdvertise = "127.0.0.1:0", false
	cfg.GraphQLPath, cfg.MCPPath = "/graphql", "/mcp"
	cfg.TransportConfig.Address, cfg.HeatingAdapterUnset = "", true
	cfg.InstanceGUID, cfg.InstanceGUIDSource = rctlGUID, "runtime_state"
	cfg.PortalConfigRoot = root
	cfg.RuntimeStatePath = filepath.Join(root, "runtime-state.json")
	cfg.SemanticCachePath = filepath.Join(root, "semantic-cache.json")
	// run keeps the address of its machine listener to itself, so the test
	// reserves one and configures it.
	certs := newM2MTLSCertificates(t)
	reserved, err := net.Listen("tcp", "127.0.0.1:0")
	energyPeerRequire(t, err)
	machineAddress := reserved.Addr().String()
	energyPeerRequire(t, reserved.Close())
	cfg.M2MGraphQL = ebusgateway.M2MGraphQLConfig{
		ListenAddr: machineAddress, ServerName: "m2m.gateway.test",
		ServerCertFile: certs.serverCertFile, ServerKeyFile: certs.serverKeyFile,
		AllowedAssets: []string{
			string(gatewayInstanceAsset(peerRef.Driver, peerRef.Instance)),
			string(gatewayInstanceAsset(siblingRef.Driver, siblingRef.Instance)),
		},
	}
	slices.Sort(cfg.M2MGraphQL.AllowedAssets)

	listener, listening := newM57Listener(), make(chan struct{})
	listen, release := listenHTTPControlPlane, startGatewayReleaseChecker
	t.Cleanup(func() { listenHTTPControlPlane, startGatewayReleaseChecker = listen, release })
	listenHTTPControlPlane = func(string, string) (net.Listener, error) {
		close(listening)
		return listener, nil
	}
	startGatewayReleaseChecker = func(*releasecheck.Checker, context.Context) {}
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- run(runCtx, cfg) }()
	t.Cleanup(func() {
		stop()
		if err := <-done; err != nil {
			t.Errorf("run: %v", err)
		}
	})
	select {
	case <-listening:
	case err := <-done:
		done <- err
		t.Fatalf("run returned before it served: %v", err)
	}

	transport := &http.Transport{DialContext: listener.dial}
	t.Cleanup(transport.CloseIdleConnections)
	proxy := httputil.NewSingleHostReverseProxy(&url.URL{Scheme: "http", Host: "synthetic-gateway"})
	proxy.Transport = transport
	g := &composedGraphPeers{t: t, ctx: ctx, handler: proxy}
	primary := &composedEnergyPeer{t: t, ctx: ctx, wire: wire, ref: peerRef,
		surface: managedReplaySurface{t: t, mux: proxy}}
	sibling := *primary
	sibling.wire, sibling.ref = siblingWire, siblingRef
	g.primary = primary
	peers := []*composedEnergyPeer{primary, &sibling}
	for _, h := range peers {
		if _, found := h.surface.find(string(h.ref.Driver), string(h.ref.Instance), "partners", 30*time.Second); !found {
			t.Fatalf("run hosts no configured peer %s", h.ref.Instance)
		}
		h.pair()
	}

	var served catalogv1.Catalog
	var page graph.ResourcePage
	peerInboundWait(t, 30*time.Second, "both peers in the served graph and Portal catalog", func() bool {
		page = g.resources(nil)
		served = portalDecodeCatalog(t, g.post("/graphql/portal/v1", json.RawMessage(portalCatalogRequest)))
		return !slices.ContainsFunc(peers, func(h *composedEnergyPeer) bool {
			asset := gatewayInstanceAsset(h.ref.Driver, h.ref.Instance)
			evses := 0
			for _, entry := range graphPeerListing(page, asset) {
				if entry.Kind == "resource.evse" && slices.ContainsFunc(served.Resources, func(row catalogv1.Resource) bool {
					return row.ID == string(entry.ResourceID) && row.Source.AssetID == string(asset)
				}) {
					evses++
				}
			}
			return evses != 2
		})
	})
	for _, row := range served.Resources {
		_, report := portalRowRecords(t, row)
		if report.Manifest.Lens == nil || string(*report.Manifest.Lens) != graphPeerLens {
			t.Fatalf("production report of %s names no lens: %+v", row.ID, report.Manifest)
		}
	}

	// The typed charger read of the listener that run started reports each peer at
	// the revision that the served graph holds. Its mapping outcome does not
	// follow the age of the reading, so the running clock does not change it.
	for _, h := range peers {
		asset := gatewayInstanceAsset(h.ref.Driver, h.ref.Instance)
		// The vehicle's peer also reports the status of its connector.
		items := 1
		if h == primary {
			items = 2
		}
		var current graphPeerCharger
		peerInboundWait(t, 30*time.Second, "the charger read of run at the graph revision of "+string(asset), func() bool {
			current = graphPeerChargerRead(t, ctx, machineAddress, certs, asset)
			page = g.resources(nil)
			return len(current.Projection.Dispositions) == items && slices.ContainsFunc(current.Projection.Dispositions, func(d projection.ProjectionDisposition) bool {
				return d.ItemID == "evse.ac.total_active_power" && len(d.SourceKeys) == 2
			}) &&
				slices.Contains(page.Members, graph.CutMember{AssetID: asset, SnapshotID: current.Snapshot.SnapshotID})
		})
		if current.Snapshot.AssetID != asset {
			t.Fatalf("charger read of %s answers for %s", asset, current.Snapshot.AssetID)
		}
		family := graphPeerResources(t, h, current.Snapshot)
		want := map[semreg.DefinitionID]graphPeerCitation{"evse.ac.total_active_power": graphPeerPowerCitation(family)}
		if h == primary {
			want["evse.status.connection"] = graphPeerCitation{sources: []semreg.ResourceID{family.ids[graphPeerPlug1]}}
		}
		report := g.requireReportNames(family, current.Projection, "target:gateway-semantic-evse", want)
		if len(report) != items {
			t.Fatalf("charger report of %s: %+v", asset, report)
		}
		power := report["evse.ac.total_active_power"]
		graphPeerOutcome(t, power, projection.ProjectionExact, "")
		for _, id := range power.Resources {
			if graphPeerOwner(page, id) != asset {
				t.Fatalf("charger report of %s cites %s, which the served graph does not list for it", asset, id)
			}
		}

		for _, slot := range []string{graphPeerEVSE1, graphPeerEVSE2} {
			g.requireServedLens(family.ids[slot], asset)
		}

		// The snapshot reads of run's own routes report this peer too, which
		// the charger listener does not show.
		for _, overGraphQL := range []bool{true, false} {
			var read semanticview.Asset
			if overGraphQL {
				read = g.graphQLSnapshot(h)
			} else {
				read = h.read(false)
			}
			if read.Snapshot == nil || read.Projection == nil || read.Snapshot.AssetID != asset ||
				read.Projection.SnapshotID != read.Snapshot.SnapshotID || read.Projection.Manifest.TargetID != "target:semantic-snapshot-read" ||
				read.Projection.Manifest.Lens == nil || string(*read.Projection.Manifest.Lens) != graphPeerLens {
				t.Fatalf("snapshot read of run for %s (GraphQL %t): %+v", asset, overGraphQL, read)
			}
			sources := []semreg.ResourceID{}
			for _, disposition := range read.Projection.Dispositions {
				if disposition.ItemID == "evse.ac.total_active_power" {
					for _, key := range disposition.SourceKeys {
						sources = append(sources, graphPeerSubject(t, key))
					}
				}
			}
			want := []semreg.ResourceID{family.ids[graphPeerEVSE1], family.ids[graphPeerEVSE2]}
			slices.Sort(sources)
			slices.Sort(want)
			if !slices.Equal(sources, want) {
				t.Fatalf("snapshot read of run for %s (GraphQL %t) reports %v, want %v", asset, overGraphQL, sources, want)
			}
		}
	}

	g.requireServedRelations(primary, &sibling)

	// The client reads no card unless the Portal that run mounted states the
	// shared semantic read, which it does only with that reader wired.
	response := httptest.NewRecorder()
	proxy.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/portal/api/v1/bootstrap", nil))
	var bootstrap struct {
		PortalRead struct {
			UnavailableOperations []string `json:"unavailable_operations"`
		} `json:"portal_read"`
	}
	energyPeerRequire(t, json.Unmarshal(response.Body.Bytes(), &bootstrap))
	if unavailable := bootstrap.PortalRead.UnavailableOperations; response.Code != http.StatusOK || unavailable == nil || len(unavailable) != 0 {
		t.Fatalf("the Portal of run lacks a read: %d %s", response.Code, response.Body.Bytes())
	}
}

// requireServedRelations waits for the published relations of the vehicle's
// connector and reads them from the traversal and the lens of the served routes:
// the connector holds both, a traversal from a far end holds its own, a lens
// walks the whole group, and the sibling's connector holds none.
func (g *composedGraphPeers) requireServedRelations(vehicle, sibling *composedEnergyPeer) {
	g.t.Helper()
	var snapshot semreg.Snapshot
	peerInboundWait(g.t, 30*time.Second, "the vehicle and session relations of the connector", func() bool {
		read := vehicle.read(false).Snapshot
		if read == nil || len(read.Relations) != 2 {
			return false
		}
		snapshot = *read
		return true
	})
	family := graphPeerResources(g.t, vehicle, snapshot)
	other := graphPeerResources(g.t, sibling, *sibling.read(false).Snapshot)
	plug := family.ids[graphPeerPlug1]
	toVehicle := graphPeerEdge(graphPeerVehicleTo, plug, family.ids[graphPeerVehicle])
	toSession := graphPeerEdge(graphPeerSessionTo, plug, family.ids[graphPeerSession])
	both := []string{toSession, toVehicle}
	slices.Sort(both)
	planes := []string{}
	for _, plane := range g.catalog().Planes {
		planes = append(planes, string(plane.ID))
	}
	for _, read := range []struct {
		family          graphPeerFamily
		slot            string
		traversal, lens []string
	}{
		{family, graphPeerPlug1, both, both},
		{family, graphPeerVehicle, []string{toVehicle}, both},
		{family, graphPeerSession, []string{toSession}, both},
		{other, graphPeerPlug1, []string{}, []string{}},
	} {
		id := read.family.ids[read.slot]
		var walk graph.TraversalPage
		g.graphRead(mcp.SemanticTraverseTool, "semantic_traversal", map[string]any{
			"cut_id": string(g.resources(nil).CutID), "entry": map[string]any{"kind": string(graph.EntryResource), "resource": string(id)},
			"planes": planes, "direction": string(graph.DirectionBoth), "depth": 1, "page_size": 1000,
		}, &walk)
		walked, lensed := []string{}, []string{}
		for _, relation := range walk.Relations {
			walked = append(walked, graphPeerEdge(relation.Definition.ID, relation.From, relation.To))
		}
		for _, relation := range g.requireServedLens(id, read.family.asset).Relations {
			lensed = append(lensed, graphPeerEdge(relation.Definition.ID, relation.From, relation.To))
		}
		slices.Sort(walked)
		slices.Sort(lensed)
		if !slices.Equal(walked, read.traversal) || !slices.Equal(lensed, read.lens) {
			g.t.Fatalf("relations of run at %q of %s: traversal %v want %v, lens %v want %v",
				read.slot, read.family.asset, walked, read.traversal, lensed, read.lens)
		}
	}
}

// graphPeerRoutes mounts the routes with the registrations of the gateway's
// HTTP server. The snapshot reads evaluate at the host clock.
func graphPeerRoutes(t *testing.T, cfg ebusgateway.Config, control *gatewayRuntimeControl, source *gatewayPortalCatalogSource, clock *haClock) http.Handler {
	t.Helper()
	cfg.PortalConfigRoot = energyPeerDir(t)
	snapshots := newGatewaySemanticSnapshotProvider(control)
	snapshots.now = clock.Now
	serveManagedInstanceAssets(snapshots, gatewayComposedSurfaceState.Load())
	builder, broadcast := composedSurfaceHTTPParts()
	query, snapshot, subscription, mcpServer, err := newHTTPControlPlaneSemanticHandlers(builder, broadcast, snapshots)
	energyPeerRequire(t, err)
	energyPeerRequire(t, attachGatewaySemanticGraph(mcpServer))
	mux := http.NewServeMux()
	routes := newHTTPControlPlaneRoutePlan(cfg, false)
	registerHTTPControlPlaneCoreRoutes(mux, routes, nil, query, snapshot, subscription, mcpServer)
	portalConfig := openGatewayPortalConfigRuntime(cfg)
	t.Cleanup(func() {
		if err := portalConfig.Close(); err != nil {
			t.Error(err)
		}
	})
	options, err := newGatewayHTTPPortalOptions(gatewayHTTPPortalSurface{cfg: cfg, runtimeControl: control,
		portalConfig: portalConfig, buildInfo: gatewayBuildInfo{ReleaseVersion: "0.0.0-fixture"}})
	energyPeerRequire(t, err)
	configureGatewayPortalSemanticRead(&options, snapshots)
	registerHTTPPortalRoutes(mux, routes.portalPath, options, source)
	return mux
}

// graphPeerLiteral renders graph arguments as GraphQL input literals.
func graphPeerLiteral(value any) string {
	switch v := value.(type) {
	case map[string]any:
		return "{" + graphPeerMembers(v) + "}"
	case []string:
		members := make([]string, len(v))
		for index := range v {
			members[index] = graphPeerLiteral(v[index])
		}
		return "[" + strings.Join(members, ",") + "]"
	case string:
		return fmt.Sprintf("%q", v)
	default:
		return fmt.Sprint(v)
	}
}

func graphPeerMembers(args map[string]any) string {
	members := make([]string, 0, len(args))
	for key, value := range args {
		members = append(members, key+":"+graphPeerLiteral(value))
	}
	slices.Sort(members)
	return strings.Join(members, ",")
}

func (g *composedGraphPeers) post(path string, body any) []byte {
	g.t.Helper()
	encoded, err := json.Marshal(body)
	energyPeerRequire(g.t, err)
	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, path, strings.NewReader(string(encoded)))
	request.Header.Set("Content-Type", "application/json")
	g.handler.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		g.t.Fatalf("%s: %d %s", path, response.Code, response.Body.Bytes())
	}
	return response.Body.Bytes()
}

// graphQL reads one canonical graph record from its GraphQL field.
func (g *composedGraphPeers) graphQL(field string, args map[string]any) []byte {
	g.t.Helper()
	query := "{ " + field
	if len(args) != 0 {
		query += "(" + graphPeerMembers(args) + ")"
	}
	var envelope struct {
		Data   map[string]string
		Errors []json.RawMessage
	}
	raw := g.post("/graphql", map[string]string{"query": query + " }"})
	energyPeerRequire(g.t, json.Unmarshal(raw, &envelope))
	if len(envelope.Errors) != 0 || envelope.Data[field] == "" {
		g.t.Fatalf("GraphQL %s: %s", field, raw)
	}
	return []byte(envelope.Data[field])
}

// GraphQL answers every selected member, including nulls for absent
// union arms. Omit those before the strict SemReg decoding on both hosts.
func (g *composedGraphPeers) graphQLSnapshot(h *composedEnergyPeer) semanticview.Asset {
	g.t.Helper()
	id := gatewayInstanceAsset(h.ref.Driver, h.ref.Instance)
	selection := m11Selection(reflect.TypeOf(semanticview.View{}))
	raw := g.post("/graphql", map[string]string{"query": fmt.Sprintf(`{ semantic_snapshot(asset_ids:[%q])%s }`, id, selection)})
	var envelope struct {
		Data   map[string]any
		Errors []json.RawMessage
	}
	decoder := json.NewDecoder(strings.NewReader(string(raw)))
	decoder.UseNumber()
	energyPeerRequire(g.t, decoder.Decode(&envelope))
	if len(envelope.Errors) != 0 {
		g.t.Fatalf("GraphQL snapshot: %s", raw)
	}
	encoded, err := json.Marshal(graphPeerPresent(envelope.Data["semantic_snapshot"]))
	energyPeerRequire(g.t, err)
	var view semanticview.View
	energyPeerRequire(g.t, json.Unmarshal(encoded, &view))
	if len(view.Assets) != 1 || view.Assets[0].AssetID != id || view.Assets[0].Snapshot == nil || view.Assets[0].Projection == nil {
		g.t.Fatalf("GraphQL snapshot of %s: %s", id, raw)
	}
	return view.Assets[0]
}

// snapshot compares both semantic reads at the held host clock.
func (g *composedGraphPeers) snapshot(h *composedEnergyPeer) semanticview.Asset {
	g.t.Helper()
	served := g.graphQLSnapshot(h)
	asset := h.read(false)
	if asset.Snapshot == nil || asset.Projection == nil {
		g.t.Fatalf("incomplete MCP snapshot of %s", served.AssetID)
	}
	for _, pair := range [][2]any{{asset.Snapshot, served.Snapshot}, {asset.Projection, served.Projection}} {
		left, err := json.Marshal(pair[0])
		energyPeerRequire(g.t, err)
		right, err := json.Marshal(pair[1])
		energyPeerRequire(g.t, err)
		if string(left) != string(right) {
			g.t.Fatalf("snapshot reads differ\nMCP     %s\nGraphQL %s", left, right)
		}
	}
	return asset
}

func graphPeerPresent(value any) any {
	switch v := value.(type) {
	case map[string]any:
		for key, member := range v {
			if member == nil {
				delete(v, key)
				continue
			}
			v[key] = graphPeerPresent(member)
		}
	case []any:
		for index := range v {
			v[index] = graphPeerPresent(v[index])
		}
	}
	return value
}

// graphRead issues one read over the semantic MCP tool and its GraphQL field
// with the same arguments, requires the same record from both and decodes it.
func (g *composedGraphPeers) graphRead(tool, field string, args map[string]any, out any) {
	g.t.Helper()
	fromMCP, failed := g.primary.surface.call(tool, args)
	if failed {
		g.t.Fatalf("semantic MCP %s: %s", tool, fromMCP)
	}
	fromGraphQL := g.graphQL(field, args)
	if left, right := graphPeerCanonical(g.t, fromMCP), graphPeerCanonical(g.t, fromGraphQL); left != right {
		g.t.Fatalf("%s differs from %s\nMCP     %s\nGraphQL %s", tool, field, left, right)
	}
	energyPeerRequire(g.t, json.Unmarshal(fromGraphQL, out))
}

func graphPeerCanonical(t *testing.T, raw []byte) string {
	t.Helper()
	decoder := json.NewDecoder(strings.NewReader(string(raw)))
	decoder.UseNumber()
	var value any
	energyPeerRequire(t, decoder.Decode(&value))
	encoded, err := json.Marshal(value)
	energyPeerRequire(t, err)
	return string(encoded)
}

func (g *composedGraphPeers) resources(filter map[string]any) graph.ResourcePage {
	g.t.Helper()
	args := map[string]any{"page_size": 1000}
	for key, value := range filter {
		args[key] = value
	}
	var page graph.ResourcePage
	g.graphRead(mcp.SemanticResourcesListTool, "semantic_resources", args, &page)
	if page.NextPage != "" || len(page.Excluded) != 0 || page.Completeness != graph.CutComplete {
		g.t.Fatalf("resource listing is not the whole cut: %+v", page)
	}
	return page
}

// lens reads lens.energy_flow of one cut, entered at the lens roots when entry
// is empty and at the resource otherwise.
func (g *composedGraphPeers) lens(cut semreg.Digest, entry semreg.ResourceID) graph.LensResult {
	g.t.Helper()
	point := map[string]any{"kind": string(graph.EntryLensRoots), "lens": graphPeerLens}
	if entry != "" {
		point = map[string]any{"kind": string(graph.EntryResource), "resource": string(entry)}
	}
	var result graph.LensResult
	g.graphRead(mcp.SemanticLensGetTool, "semantic_lens", graphPeerLensArgs(cut, point), &result)
	if result.Cut.CutID != cut || string(result.Lens) != graphPeerLens || result.NextPage != nil {
		g.t.Fatalf("lens answer is for another selector: %+v", result)
	}
	return result
}

func graphPeerLensArgs(cut semreg.Digest, entry map[string]any) map[string]any {
	return map[string]any{
		"cut_id": string(cut), "lens": graphPeerLens, "entry": entry,
		"direction": string(graph.DirectionBoth), "depth": 16, "page_size": 1000,
	}
}

// requireServedLens reads lens.energy_flow of the current cut at one resource
// over the semantic MCP tool and its GraphQL field. On a running clock the two
// reads are evaluated at different instants, so the evaluation alone is left out
// of the comparison.
func (g *composedGraphPeers) requireServedLens(id semreg.ResourceID, asset semreg.AssetID) graph.LensResult {
	g.t.Helper()
	page := g.resources(nil)
	args := graphPeerLensArgs(page.CutID, map[string]any{"kind": string(graph.EntryResource), "resource": string(id)})
	fromMCP, failed := g.primary.surface.call(mcp.SemanticLensGetTool, args)
	if failed {
		g.t.Fatalf("semantic MCP %s: %s", mcp.SemanticLensGetTool, fromMCP)
	}
	var results [2]graph.LensResult
	for index, raw := range [][]byte{fromMCP, g.graphQL("semantic_lens", args)} {
		energyPeerRequire(g.t, json.Unmarshal(raw, &results[index]))
		for fact := range results[index].Facts {
			results[index].Facts[fact].Evaluation = nil
		}
	}
	if !reflect.DeepEqual(results[0], results[1]) {
		g.t.Fatalf("lens reads differ\nMCP     %+v\nGraphQL %+v", results[0], results[1])
	}
	result := results[0]
	if result.Cut.CutID != page.CutID || result.Catalog != page.Catalog || string(result.Lens) != graphPeerLens ||
		!slices.ContainsFunc(result.Resources, func(reached graph.LensResource) bool {
			return reached.AssetID == asset && reached.Resource.ResourceID == id
		}) {
		g.t.Fatalf("lens of run at %s of %s: %+v", id, asset, result)
	}
	return result
}

type graphPeerCatalog struct {
	Digest  semreg.Digest   `json:"digest"`
	Entries []graph.Element `json:"entries"`
	Planes  []graph.Plane   `json:"planes"`
	Lenses  []graph.Lens    `json:"lenses"`
}

func (g *composedGraphPeers) catalog() graphPeerCatalog {
	g.t.Helper()
	var catalog graphPeerCatalog
	g.graphRead(mcp.SemanticCatalogGetTool, "semantic_element_catalog", map[string]any{}, &catalog)
	return catalog
}

// awaitExpiry waits, on a running clock, until no observation of either peer is
// available. An electrical observation is kept for two seconds.
func (g *composedGraphPeers) awaitExpiry() {
	g.t.Helper()
	peerInboundWait(g.t, 15*time.Second, "expired observations of both peers", func() bool {
		for _, h := range []*composedEnergyPeer{g.primary, g.sibling} {
			evaluation := h.read(false).Evaluation
			if evaluation == nil || len(evaluation.Facts) == 0 || slices.ContainsFunc(evaluation.Facts, func(fact semreg.EvaluatedFact) bool {
				return fact.EffectiveAvailability != semreg.AvailabilityUnavailable
			}) {
				return false
			}
		}
		return true
	})
}

// graphPeerFamily is the graph identity of one acquired peer: its resources by
// kind and anchor below the peer's device, read from the served snapshot.
type graphPeerFamily struct {
	peer     *composedEnergyPeer
	asset    semreg.AssetID
	snapshot semreg.Snapshot
	ids      map[string]semreg.ResourceID
}

const (
	graphPeerEVSE1     = "resource.evse entity/1"
	graphPeerEVSE2     = "resource.evse entity/2"
	graphPeerPlug1     = "resource.connector entity/1/connector"
	graphPeerPlug2     = "resource.connector entity/2/connector"
	graphPeerStation   = "resource.charging_station "
	graphPeerVehicle   = "resource.vehicle entity/1.1"
	graphPeerSession   = "resource.charging_session entity/1/connector/session"
	graphPeerVehicleTo = "evse.relation.connector_vehicle"
	graphPeerSessionTo = "evse.relation.connector_session"
)

func (g *composedGraphPeers) family(h *composedEnergyPeer) graphPeerFamily {
	g.t.Helper()
	return graphPeerResources(g.t, h, *g.snapshot(h).Snapshot)
}

// graphPeerResources indexes the resources of one peer snapshot by kind and
// slot below the peer's device.
func graphPeerResources(t *testing.T, h *composedEnergyPeer, snapshot semreg.Snapshot) graphPeerFamily {
	t.Helper()
	family := graphPeerFamily{peer: h, asset: snapshot.AssetID, snapshot: snapshot, ids: map[string]semreg.ResourceID{}}
	device := "device/d:_n:" + h.wire.name
	for _, resource := range family.snapshot.Resources {
		if resource.State != semreg.ResourceCurrent || resource.Anchor.Slot == nil {
			t.Fatalf("resource without a current anchor: %+v", resource)
		}
		slot, found := strings.CutPrefix(*resource.Anchor.Slot, device)
		if !found || (slot != "" && slot[0] != '/') {
			t.Fatalf("resource of %s anchored at %q", h.wire.name, *resource.Anchor.Slot)
		}
		slot = strings.TrimPrefix(slot, "/")
		// A session anchor ends with the instant its episode began.
		if before, _, episode := strings.Cut(slot, "/session/"); episode {
			slot = before + "/session"
		}
		key := string(resource.Kind) + " " + slot
		if _, duplicate := family.ids[key]; duplicate {
			t.Fatalf("two resources at %q", key)
		}
		family.ids[key] = resource.ResourceID
	}
	return family
}

// subject is the resource a fact key names in its only dimension.
func graphPeerSubject(t *testing.T, key semreg.FactKey) semreg.ResourceID {
	t.Helper()
	if len(key.Dimensions) != 1 || key.Dimensions[0].Value.Text == nil {
		t.Fatalf("fact key without a resource dimension: %+v", key)
	}
	return semreg.ResourceID(*key.Dimensions[0].Value.Text)
}

func graphPeerListing(page graph.ResourcePage, asset semreg.AssetID) map[semreg.ResourceID]graph.ResourceEntry {
	entries := map[semreg.ResourceID]graph.ResourceEntry{}
	for _, entry := range page.Resources {
		if entry.AssetID == asset {
			entries[entry.ResourceID] = entry
		}
	}
	return entries
}

func graphPeerEdge(definition semreg.DefinitionID, from, to semreg.ResourceID) string {
	return string(definition) + " " + string(from) + " " + string(to)
}

// graphPeerPortalScript drives the served client against the served routes: the
// graph views, the navigation to every acquired resource, the overview cards,
// the catalog pages and the join of a lens answer to each row.
const graphPeerPortalScript = `
const assert = require("node:assert/strict");
const { readFileSync } = require("node:fs");
const { base, rows, nodes, views, rootArgs, rootPage, rootSize } = JSON.parse(readFileSync(0, "utf8"));
const page = base + "/portal/";
let clickedLens, observed;
const request = async (endpoint, init) => {
  const response = await fetch(new URL(endpoint, page), init);
  if (clickedLens && init?.body) {
    const { query } = JSON.parse(init.body);
    if (query?.includes("semantic_lens(")) {
      const body = await response.clone().json();
      observed = { query, page: JSON.parse(body.data.semantic_lens) };
    }
  }
  return response;
};
const watchdog = setTimeout(() => { console.error("the client did not finish"); process.exit(1); }, 300000);
(async () => {
  const { graphHarness } = await import("../../portal/web/test/graph-fixture.mjs");
  const { context, node } = graphHarness("../../static/assets/app.js", { fetch: request, console, TextEncoder, AbortController, setTimeout, clearTimeout });
  const vm = require("node:vm");
  const bootstrap = await (await request("api/v1/bootstrap")).json();
  const shell = vm.runInContext("new PortalShell()", context);
  const list = node(), detail = node(), notice = node(), graphNav = node(), graphView = node(), graphNotice = node(), grid = node(), projections = node();
  const select = Object.assign(node(), { value: "", innerHTML: "", disabled: true });
  const controls = {
    "semantic-notice": notice, "portal-catalog-notice": notice, "portal-catalog-body": detail,
    "semantic-graph-nav": graphNav, "semantic-graph-view": graphView, "semantic-graph-notice": graphNotice,
    "projection-uml-grid": grid, "projection-device-select": select,
  };
  shell.querySelector = (selector) => controls[selector.match(/^\[data-role="(.+)"\]$/)?.[1]] ?? null;
  shell.querySelectorAll = () => [];
  shell.isConnected = true;
  shell.beginBootstrapLifecycle();
  shell.bindEvents();
  shell._portalRead = bootstrap.portal_read;
  shell._graphqlEndpoint = shell._semanticGraphqlEndpoint = context.bootstrapEndpoint(bootstrap.endpoints.graphql);
  shell._portalCatalogEndpoint = context.bootstrapEndpoint(bootstrap.endpoints.portal_catalog);

  // The overview shows each row's own reading.
  assert.equal(await shell.loadSemanticPreview(list), true, notice.textContent);
  assert.equal(list.innerHTML.split('<li class="portal-catalog-resource">').length - 1, rows.length);
  const requireReading = (html, row) => {
    const card = html.split('<li class="portal-catalog-resource">').find((part) => part.includes(" — " + row.id + "</strong>"));
    assert.ok(card?.includes(row.reading), "missing " + row.reading + " on " + row.id + ": " + card);
    if (row.candidate) assert.ok(card.includes("candidate=" + row.candidate), "wrong evidence on " + row.id);
    for (const other of rows) {
      if (other.id !== row.id && other.reading !== row.reading) assert.ok(!card.includes(other.reading), "sibling value on " + row.id);
    }
  };
  for (const row of rows) requireReading(list.innerHTML, row);

  // The catalog pages step through the resources and keep their evidence apart.
  assert.equal(await shell.refreshPortalCatalog(), true, notice.textContent);
  const catalog = await context.readPortalCatalog(shell._portalCatalogEndpoint);
  const panel = () => detail.children[0].children.find((child) => child.className === "portal-catalog-detail");
  const button = (label) => panel().children.find((child) => child.textContent === label);
  for (let at = 0; at < catalog.resources.length; at++) {
    const id = catalog.resources[at].resource_id;
    const row = rows.find((candidate) => candidate.id === id);
    assert.ok(row, "unexpected row " + id);
    assert.ok(panel().text.includes("Resource " + (at + 1) + " of " + rows.length + ": " + id));
    const lines = panel().children.map((child) => child.textContent);
    while (!button("Next Evidence").disabled) {
      button("Next Evidence").click();
      lines.push(...panel().children.map((child) => child.textContent));
    }
    const values = lines.filter((line) => line?.startsWith("Quality value: candidate="));
    const power = values.filter((line) => line.includes("unit=unit.watt"));
    assert.deepEqual([...new Set(power)], row.candidate ? ["Quality value: candidate=" + context.catalogBrief(row.candidate, 80) +
      "; kind=quantity; coefficient=" + row.watts + "; exponent10=0; unit=unit.watt"] : [], "power evidence of " + id);
    if (!button("Next Resource").disabled) button("Next Resource").click();
  }

  // The client's join of a lens answer at a row's resource keeps that row alone,
  // with its reading. This is no navigation: the client has no control that
  // enters that lens.
  for (const row of rows) {
    const lens = { ...row.lens, facts: row.lens.facts ?? [], relations: row.lens.relations ?? [] };
    const shown = context.lensViewResources(catalog, lens);
    assert.deepEqual(Array.from(shown, (held) => held.resource_id), [row.id], "another resource entered this lens");
    requireReading(context.semanticContributionCards(catalog, [], lens, shown), row);
  }

  // The graph views start at the lens roots and at the sites. The peers publish
  // no relation to an EVSE, so neither view lists one, and no card is shown.
  await shell.refreshSemanticGraph();
  const all = (root) => [root, ...root.children.flatMap(all)];
  for (const [label, walked] of Object.entries(views)) {
    const view = graphNav.children.find((child) => child.textContent === label);
    assert.ok(view, "no navigation to " + label + ": " + graphNotice.textContent);
    clickedLens = label === rootArgs.lens;
    view.click();
    while (graphView.attributes["aria-busy"] !== "false") await new Promise((resolve) => setTimeout(resolve, 5));
    assert.equal(graphNotice.textContent, "", label);
    if (clickedLens) {
      // The first click reads the current cut without a cut_id. Check the
      // returned cut against the pinned MCP and GraphQL read as well.
      assert.ok(observed, "the lens button made no graph read");
      const selection = context.portalGraphSelection(shell._semanticGraphCatalog, "lens", label);
      assert.deepEqual(JSON.parse(JSON.stringify(selection.args)), rootArgs);
      const args = { ...selection.args, page_size: rootSize };
      const input = Object.entries(args).map(([key, value]) => key + ":" + context.graphArgument(value)).join(",");
      assert.equal(observed.query, "query PortalGraph { semantic_lens(" + input + ") }");
      assert.deepEqual(observed.page, rootPage, "the Portal read a different lens page");
      clickedLens = false;
    }
    const listed = all(graphView).filter((child) => child.tag === "button").map((child) => child.textContent);
    assert.deepEqual([...listed].sort(), [...walked].sort(), label + " lists other resources");
    assert.ok(!all(graphView).some((child) => child.innerHTML?.includes("portal-catalog-resource")), label + " shows a card outside its view");
  }

  // The projection page navigates to every acquired resource by its identifier,
  // with its planes and its own relations.
  assert.equal(await shell.loadProjectionPreview(projections), true);
  for (const { id, kind, planes, edges } of nodes) {
    const listed = projections.innerHTML.split("<li>").find((part) => part.includes("</strong> " + id + " "));
    assert.ok(listed?.includes("<strong>" + kind + "</strong>"), "not listed: " + kind + " " + id);
    assert.ok(listed.includes("planes=" + planes.length + " (" + planes.join(", ") + ")"), "planes of " + kind + " " + id + ": " + listed);
    assert.ok(select.innerHTML.includes('<option value="' + id + '">'), "not selectable: " + id);
    select.value = id;
    grid.innerHTML = "";
    assert.equal(typeof select.change, "function", "the projection selector has no change listener");
    select.change();
    // The listener does not return the load, so wait for what it shows.
    const shownID = '<span class="muted-inline">' + id + "</span>";
    for (let turn = 0; turn < 2000 && !grid.innerHTML.includes(shownID); turn++) await new Promise((resolve) => setTimeout(resolve, 5));
    assert.ok(grid.innerHTML.includes(shownID), "did not navigate to " + id + ": " + grid.innerHTML);
    for (const other of nodes.flatMap((held) => held.edges)) {
      assert.equal(grid.innerHTML.includes(other), edges.includes(other), "relations of " + kind + " " + id + ": " + grid.innerHTML);
    }
    assert.equal(grid.innerHTML.includes("No relations for this resource."), edges.length === 0, grid.innerHTML);
  }
  clearTimeout(watchdog);
  console.log("navigated " + nodes.length);
})().catch((error) => { console.error(error); process.exit(1); });
`

// TestComposedPeerGraphAndPortal follows two acquired energy-manager peers through the
// graph reads of the served gateway at one cut, through the served Portal
// catalog and through the served Portal client.
func TestComposedPeerGraphAndPortal(t *testing.T) {
	t.Run("production_host_and_routes", requireProductionGraphPeers)
	g := startComposedGraphPeers(t)
	primary, sibling := g.family(g.primary), g.family(g.sibling)
	page := g.resources(nil)
	cut := page.CutID
	catalog := g.catalog()
	if page.Catalog != catalog.Digest {
		t.Fatalf("listing catalog %q, element catalog %q", page.Catalog, catalog.Digest)
	}
	for _, family := range []graphPeerFamily{primary, sibling} {
		if !slices.Contains(page.Members, graph.CutMember{AssetID: family.asset, SnapshotID: family.snapshot.SnapshotID}) {
			t.Fatalf("cut %s does not hold the snapshot of %s: %+v", cut, family.asset, page.Members)
		}
	}
	// The planes each acquired resource has evidence for. The driver publishes a
	// read service on every EVSE and on the connector with a status.
	electric := []string{"physical", "energy", "control", "diagnostic"}
	wantPlanes := []struct {
		family graphPeerFamily
		planes map[string][]string
	}{
		{primary, map[string][]string{
			graphPeerEVSE1: electric, graphPeerEVSE2: electric,
			graphPeerPlug1: electric, graphPeerPlug2: {"physical"},
			graphPeerStation: {"physical"}, graphPeerVehicle: {"physical", "energy", "diagnostic"}, graphPeerSession: {"energy"},
		}},
		{sibling, map[string][]string{
			graphPeerEVSE1: electric, graphPeerEVSE2: electric,
			graphPeerPlug1: {"physical"}, graphPeerPlug2: {"physical"}, graphPeerStation: {"physical"},
		}},
	}

	t.Run("resources", func(t *testing.T) {
		g := *g
		g.t = t
		seen := map[semreg.ResourceID]semreg.AssetID{}
		for _, want := range wantPlanes {
			family := want.family
			listed := graphPeerListing(page, family.asset)
			if len(family.ids) != len(want.planes) || len(listed) != len(want.planes) {
				t.Fatalf("%s publishes %v, lists %v", family.asset, family.ids, listed)
			}
			for key := range want.planes {
				id := family.ids[key]
				kind, _, _ := strings.Cut(key, " ")
				if entry, ok := listed[id]; !ok || string(entry.Kind) != kind {
					t.Fatalf("%s: %q is not listed as %s: %+v", family.asset, key, id, entry)
				}
				if other, ok := seen[id]; ok {
					t.Fatalf("resource %s belongs to %s and %s", id, other, family.asset)
				}
				seen[id] = family.asset
			}
		}
		for _, value := range []struct {
			family graphPeerFamily
			slot   string
			watts  string
		}{
			{primary, graphPeerEVSE1, "3711"}, {primary, graphPeerEVSE2, "4857"},
			{sibling, graphPeerEVSE1, "6217"}, {sibling, graphPeerEVSE2, "7441"},
		} {
			id := value.family.ids[value.slot]
			result := g.lens(cut, id)
			found := 0
			for _, fact := range result.Facts {
				if fact.Definition.ID != "evse.ac.total_active_power" {
					continue
				}
				found++
				if fact.Subject != id || fact.AssetID != value.family.asset || len(fact.Candidates) != 1 ||
					fact.Candidates[0].Value == nil || fact.Candidates[0].Value.Quantity == nil {
					t.Fatalf("observation entered at %s: %+v", id, fact)
				}
				quantity := fact.Candidates[0].Value.Quantity
				if got := string(quantity.Number.Coefficient); got != value.watts || quantity.Number.Exponent10 != 0 || quantity.Unit != "unit.watt" {
					t.Fatalf("observation of %s=%+v, want %s W", id, quantity, value.watts)
				}
			}
			if found != 1 {
				t.Fatalf("lens entered at %s holds %d power observations", id, found)
			}
		}
	})

	t.Run("relations", func(t *testing.T) {
		g := *g
		g.t = t
		plug := primary.ids[graphPeerPlug1]
		want := []string{
			graphPeerEdge(graphPeerSessionTo, plug, primary.ids[graphPeerSession]),
			graphPeerEdge(graphPeerVehicleTo, plug, primary.ids[graphPeerVehicle]),
		}
		slices.Sort(want)
		published := []string{}
		for _, relation := range primary.snapshot.Relations {
			if relation.State != semreg.LinkQualified {
				t.Fatalf("relation state: %+v", relation)
			}
			published = append(published, graphPeerEdge(relation.Definition.ID, relation.From, relation.To))
		}
		slices.Sort(published)
		if !slices.Equal(published, want) || len(sibling.snapshot.Relations) != 0 {
			t.Fatalf("published relations=%v sibling=%+v, want %v", published, sibling.snapshot.Relations, want)
		}
		planes := []string{}
		for _, plane := range catalog.Planes {
			planes = append(planes, string(plane.ID))
		}
		// Every acquired resource answers for its own edges: the connector
		// with a vehicle holds both, their far ends hold one each, and no
		// other resource has any.
		for _, family := range []graphPeerFamily{primary, sibling} {
			for slot, id := range family.ids {
				wantEdges := []string{}
				for _, edge := range want {
					if strings.Contains(edge, string(id)) {
						wantEdges = append(wantEdges, edge)
					}
				}
				var walk graph.TraversalPage
				g.graphRead(mcp.SemanticTraverseTool, "semantic_traversal", map[string]any{
					"cut_id": string(cut), "entry": map[string]any{"kind": string(graph.EntryResource), "resource": string(id)},
					"planes": planes, "direction": string(graph.DirectionBoth), "depth": 1, "page_size": 1000,
				}, &walk)
				edges := []string{}
				for _, relation := range walk.Relations {
					if relation.AssetID != family.asset {
						t.Fatalf("relation of another asset: %+v", relation)
					}
					edges = append(edges, graphPeerEdge(relation.Definition.ID, relation.From, relation.To))
				}
				slices.Sort(edges)
				if walk.CutID != cut || walk.NextPage != "" || !slices.Equal(edges, wantEdges) {
					t.Fatalf("%q of %s reaches %v, want %v", slot, family.asset, edges, wantEdges)
				}
				lensEdges := []string{}
				for _, relation := range g.lens(cut, id).Relations {
					lensEdges = append(lensEdges, graphPeerEdge(relation.Definition.ID, relation.From, relation.To))
				}
				slices.Sort(lensEdges)
				// The lens walks the whole connected group.
				wantLens := []string{}
				if len(wantEdges) != 0 {
					wantLens = want
				}
				if !slices.Equal(lensEdges, wantLens) {
					t.Fatalf("%q of %s has lens relations %v, want %v", slot, family.asset, lensEdges, wantLens)
				}
			}
		}
		// The catalog admits these two only from configuration, and the peers
		// carry none: an EVSE and its connector stay unrelated.
		for _, id := range []semreg.DefinitionID{"evse.relation.asset_evse", "evse.relation.evse_connector"} {
			index := slices.IndexFunc(catalog.Entries, func(element graph.Element) bool { return element.Ref.ID == id })
			if index < 0 || catalog.Entries[index].Relation == nil || fmt.Sprint(catalog.Entries[index].Relation.BasisClasses) != "[configuration]" {
				t.Fatalf("catalog basis of %s changed", id)
			}
		}
	})

	t.Run("plane_membership", func(t *testing.T) {
		g := *g
		g.t = t
		element := func(kind graph.ElementKind, id semreg.DefinitionID) graph.Element {
			index := slices.IndexFunc(catalog.Entries, func(e graph.Element) bool { return e.ElementKind == kind && e.Ref.ID == id })
			if index < 0 {
				t.Fatalf("catalog holds no %s %s", kind, id)
			}
			return catalog.Entries[index]
		}
		for _, want := range wantPlanes {
			family := want.family
			listed := graphPeerListing(page, family.asset)
			// PLN-3: the planes the catalog admits for the kind, kept where the
			// resource is physical equipment or a component, the subject of a
			// fact, service or capability of that plane, or an end of a relation
			// of that plane.
			evidence := map[semreg.ResourceID][]graph.PlaneID{}
			for _, fact := range family.snapshot.Facts {
				id := graphPeerSubject(t, fact.Key)
				evidence[id] = append(evidence[id], element(graph.KindFact, fact.Key.FactID).Planes...)
			}
			for _, relation := range family.snapshot.Relations {
				planes := element(graph.KindRelation, relation.Definition.ID).Planes
				evidence[relation.From] = append(evidence[relation.From], planes...)
				evidence[relation.To] = append(evidence[relation.To], planes...)
			}
			services := map[semreg.ServiceInstanceID]semreg.ResourceID{}
			for _, service := range family.snapshot.Services {
				if service.Resource == nil || service.Availability == semreg.AvailabilityWithdrawn {
					t.Fatalf("%s publishes a service without a current resource: %+v", family.asset, service)
				}
				services[service.InstanceID] = *service.Resource
				evidence[*service.Resource] = append(evidence[*service.Resource], element(graph.KindService, service.Definition.ID).Planes...)
			}
			for _, capability := range family.snapshot.Capabilities {
				id, ok := services[capability.ServiceInstance]
				if !ok || capability.Availability == semreg.AvailabilityWithdrawn {
					t.Fatalf("%s publishes a capability without its service: %+v", family.asset, capability)
				}
				evidence[id] = append(evidence[id], element(graph.KindCapability, capability.Definition.ID).Planes...)
			}
			for _, resource := range family.snapshot.Resources {
				if resource.Anchor.Class == semreg.AnchorEquipment || resource.Anchor.Class == semreg.AnchorComponent {
					evidence[resource.ResourceID] = append(evidence[resource.ResourceID], graph.PlanePhysical)
				}
				derived := []graph.PlaneID{}
				for _, plane := range element(graph.KindResourceKind, resource.Kind).Planes {
					if slices.Contains(evidence[resource.ResourceID], plane) {
						derived = append(derived, plane)
					}
				}
				if got := listed[resource.ResourceID].Planes; !slices.Equal(got, derived) || len(got) == 0 {
					t.Fatalf("%s %s planes=%v, catalog derivation=%v", family.asset, resource.Kind, got, derived)
				}
			}
			for key, planes := range want.planes {
				if got := fmt.Sprint(listed[family.ids[key]].Planes); got != fmt.Sprint(planes) {
					t.Fatalf("%s %q planes=%s want %v", family.asset, key, got, planes)
				}
			}
		}
		// The plane filter returns exactly the members of each plane.
		for _, plane := range catalog.Planes {
			filtered := g.resources(map[string]any{"cut_id": string(cut), "plane": string(plane.ID)})
			for _, want := range wantPlanes {
				got := graphPeerListing(filtered, want.family.asset)
				for id, entry := range graphPeerListing(page, want.family.asset) {
					if _, ok := got[id]; ok != slices.Contains(entry.Planes, plane.ID) {
						t.Fatalf("plane %s membership of %s: listed=%t planes=%v", plane.ID, id, ok, entry.Planes)
					}
				}
			}
		}
	})

	t.Run("lens_graphql_and_mcp", func(t *testing.T) {
		g := *g
		g.t = t
		index := slices.IndexFunc(catalog.Lenses, func(lens graph.Lens) bool { return string(lens.ID) == graphPeerLens })
		if index < 0 {
			t.Fatalf("catalog holds no %s", graphPeerLens)
		}
		lensPlanes := catalog.Lenses[index].Planes
		entries := []semreg.ResourceID{""}
		for _, family := range []graphPeerFamily{primary, sibling} {
			for _, id := range family.ids {
				entries = append(entries, id)
			}
		}
		for _, entry := range entries {
			result := g.lens(cut, entry)
			if result.Catalog != catalog.Digest || !slices.Equal(result.Cut.Members, page.Members) {
				t.Fatalf("lens entered at %q is of another cut: %+v", entry, result.Cut)
			}
			for _, reached := range result.Resources {
				listed, ok := graphPeerListing(page, reached.AssetID)[reached.Resource.ResourceID]
				if !ok {
					t.Fatalf("lens reaches an unlisted resource: %+v", reached)
				}
				want := []graph.PlaneID{}
				for _, plane := range listed.Planes {
					if slices.Contains(lensPlanes, plane) {
						want = append(want, plane)
					}
				}
				if !slices.Equal(reached.Planes, want) {
					t.Fatalf("lens planes of %s=%v want %v", reached.Resource.ResourceID, reached.Planes, want)
				}
				if entry != "" && reached.AssetID != graphPeerOwner(page, entry) {
					t.Fatalf("lens entered at %s joins another instance: %+v", entry, reached)
				}
			}
		}
	})

	// The rows of the served Portal catalog, keyed by resource. Only a resource
	// with a read service has one.
	type graphPeerRow struct {
		family    graphPeerFamily
		slot      string
		reading   string
		Candidate string          `json:"candidate"`
		ID        string          `json:"id"`
		Reading   string          `json:"reading"`
		Watts     string          `json:"watts"`
		Wire      json.RawMessage `json:"lens"`
	}
	rows := []*graphPeerRow{
		{family: primary, slot: graphPeerEVSE1, reading: "3711"}, {family: primary, slot: graphPeerEVSE2, reading: "4857"},
		{family: primary, slot: graphPeerPlug1},
		{family: sibling, slot: graphPeerEVSE1, reading: "6217"}, {family: sibling, slot: graphPeerEVSE2, reading: "7441"},
	}
	vehicleEdges := func(id semreg.ResourceID) []string {
		edges := []string{}
		plug := primary.ids[graphPeerPlug1]
		if id == plug || id == primary.ids[graphPeerVehicle] {
			edges = append(edges, graphPeerEdge(graphPeerVehicleTo, plug, primary.ids[graphPeerVehicle]))
		}
		if id == plug || id == primary.ids[graphPeerSession] {
			edges = append(edges, graphPeerEdge(graphPeerSessionTo, plug, primary.ids[graphPeerSession]))
		}
		return edges
	}

	t.Run("portal_catalog_parity", func(t *testing.T) {
		g := *g
		g.t = t
		served := portalDecodeCatalog(t, g.post("/graphql/portal/v1", json.RawMessage(portalCatalogRequest)))
		if len(served.Resources) != len(rows) || len(served.Actions) != 0 || len(served.Quarantines) != 0 {
			t.Fatalf("catalog rows=%+v actions=%v quarantines=%v", served.Resources, served.Actions, served.Quarantines)
		}
		// These peers publish charging evidence alone: every other domain is
		// stated absent. The element catalog names the pack domains, and each
		// one has to have its record.
		wantDomains, gotDomains := []string{}, []string{}
		for _, element := range catalog.Entries {
			if element.Ref.Owner.Kind == graph.OwnerPack {
				wantDomains = append(wantDomains, string(element.Ref.Owner.Pack.ID))
			}
		}
		slices.Sort(wantDomains)
		wantDomains = slices.Compact(wantDomains)
		for _, domain := range served.Domains {
			gotDomains = append(gotDomains, domain.Pack.ID)
		}
		slices.Sort(gotDomains)
		if !slices.Equal(gotDomains, wantDomains) {
			t.Fatalf("catalog domains=%v want %v", gotDomains, wantDomains)
		}
		for _, domain := range served.Domains {
			state, reason := "ABSENT", "source_unavailable"
			if domain.Pack.ID == "helianthus.pack.evse" {
				state, reason = "PRESENT", ""
			}
			if domain.SourceState != state || domain.Reason != reason {
				t.Fatalf("domain %s is %s %q, want %s %q", domain.Pack.ID, domain.SourceState, domain.Reason, state, reason)
			}
		}
		lensDefinition := catalog.Lenses[slices.IndexFunc(catalog.Lenses, func(lens graph.Lens) bool { return string(lens.ID) == graphPeerLens })]
		listed := map[semreg.ResourceID]bool{}
		for _, want := range rows {
			id := want.family.ids[want.slot]
			listed[id] = true
			index := slices.IndexFunc(served.Resources, func(row catalogv1.Resource) bool { return row.ID == string(id) })
			if index < 0 {
				t.Fatalf("catalog lacks %q of %s", want.slot, want.family.asset)
			}
			row := served.Resources[index]
			kind, _, _ := strings.Cut(strings.TrimPrefix(want.slot, "resource."), " ")
			source := row.Source
			_, declared := plannedPortalPeerPage(t, want.family.peer.ref.Instance)
			snapshot, report := portalRowRecords(t, row)
			if row.State != "CURRENT" || row.Domain != "helianthus.pack.evse" || row.ServiceID != "evse.service."+kind ||
				row.CapabilityID != "evse.capability.read."+kind || row.ContributionDriverID != declared.Contributor.DriverID ||
				row.ContributionManifestID != declared.ManifestID || source.AssetID != string(want.family.asset) ||
				source.SnapshotID != string(want.family.snapshot.SnapshotID) || source.Revision != string(cut) ||
				snapshot.AssetID != want.family.asset || snapshot.SnapshotID != want.family.snapshot.SnapshotID ||
				report.Manifest.Lens == nil || string(*report.Manifest.Lens) != graphPeerLens {
				t.Fatalf("row of %q: %+v lens=%v", want.slot, row, report.Manifest.Lens)
			}

			// The same resource, cut and lens through GraphQL and semantic MCP.
			result := g.lens(cut, id)
			entry := graphPeerListing(page, want.family.asset)[id]
			planes := []graph.PlaneID{}
			for _, plane := range entry.Planes {
				if slices.Contains(lensDefinition.Planes, plane) {
					planes = append(planes, plane)
				}
			}
			if !slices.ContainsFunc(result.Resources, func(reached graph.LensResource) bool {
				return reached.AssetID == want.family.asset && reached.Resource.ResourceID == id && string(reached.Resource.Kind) == "resource."+kind &&
					slices.Equal(reached.Planes, planes)
			}) {
				t.Fatalf("lens entered at %s differs from the listing %v: %+v", id, entry, result.Resources)
			}
			edges := []string{}
			for _, relation := range result.Relations {
				edges = append(edges, graphPeerEdge(relation.Definition.ID, relation.From, relation.To))
			}
			wantEdges := vehicleEdges(id)
			slices.Sort(edges)
			slices.Sort(wantEdges)
			if !slices.Equal(edges, wantEdges) {
				t.Fatalf("lens edges of %q=%v want %v", want.slot, edges, wantEdges)
			}
			// The client walks the relations of the row's snapshot, so they are
			// exactly the ones the graph reads give for the asset: no edge less
			// and none of the Portal's own.
			rowEdges, graphEdges := []string{}, []string{}
			for _, relation := range snapshot.Relations {
				rowEdges = append(rowEdges, graphPeerEdge(relation.Definition.ID, relation.From, relation.To))
			}
			for _, relation := range want.family.snapshot.Relations {
				graphEdges = append(graphEdges, graphPeerEdge(relation.Definition.ID, relation.From, relation.To))
			}
			slices.Sort(rowEdges)
			slices.Sort(graphEdges)
			if !slices.Equal(rowEdges, graphEdges) {
				t.Fatalf("row of %q holds the edges %v, the graph %v", want.slot, rowEdges, graphEdges)
			}
			service := slices.IndexFunc(result.Services, func(service semreg.ServiceInstance) bool {
				return service.Resource != nil && *service.Resource == id
			})
			if service < 0 || string(result.Services[service].Definition.ID) != row.ServiceID ||
				string(result.Services[service].BindingID) != source.BindingID || string(result.Services[service].SourceEpochID) != source.SourceEpoch ||
				string(result.Services[service].DriverGeneration) != strconv.FormatUint(source.DriverGeneration, 10) ||
				!slices.ContainsFunc(result.Capabilities, func(capability semreg.CapabilityInstance) bool {
					return capability.ServiceInstance == result.Services[service].InstanceID && string(capability.Definition.ID) == row.CapabilityID
				}) {
				t.Fatalf("row of %q does not name the service of its lens: %+v %+v", want.slot, source, result.Services)
			}
			rowFacts, lensFacts := map[semreg.DefinitionID][]semreg.FactCandidate{}, map[semreg.DefinitionID][]semreg.FactCandidate{}
			for _, fact := range snapshot.Facts {
				// The energy lens does not hold the diagnostic connection status.
				if graphPeerSubject(t, fact.Key) == id && fact.Key.FactID != "evse.status.connection" {
					rowFacts[fact.Key.FactID] = fact.Candidates
				}
			}
			for _, fact := range result.Facts {
				if fact.Subject == id {
					lensFacts[fact.Definition.ID] = fact.Candidates
				}
			}
			if !reflect.DeepEqual(rowFacts, lensFacts) {
				t.Fatalf("facts of %q: catalog %+v lens %+v", want.slot, rowFacts, lensFacts)
			}
			want.ID, want.Watts = string(id), want.reading
			want.Reading = "Connected phases: unknown"
			if want.reading != "" {
				candidates := rowFacts["evse.ac.total_active_power"]
				value, unit := portalQuantity(t, candidates)
				if value != want.reading || unit != "unit.watt" {
					t.Fatalf("catalog reading of %q=%s %s, want %s W", want.slot, value, unit, want.reading)
				}
				want.Candidate, want.Reading = string(candidates[0].CandidateID), "Total active power: "+value+"e0 unit.watt;"
			}
			wire, err := json.Marshal(result)
			energyPeerRequire(t, err)
			want.Wire = wire
		}
		// Explicit absence: a resource without a row has no read service in the
		// graph either.
		for _, family := range []graphPeerFamily{primary, sibling} {
			for slot, id := range family.ids {
				if listed[id] {
					continue
				}
				if services := g.lens(cut, id).Services; slices.ContainsFunc(services, func(service semreg.ServiceInstance) bool {
					return service.Resource != nil && *service.Resource == id
				}) {
					t.Fatalf("%q of %s has a service and no catalog row", slot, family.asset)
				}
			}
		}
	})

	t.Run("portal_navigation", func(t *testing.T) {
		g := *g
		g.t = t
		if slices.ContainsFunc(rows, func(row *graphPeerRow) bool { return row.Wire == nil }) {
			t.Fatal("the catalog parity did not establish the rows")
		}
		// Only the client run at the end proves navigation and the shown
		// readings. A skip would pass the run without them, so Node is required.
		if _, err := exec.LookPath("node"); err != nil {
			t.Fatalf("node is required to run the served client: %v", err)
		}
		server := httptest.NewServer(g.handler)
		t.Cleanup(server.Close)
		bundle, err := os.ReadFile(filepath.Join("..", "..", "portal", "static", "assets", "app.js"))
		energyPeerRequire(t, err)
		response, err := server.Client().Get(server.URL + "/portal/assets/app.js")
		energyPeerRequire(t, err)
		servedBundle, err := io.ReadAll(response.Body)
		energyPeerRequire(t, errors.Join(err, response.Body.Close()))
		if response.StatusCode != http.StatusOK || !bytes.Equal(servedBundle, bundle) {
			t.Fatalf("the served client differs from the built one: %d", response.StatusCode)
		}

		type graphPeerNode struct {
			ID     string   `json:"id"`
			Kind   string   `json:"kind"`
			Planes []string `json:"planes"`
			Edges  []string `json:"edges"`
		}
		nodes := []graphPeerNode{}
		for _, family := range []graphPeerFamily{primary, sibling} {
			for _, id := range family.ids {
				entry := graphPeerListing(page, family.asset)[id]
				node := graphPeerNode{ID: string(id), Kind: string(entry.Kind), Edges: []string{}}
				for _, plane := range entry.Planes {
					node.Planes = append(node.Planes, string(plane))
				}
				for _, edge := range vehicleEdges(id) {
					parts := strings.Fields(edge)
					node.Edges = append(node.Edges, parts[0]+": "+parts[1]+" \u2192 "+parts[2])
				}
				nodes = append(nodes, node)
			}
		}
		// What the two views of the client walk, read over semantic MCP.
		views := map[string][]string{}
		// Match the graph navigation button, including the catalog depth.
		index := slices.IndexFunc(catalog.Lenses, func(lens graph.Lens) bool { return string(lens.ID) == graphPeerLens })
		if index < 0 {
			t.Fatalf("no %s in the served catalog", graphPeerLens)
		}
		depth := catalog.Lenses[index].MaxDepth
		if depth == 0 {
			depth = 32
		}
		args := graphPeerLensArgs(cut, map[string]any{"kind": string(graph.EntryLensRoots), "lens": graphPeerLens})
		args["depth"], args["page_size"] = depth, graph.MaxPageSize
		var rootPage json.RawMessage
		g.graphRead(mcp.SemanticLensGetTool, "semantic_lens", args, &rootPage)
		var root graph.LensResult
		energyPeerRequire(t, json.Unmarshal(rootPage, &root))
		if root.Cut.CutID != cut || root.Catalog != catalog.Digest || string(root.Lens) != graphPeerLens || root.NextPage != nil || len(root.Resources) == 0 {
			t.Fatalf("unexpected Portal root page: %+v", root)
		}
		delete(args, "cut_id")
		delete(args, "page_size")
		for _, reached := range root.Resources {
			views[graphPeerLens] = append(views[graphPeerLens], string(reached.Resource.ResourceID))
		}
		planes := []string{}
		for _, plane := range catalog.Planes {
			planes = append(planes, string(plane.ID))
		}
		var installation graph.TraversalPage
		g.graphRead(mcp.SemanticTraverseTool, "semantic_traversal", map[string]any{
			"cut_id": string(cut), "entry": map[string]any{"kind": string(graph.EntrySites)},
			"planes": planes, "direction": string(graph.DirectionOutgoing), "depth": 32, "page_size": graph.MaxPageSize,
		}, &installation)
		for _, reached := range installation.Resources {
			views["Installation tree"] = append(views["Installation tree"], string(reached.ResourceID))
		}
		for label, listed := range views {
			for _, node := range nodes {
				if node.Kind != "resource.charging_station" && slices.Contains(listed, node.ID) {
					t.Fatalf("%s reaches %s; no published relation leads there", label, node.Kind)
				}
			}
		}
		payload, err := json.Marshal(map[string]any{"base": server.URL, "rows": rows, "nodes": nodes, "views": views,
			"rootArgs": args, "rootPage": rootPage, "rootSize": graph.MaxPageSize})
		energyPeerRequire(t, err)
		if out := runPortalCatalogBundle(t, graphPeerPortalScript, payload); strings.TrimSpace(string(out)) != fmt.Sprintf("navigated %d", len(nodes)) {
			t.Fatalf("the client did not finish: %q", out)
		}
	})
}

func graphPeerOwner(page graph.ResourcePage, id semreg.ResourceID) semreg.AssetID {
	for _, entry := range page.Resources {
		if entry.ResourceID == id {
			return entry.AssetID
		}
	}
	return ""
}

// graphPeerCitation is what one disposition of a binding report must name: the
// resources of its source keys and the resources it is cited from.
type graphPeerCitation struct{ sources, resources []semreg.ResourceID }

// requireReportNames checks what one binding report of one acquired peer names:
// the lens and the revision, and for every item the source keys and the cited
// resources. It reads no surface.
func (g *composedGraphPeers) requireReportNames(family graphPeerFamily, report projection.ProjectionReport, target semreg.TargetID, want map[semreg.DefinitionID]graphPeerCitation) map[semreg.DefinitionID]projection.ProjectionDisposition {
	g.t.Helper()
	if report.Manifest.TargetID != target || report.Manifest.Lens == nil || string(*report.Manifest.Lens) != graphPeerLens ||
		report.SnapshotID != family.snapshot.SnapshotID || report.Revisions != family.snapshot.Revisions {
		g.t.Fatalf("%s report of %s does not name the lens and revision: %+v snapshot=%s", target, family.asset, report.Manifest, report.SnapshotID)
	}
	sorted := func(ids []semreg.ResourceID) []semreg.ResourceID {
		out := slices.Clone(ids)
		slices.Sort(out)
		return slices.Compact(out)
	}
	out := map[semreg.DefinitionID]projection.ProjectionDisposition{}
	for _, disposition := range report.Dispositions {
		out[disposition.ItemID] = disposition
		sources := []semreg.ResourceID{}
		for _, key := range disposition.SourceKeys {
			sources = append(sources, graphPeerSubject(g.t, key))
		}
		citation := want[disposition.ItemID]
		if got, expected := sorted(sources), sorted(citation.sources); !slices.Equal(got, expected) {
			g.t.Fatalf("%s %s sources=%v want %v", target, disposition.ItemID, got, expected)
		}
		if got, expected := sorted(disposition.Resources), sorted(citation.resources); !slices.Equal(got, expected) {
			g.t.Fatalf("%s %s resources=%v want %v", target, disposition.ItemID, got, expected)
		}
		if len(disposition.Loss) != 0 {
			g.t.Fatalf("%s %s declares loss: %+v", target, disposition.ItemID, disposition.Loss)
		}
	}
	for item := range want {
		if _, ok := out[item]; !ok {
			g.t.Fatalf("%s does not account for %s", target, item)
		}
	}
	return out
}

// requireReport checks the names of one binding report and its cut membership.
// A lens result of that cut must hold each cited element.
func (g *composedGraphPeers) requireReport(family graphPeerFamily, report projection.ProjectionReport, target semreg.TargetID, want map[semreg.DefinitionID]graphPeerCitation) map[semreg.DefinitionID]projection.ProjectionDisposition {
	g.t.Helper()
	out := g.requireReportNames(family, report, target, want)
	cut := g.resources(nil).CutID
	if members := g.lens(cut, "").Cut.Members; !slices.Contains(members, graph.CutMember{AssetID: family.asset, SnapshotID: report.SnapshotID}) {
		g.t.Fatalf("lens cut does not hold the reported revision %s: %+v", report.SnapshotID, members)
	}
	for _, disposition := range report.Dispositions {
		for _, id := range disposition.Resources {
			held := g.lens(cut, id)
			fact := slices.ContainsFunc(held.Facts, func(fact graph.LensFact) bool {
				return fact.AssetID == family.asset && fact.Subject == id && fact.Definition.ID == disposition.ItemID
			})
			capability := slices.ContainsFunc(held.Capabilities, func(capability semreg.CapabilityInstance) bool {
				return capability.AssetID == family.asset && capability.Definition.ID == disposition.ItemID &&
					slices.ContainsFunc(held.Services, func(service semreg.ServiceInstance) bool {
						return service.InstanceID == capability.ServiceInstance && service.Resource != nil && *service.Resource == id
					})
			})
			if disposition.Kind == projection.ItemFact && !fact || disposition.Kind == projection.ItemCapability && !capability {
				g.t.Fatalf("%s %s cites %s, where the lens does not hold it", target, disposition.ItemID, id)
			}
		}
	}
	return out
}

// graphPeerOutcome checks the outcome of one disposition and its owner reason.
func graphPeerOutcome(t *testing.T, disposition projection.ProjectionDisposition, outcome projection.ProjectionOutcome, reason string) {
	t.Helper()
	got := ""
	if disposition.Reason != nil {
		got = string(*disposition.Reason)
	}
	if disposition.Outcome != outcome || got != reason {
		t.Fatalf("%s=%s %q, want %s %q", disposition.ItemID, disposition.Outcome, got, outcome, reason)
	}
}

// graphPeerCharger is the typed charger read of machine GraphQL.
type graphPeerCharger struct {
	Snapshot   semreg.Snapshot             `json:"snapshot"`
	Evaluation semreg.EvaluationView       `json:"evaluation"`
	Projection projection.ProjectionReport `json:"projection"`
}

// graphPeerChargerRead reads one asset from the machine GraphQL listener at the
// address over TLS.
func graphPeerChargerRead(t *testing.T, ctx context.Context, address string, certs m2mTLSCertificates, asset semreg.AssetID) graphPeerCharger {
	t.Helper()
	dir := t.TempDir()
	client, err := m2mgraphql.NewClient(m2mgraphql.ClientConfig{
		URL: (&url.URL{Scheme: "https", Host: address, Path: "/graphql/m2m/v1"}).String(), ServerName: "m2m.gateway.test",
		CAFile:         certs.caFile,
		ClientCertFile: writeM2MPEM(t, dir, "client.pem", "CERTIFICATE", certs.goodClient.Certificate[0]),
		ClientKeyFile:  writeM2MPEM(t, dir, "client-key.pem", "RSA PRIVATE KEY", x509.MarshalPKCS1PrivateKey(certs.goodClient.PrivateKey.(*rsa.PrivateKey))),
		AssetRef:       string(asset),
	})
	energyPeerRequire(t, err)
	response, err := client.EVSECurrent(ctx)
	energyPeerRequire(t, err)
	var envelope struct {
		Data struct {
			Current graphPeerCharger `json:"semantic_evse_current"`
		}
		Errors []json.RawMessage
	}
	energyPeerRequire(t, json.Unmarshal(response.Body, &envelope))
	if len(envelope.Errors) != 0 {
		t.Fatalf("charger read of %s: %s", asset, response.Body)
	}
	return envelope.Data.Current
}

// graphPeerPowerCitation is the citation of a peer's power reading. A report has
// one lens entry. No relation joins the two EVSEs, so it cites one: they hold the
// same facts and services, and the lower identifier wins.
func graphPeerPowerCitation(family graphPeerFamily) graphPeerCitation {
	return graphPeerCitation{
		sources:   []semreg.ResourceID{family.ids[graphPeerEVSE1], family.ids[graphPeerEVSE2]},
		resources: []semreg.ResourceID{min(family.ids[graphPeerEVSE1], family.ids[graphPeerEVSE2])},
	}
}

// TestComposedPeerTargetReports reads the binding reports that name a lens for
// the two acquired peers: the semantic snapshot reads, the rows of the Portal
// catalog and the machine GraphQL charger read. The Portal's own presentation
// report names no lens, because its entries are no graph content.
func TestComposedPeerTargetReports(t *testing.T) {
	t.Run("production_host_and_routes", requireProductionGraphPeers)
	g := startComposedGraphPeers(t)
	families := map[string]graphPeerFamily{"vehicle_peer": g.family(g.primary), "sibling_peer": g.family(g.sibling)}
	// The items of a peer's published facts. The connection status is on the
	// diagnostic plane, so the energy lens cites no resource for it.
	facts := func(family graphPeerFamily) map[semreg.DefinitionID]graphPeerCitation {
		want := map[semreg.DefinitionID]graphPeerCitation{"evse.ac.total_active_power": graphPeerPowerCitation(family)}
		if family.peer == g.primary {
			want["evse.status.connection"] = graphPeerCitation{sources: []semreg.ResourceID{family.ids[graphPeerPlug1]}}
		}
		return want
	}
	snapshotReports := func(t *testing.T, expired bool) {
		g := *g
		g.t = t
		for name, family := range families {
			want := facts(family)
			want["evse.capability.read.evse"] = graphPeerPowerCitation(family)
			if family.peer == g.primary {
				want["evse.capability.read.connector"] = graphPeerCitation{sources: []semreg.ResourceID{family.ids[graphPeerPlug1]}}
			}
			asset := g.snapshot(family.peer)
			report := g.requireReport(family, *asset.Projection, "target:semantic-snapshot-read", want)
			unsupported := 0
			for id, disposition := range report {
				_, published := want[id]
				switch {
				case !published && disposition.Kind == projection.ItemCapability:
					unsupported++
					graphPeerOutcome(t, disposition, projection.ProjectionUnknown, "semantic.read.reason.capability_unknown")
				case !published:
					graphPeerOutcome(t, disposition, projection.ProjectionUnknown, "semantic.read.reason.value_unknown")
				case disposition.Kind == projection.ItemFact && expired:
					graphPeerOutcome(t, disposition, projection.ProjectionWithheld, "semantic.read.reason.fact_unavailable")
				case id == "evse.status.connection":
					// Observed once, at acquisition: its age at the held instant
					// is not fixed. The evaluation beside the report decides.
					subject := family.ids[graphPeerPlug1]
					index := slices.IndexFunc(asset.Snapshot.Facts, func(fact semreg.FactEnvelope) bool {
						return fact.Key.FactID == id && graphPeerSubject(t, fact.Key) == subject
					})
					candidate := asset.Snapshot.Facts[index].Candidates[0].CandidateID
					at := slices.IndexFunc(asset.Evaluation.Facts, func(fact semreg.EvaluatedFact) bool { return fact.CandidateID == candidate })
					if asset.Evaluation.Facts[at].EffectiveAvailability == semreg.AvailabilityUnavailable {
						graphPeerOutcome(t, disposition, projection.ProjectionWithheld, "semantic.read.reason.fact_unavailable")
					} else {
						graphPeerOutcome(t, disposition, projection.ProjectionExact, "")
					}
				default:
					graphPeerOutcome(t, disposition, projection.ProjectionExact, "")
				}
			}
			if unsupported == 0 {
				t.Fatalf("%s: the report declares no unsupported capability", name)
			}
		}
	}

	t.Run("semantic_snapshot_report", func(t *testing.T) { snapshotReports(t, false) })

	t.Run("portal_catalog_report", func(t *testing.T) {
		g := *g
		g.t = t
		cut := g.resources(nil).CutID
		served := portalDecodeCatalog(t, g.post("/graphql/portal/v1", json.RawMessage(portalCatalogRequest)))
		read := 0
		for name, family := range families {
			slots := []string{graphPeerEVSE1, graphPeerEVSE2}
			if family.peer == g.primary {
				slots = append(slots, graphPeerPlug1)
			}
			for _, slot := range slots {
				id := family.ids[slot]
				index := slices.IndexFunc(served.Resources, func(row catalogv1.Resource) bool { return row.ID == string(id) })
				if index < 0 {
					t.Fatalf("%s: catalog lacks %q", name, slot)
				}
				row := served.Resources[index]
				if row.Source.Revision != string(cut) || row.Source.AssetID != string(family.asset) {
					t.Fatalf("%s row of %q is of another cut: %+v", name, slot, row.Source)
				}
				_, report := portalRowRecords(t, row)
				// A row is entered at its own resource and leaves the other
				// resources of the asset out of its report.
				item, resources := semreg.DefinitionID("evse.ac.total_active_power"), []semreg.ResourceID{id}
				if slot == graphPeerPlug1 {
					item, resources = "evse.status.connection", nil
				}
				got := g.requireReport(family, report, "target:gateway-semantic-evse",
					map[semreg.DefinitionID]graphPeerCitation{item: {sources: []semreg.ResourceID{id}, resources: resources}})
				if len(got) != 1 {
					t.Fatalf("%s row of %q reports other items: %+v", name, slot, got)
				}
				graphPeerOutcome(t, got[item], projection.ProjectionExact, "")
				read++
			}
		}
		if read != len(served.Resources) {
			t.Fatalf("read %d of %d row reports", read, len(served.Resources))
		}
		presentation := string(g.post("/graphql/portal/v1", map[string]any{"operationName": "PortalTargetReportV1", "variables": map[string]any{}}))
		if !strings.Contains(presentation, `"target_id":"target:portal"`) || strings.Contains(presentation, "lens") || strings.Contains(presentation, "resource:") {
			t.Fatalf("presentation report: %s", presentation)
		}
	})

	m2m := func(t *testing.T, expired bool) {
		g := *g
		g.t = t
		certs := newM2MTLSCertificates(t)
		cfg := ebusgateway.Config{M2MGraphQL: ebusgateway.M2MGraphQLConfig{
			ListenAddr: "127.0.0.1:0", ServerName: "m2m.gateway.test",
			ServerCertFile: certs.serverCertFile, ServerKeyFile: certs.serverKeyFile,
			AllowedAssets: []string{string(families["vehicle_peer"].asset), string(families["sibling_peer"].asset)},
		}}
		runtime, err := newM2MGraphQLRuntimeWithRoutes(cfg, g.sidecars, nil)
		energyPeerRequire(t, err)
		t.Cleanup(func() { _ = runtime.Close() })
		for name, family := range families {
			current := graphPeerChargerRead(t, g.ctx, runtime.Addr(), certs, family.asset)
			if current.Snapshot.AssetID != family.asset || current.Snapshot.SnapshotID != family.snapshot.SnapshotID {
				t.Fatalf("%s charger read: %+v", name, current.Snapshot)
			}
			// The typed read requests the published facts only, so it has no
			// capability to declare.
			want := facts(family)
			report := g.requireReport(family, current.Projection, "target:gateway-semantic-evse", want)
			if len(report) != len(want) {
				t.Fatalf("%s charger report: %+v", name, report)
			}
			for _, disposition := range report {
				graphPeerOutcome(t, disposition, projection.ProjectionExact, "")
			}
			// The mapping outcome is not the availability, which the evaluation
			// beside the report states.
			for _, fact := range current.Evaluation.Facts {
				if expired && fact.EffectiveAvailability != semreg.AvailabilityUnavailable {
					t.Fatalf("%s serves an expired observation as available: %+v", name, fact)
				}
			}
		}
	}

	t.Run("m2m_evse_current_report", func(t *testing.T) { m2m(t, false) })

	// The same reports once every observation has expired.
	g.clock.hold(false)
	g.awaitExpiry()
	t.Run("expired_semantic_snapshot_report", func(t *testing.T) { snapshotReports(t, true) })
	t.Run("expired_m2m_evse_current_report", func(t *testing.T) { m2m(t, true) })
}
