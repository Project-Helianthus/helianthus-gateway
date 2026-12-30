package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"maps"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway/internal/semanticview"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-gateway/portal"
	"github.com/Project-Helianthus/helianthus-gateway/portal/catalogv1"
	"github.com/Project-Helianthus/helianthus-gateway/portal/contributionv1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/graph"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/projection"
)

const (
	wallGraphStation   = "resource.charging_station"
	wallGraphEVSE      = "resource.evse"
	wallGraphConnector = "resource.connector"
	wallGraphContains  = "evse.relation.asset_evse"
	wallGraphConnects  = "evse.relation.evse_connector"
	wallGraphHierarchy = "lens.installation_hierarchy"
	wallGraphEnergy    = "lens.energy_flow"
	wallGraphCurrent   = "evse.limit.allocated_current"
)

// wallGraphHost is the composed gateway with two configured chargers, each on
// its own synthetic serial line and each allocating a different current. The
// primary is the instance of the charger block; the sibling is a second declared
// instance of the same family.
type wallGraphHost struct {
	opened  *gatewayHost
	surface managedReplaySurface
	close   func()
}

type wallGraphCharger struct {
	subject wallConnectorSubject
	amperes string
}

type wallGraphPath struct {
	station, evse, connector semreg.ResourceID
}

func wallGraphChargers(fixture wallConnectorFixtureData) []wallGraphCharger {
	sibling := fixture.Sibling
	sibling.Asset = gatewayInstanceAsset(sibling.Driver, sibling.Instance)
	return []wallGraphCharger{
		{subject: fixture.Primary, amperes: fixture.InitialAmperes},
		{subject: sibling, amperes: fixture.SuccessorAmperes},
	}
}

func startWallGraph(t *testing.T, fixture wallConnectorFixtureData, wire *wallConnectorWire, stateDir string) *wallGraphHost {
	t.Helper()
	cfg, fs := parseGatewayFlagSet(t, fixture.flags(t, fixture.SiblingDeclaration)...)
	previous := flag.CommandLine
	flag.CommandLine = fs
	t.Cleanup(func() { flag.CommandLine = previous })
	contributions, err := newGatewayPortalCatalogContributions()
	if err != nil {
		t.Fatal(err)
	}
	hub := newTestSemanticHub(t)
	sidecars := prepareManagedSidecars(t.Context(), cfg, hub, rctlGUID, nil)
	records := h08HostRecords(sidecars)
	describers := gatewayDriverFactories()
	factories := slices.Clone(describers)
	index := slices.IndexFunc(factories, func(f driver.Factory) bool {
		return slices.Contains(f.Descriptor().Kinds, driver.DriverKind(managedHostKind()))
	})
	if index < 0 {
		t.Fatal("configured serial factory is not registered")
	}
	factories[index] = wallConnectorFactory{Factory: factories[index], wire: wire}
	opened, err := openGatewayHost(t.Context(), stateDir+"/runtime_state.json", records, factories...)
	if err != nil {
		t.Fatal(err)
	}
	contributions.bindInstanceAssets(opened.declarations.assets)
	pagesContext, stopPages := context.WithCancel(t.Context())
	pagesFollowed := opened.followDriverPages(pagesContext, contributions, describers)
	closed := false
	closeHost := func() {
		if closed {
			return
		}
		closed = true
		stopPages()
		<-pagesFollowed
		if err := opened.Close(context.Background()); err != nil {
			t.Error(err)
		}
		resetGatewayComposedSurfaces()
	}
	t.Cleanup(closeHost)
	if err := opened.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := opened.site.WaitInitial(t.Context()); err != nil {
		t.Fatal(err)
	}
	source := newGatewayPortalCatalogSource(contributions)
	bindGatewayComposedSurfaces(opened, source)
	builder, broadcast := composedSurfaceHTTPParts()
	query, snapshot, subscription, server, err := newHTTPControlPlaneSemanticHandlers(builder, broadcast, &hubSemanticSnapshotProvider{hub: hub, now: time.Now})
	if err != nil {
		t.Fatal(err)
	}
	if err := attachGatewaySemanticGraph(server); err != nil {
		t.Fatal(err)
	}
	cfg.GraphQLPath, cfg.MCPPath = "/graphql", "/mcp"
	mux := http.NewServeMux()
	registerHTTPControlPlaneCoreRoutes(mux, newHTTPControlPlaneRoutePlan(cfg, false),
		nil, query, snapshot, subscription, server)
	registerHTTPPortalRoutes(mux, "/portal", portal.Options{}, source)
	allowed := make(map[string]struct{})
	for _, charger := range wallGraphChargers(fixture) {
		allowed[string(charger.subject.Asset)] = struct{}{}
	}
	bindings := &managedSidecarBindings{sidecars: sidecars, host: opened}
	machine, err := gatewayRemoteSemanticHandler(query, allowed, nil, nil, bindings.chargerCurrentRead)
	if err != nil {
		t.Fatal(err)
	}
	mux.Handle("/graphql/m2m/v1", machine)
	time.Sleep(time.Second)
	synctest.Wait()
	return &wallGraphHost{opened: opened, surface: managedReplaySurface{t: t, mux: mux}, close: closeHost}
}

func wallGraphWire(t *testing.T, fixture wallConnectorFixtureData, endpoint reflect.Type, frames [][]byte) *wallConnectorWire {
	t.Helper()
	sibling := slices.Clone(frames)
	sibling[len(sibling)-1] = decodeWallConnectorFrame(t, fixture.SuccessorReply)
	return &wallConnectorWire{
		t: t, endpoint: endpoint,
		config:  map[string][][]byte{fixture.Primary.Path: frames, fixture.Sibling.Path: sibling},
		streams: make(map[string][]*wallConnectorStream), attempts: make(map[string]int),
	}
}

func (h *wallGraphHost) post(t *testing.T, path string, payload any) []byte {
	t.Helper()
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(raw))
	request.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	h.surface.mux.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("%s status %d: %s", path, response.Code, response.Body.String())
	}
	return response.Body.Bytes()
}

// mcpLens reads one lens from its roots through the semantic MCP tool. An empty
// cut selects the served cut.
func (h *wallGraphHost) mcpLens(t *testing.T, lens graph.Lens, cut semreg.Digest) ([]byte, graph.LensResult) {
	t.Helper()
	arguments := map[string]any{
		"lens": lens.ID, "entry": map[string]any{"kind": graph.EntryLensRoots, "lens": lens.ID},
		"direction": graph.DirectionBoth, "depth": lens.MaxDepth, "page_size": graph.MaxPageSize,
	}
	if cut != "" {
		arguments["cut_id"] = cut
	}
	data, failed := h.surface.call(mcp.SemanticLensGetTool, arguments)
	var result graph.LensResult
	if err := json.Unmarshal(data, &result); failed || err != nil || result.Lens != lens.ID || result.Cut.CutID == "" || result.NextPage != nil {
		t.Fatalf("MCP %s: %v %s", lens.ID, err, data)
	}
	return data, result
}

func (h *wallGraphHost) graphQLLens(t *testing.T, lens graph.Lens, cut semreg.Digest) []byte {
	t.Helper()
	body := h.post(t, "/graphql", map[string]any{
		"query": `query Lens($lens:String!,$entry:semantic_graph_entry_input!,$depth:Int!,$size:Int!,$cut:String){semantic_lens(lens:$lens,entry:$entry,direction:"both",depth:$depth,page_size:$size,cut_id:$cut)}`,
		"variables": map[string]any{
			"lens": lens.ID, "entry": map[string]any{"kind": graph.EntryLensRoots, "lens": lens.ID},
			"depth": lens.MaxDepth, "size": graph.MaxPageSize, "cut": cut,
		},
	})
	data, code := surfaceGraphPayload(t, body, "semantic_lens")
	if code != "" {
		t.Fatalf("GraphQL %s: %s %s", lens.ID, code, data)
	}
	return data
}

func wallGraphLens(t *testing.T, id semreg.DefinitionID) graph.Lens {
	t.Helper()
	catalog, err := graph.Embedded()
	if err != nil {
		t.Fatal(err)
	}
	for _, lens := range catalog.Lenses() {
		if lens.ID == id {
			return lens
		}
	}
	t.Fatalf("catalog has no %s", id)
	return graph.Lens{}
}

// wallGraphResources finds the one station, EVSE and connector of each
// configured charger by their operator slots and containment.
func wallGraphResources(t *testing.T, result graph.LensResult, chargers []wallGraphCharger) []wallGraphPath {
	t.Helper()
	find := func(asset semreg.AssetID, kind semreg.DefinitionID, slot string, parent semreg.ResourceID) semreg.ResourceID {
		var found []semreg.ResourceID
		for _, row := range result.Resources {
			resource := row.Resource
			if row.AssetID != asset || resource.Kind != kind {
				continue
			}
			if resource.State != semreg.ResourceCurrent || resource.Anchor.Slot == nil || *resource.Anchor.Slot != slot ||
				parent != "" && (resource.Anchor.Parent == nil || *resource.Anchor.Parent != parent) {
				t.Fatalf("unexpected %s of %s: %+v", kind, asset, resource)
			}
			found = append(found, resource.ResourceID)
		}
		if len(found) != 1 {
			t.Fatalf("%s of %s = %v, want one", kind, asset, found)
		}
		return found[0]
	}
	paths := make([]wallGraphPath, 0, len(chargers))
	seen := map[semreg.ResourceID]bool{}
	for _, charger := range chargers {
		var path wallGraphPath
		path.station = find(charger.subject.Asset, wallGraphStation, charger.subject.StationSlot, "")
		path.evse = find(charger.subject.Asset, wallGraphEVSE, charger.subject.EVSESlot, path.station)
		path.connector = find(charger.subject.Asset, wallGraphConnector, charger.subject.ConnectorSlot, path.evse)
		for _, id := range []semreg.ResourceID{path.station, path.evse, path.connector} {
			if seen[id] {
				t.Fatalf("two resources share the identity %s", id)
			}
			seen[id] = true
		}
		paths = append(paths, path)
	}
	return paths
}

// requireWallGraphAllocation checks the allocated current of one connector in a
// lens result.
func requireWallGraphAllocation(t *testing.T, result graph.LensResult, asset semreg.AssetID, connector semreg.ResourceID, amperes string) {
	t.Helper()
	matches := 0
	for _, fact := range result.Facts {
		if fact.Key.FactID != wallGraphCurrent || fact.AssetID != asset {
			continue
		}
		matches++
		if fact.Subject != connector || len(fact.Candidates) != 1 || len(fact.Evaluation) != 1 {
			t.Fatalf("allocation of %s = %+v", asset, fact)
		}
		requireWallGraphAmperes(t, fact.Candidates[0], amperes)
		if fact.Evaluation[0].EffectiveAvailability != semreg.AvailabilityAvailable {
			t.Fatalf("allocation availability of %s = %s", asset, fact.Evaluation[0].EffectiveAvailability)
		}
	}
	if matches != 1 {
		t.Fatalf("allocations of %s = %d, want 1", asset, matches)
	}
}

func requireWallGraphAmperes(t *testing.T, candidate semreg.FactCandidate, amperes string) {
	t.Helper()
	if candidate.Value == nil || candidate.Value.Quantity == nil {
		t.Fatalf("no allocation quantity: %+v", candidate)
	}
	quantity := candidate.Value.Quantity
	if quantity.Number.Coefficient != amperes || quantity.Number.Exponent10 != 0 || quantity.Unit != "unit.ampere" ||
		candidate.Quality.Validity != "good" || candidate.Origin.Kind != semreg.OriginNativeObservation {
		t.Fatalf("allocation = %+v %+v, want %s A observed", quantity, candidate.Quality, amperes)
	}
}

func (h *wallGraphHost) catalogPlanes(t *testing.T) map[semreg.DefinitionID][]graph.PlaneID {
	t.Helper()
	data, failed := h.surface.call(mcp.SemanticCatalogGetTool, map[string]any{})
	var catalog struct {
		Entries []graph.Element `json:"entries"`
	}
	if err := json.Unmarshal(data, &catalog); failed || err != nil || len(catalog.Entries) == 0 {
		t.Fatalf("element catalog: %v", err)
	}
	planes := map[semreg.DefinitionID][]graph.PlaneID{}
	for _, entry := range catalog.Entries {
		if entry.ElementKind == graph.KindResourceKind || entry.ElementKind == graph.KindRelation {
			planes[entry.Ref.ID] = entry.Planes
		}
	}
	return planes
}

// wallGraphPortalRows locates each acquired EVSE by its canonical resource ID.
func (h *wallGraphHost) wallGraphPortalRows(t *testing.T, cut graph.CutRef, chargers []wallGraphCharger, paths []wallGraphPath) (catalogv1.Catalog, []catalogv1.Resource) {
	t.Helper()
	catalog := portalDecodeCatalog(t, h.post(t, "/graphql/portal/v1", map[string]any{"operationName": "PortalCatalogV1", "variables": map[string]any{}}))
	rows := make([]catalogv1.Resource, len(paths))
	count := 0
	for _, row := range catalog.Resources {
		if row.Domain != hostEVSEPack.ID {
			continue
		}
		count++
		index := slices.IndexFunc(paths, func(path wallGraphPath) bool { return string(path.evse) == row.ID })
		if index < 0 || rows[index].ID != "" {
			t.Fatalf("unexpected or repeated Portal EVSE %s", row.ID)
		}
		asset := chargers[index].subject.Asset
		if row.State != "CURRENT" || row.Source.AssetID != string(asset) ||
			row.Source.Revision != string(cut.CutID) || row.Source.SnapshotID != string(wallGraphCutSnapshot(t, cut, asset)) ||
			row.ContributionDriverID != string(chargers[index].subject.Instance) {
			t.Fatalf("Portal EVSE %s has the wrong asset, contributor or revision: %s %s %s %s", row.ID, row.Source.AssetID, row.ContributionDriverID, row.Source.Revision, row.Source.SnapshotID)
		}
		rows[index] = row
	}
	if count != len(paths) {
		t.Fatalf("Portal EVSE rows = %d, want %d", count, len(paths))
	}
	return catalog, rows
}

func wallGraphCutSnapshot(t *testing.T, cut graph.CutRef, asset semreg.AssetID) semreg.SnapshotID {
	t.Helper()
	for _, member := range cut.Members {
		if member.AssetID == asset {
			return member.SnapshotID
		}
	}
	t.Fatalf("cut %s holds no %s", cut.CutID, asset)
	return ""
}

func TestComposedWallConnectorGraphAndPortal(t *testing.T) {
	fixture, endpoint, frames := wallConnectorFixture(t)
	chargers := wallGraphChargers(fixture)
	run := func(name string, check func(*testing.T, *wallGraphHost)) {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				check(t, startWallGraph(t, fixture, wallGraphWire(t, fixture, endpoint, frames), t.TempDir()))
			})
		})
	}

	t.Run("resources", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			stateDir := t.TempDir()
			host := startWallGraph(t, fixture, wallGraphWire(t, fixture, endpoint, frames), stateDir)
			lens := wallGraphLens(t, wallGraphHierarchy)
			_, first := host.mcpLens(t, lens, "")
			paths := wallGraphResources(t, first, chargers)

			ref := life.Ref{Driver: fixture.Primary.Driver, Instance: fixture.Primary.Instance}
			before, err := host.opened.site.Snapshot(ref)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := host.opened.site.SetDesired(t.Context(), ref, life.MethodRestart, before.DesiredRevision); err != nil {
				t.Fatal(err)
			}
			time.Sleep(time.Second)
			synctest.Wait()
			after, err := host.opened.site.Snapshot(ref)
			if err != nil || after.ObservedState != life.ObservedRunning || after.Epoch == before.Epoch {
				t.Fatalf("restart: before=%+v after=%+v %v", before, after, err)
			}
			_, restarted := host.mcpLens(t, lens, "")
			if got := wallGraphResources(t, restarted, chargers); !slices.Equal(got, paths) {
				t.Fatalf("identities after restart = %v, want %v", got, paths)
			}

			host.close()
			reopened := startWallGraph(t, fixture, wallGraphWire(t, fixture, endpoint, frames), stateDir)
			_, again := reopened.mcpLens(t, lens, "")
			if got := wallGraphResources(t, again, chargers); !slices.Equal(got, paths) {
				t.Fatalf("identities after a new process = %v, want %v", got, paths)
			}
		})
	})

	run("relations", func(t *testing.T, host *wallGraphHost) {
		_, result := host.mcpLens(t, wallGraphLens(t, wallGraphHierarchy), "")
		paths := wallGraphResources(t, result, chargers)
		var got, want []string
		for index, path := range paths {
			asset := string(chargers[index].subject.Asset)
			want = append(want,
				asset+" "+wallGraphContains+" "+string(path.station)+" "+string(path.evse),
				asset+" "+wallGraphConnects+" "+string(path.evse)+" "+string(path.connector))
		}
		for _, relation := range result.Relations {
			if relation.Definition.ID != wallGraphContains && relation.Definition.ID != wallGraphConnects {
				continue
			}
			if relation.State != semreg.LinkQualified || relation.Coherence != graph.CoherenceCoherent || !relation.InPlane {
				t.Fatalf("relation is not served as current: %+v", relation)
			}
			got = append(got, string(relation.AssetID)+" "+string(relation.Definition.ID)+" "+string(relation.From)+" "+string(relation.To))
		}
		slices.Sort(got)
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Fatalf("charger relations = %v, want %v", got, want)
		}
	})

	run("plane_membership", func(t *testing.T, host *wallGraphHost) {
		_, hierarchy := host.mcpLens(t, wallGraphLens(t, wallGraphHierarchy), "")
		paths := wallGraphResources(t, hierarchy, chargers)
		data, failed := host.surface.call(mcp.SemanticResourcesListTool, map[string]any{"page_size": graph.MaxPageSize, "cut_id": hierarchy.Cut.CutID})
		var list graph.ResourcePage
		if err := json.Unmarshal(data, &list); failed || err != nil || list.CutID != hierarchy.Cut.CutID {
			t.Fatalf("resource list: %v %s", err, data)
		}
		planes := map[semreg.ResourceID][]graph.PlaneID{}
		for _, row := range list.Resources {
			planes[row.ResourceID] = row.Planes
		}
		catalog := host.catalogPlanes(t)
		// The catalog places a resource in a plane its kind admits only when the
		// resource is equipment there or an instance of that plane names it. A
		// charger publishes no provenance instance for its station.
		want := map[semreg.DefinitionID][]graph.PlaneID{
			wallGraphStation:   {graph.PlanePhysical, graph.PlaneEnergy, graph.PlaneDiagnostic},
			wallGraphEVSE:      {graph.PlanePhysical, graph.PlaneEnergy, graph.PlaneControl, graph.PlaneDiagnostic},
			wallGraphConnector: {graph.PlanePhysical, graph.PlaneEnergy, graph.PlaneControl, graph.PlaneDiagnostic},
		}
		admitted := slices.Clone(catalog[wallGraphStation])
		if !slices.Contains(admitted, graph.PlaneProvenance) {
			t.Fatalf("station kind planes = %v", admitted)
		}
		for _, kind := range []semreg.DefinitionID{wallGraphEVSE, wallGraphConnector} {
			if !slices.Equal(catalog[kind], want[kind]) {
				t.Fatalf("catalog planes of %s = %v", kind, catalog[kind])
			}
		}
		if !slices.Equal(slices.DeleteFunc(admitted, func(plane graph.PlaneID) bool { return plane == graph.PlaneProvenance }), want[wallGraphStation]) {
			t.Fatalf("catalog planes of the station = %v", catalog[wallGraphStation])
		}
		for _, path := range paths {
			for id, kind := range map[semreg.ResourceID]semreg.DefinitionID{path.station: wallGraphStation, path.evse: wallGraphEVSE, path.connector: wallGraphConnector} {
				if !slices.Equal(planes[id], want[kind]) {
					t.Fatalf("planes of %s %s = %v, want %v", kind, id, planes[id], want[kind])
				}
			}
		}
		embedded, err := graph.Embedded()
		if err != nil {
			t.Fatal(err)
		}
		// Every lens row states the listed planes that the lens reads.
		for _, lens := range embedded.Lenses() {
			_, result := host.mcpLens(t, lens, hierarchy.Cut.CutID)
			for _, row := range result.Resources {
				listed, charger := planes[row.Resource.ResourceID], row.AssetID == chargers[0].subject.Asset || row.AssetID == chargers[1].subject.Asset
				if !charger {
					continue
				}
				shared := slices.DeleteFunc(slices.Clone(listed), func(plane graph.PlaneID) bool { return !slices.Contains(lens.Planes, plane) })
				if !slices.Equal(row.Planes, shared) {
					t.Fatalf("%s planes of %s = %v, want %v", lens.ID, row.Resource.ResourceID, row.Planes, shared)
				}
			}
			for _, relation := range result.Relations {
				if relation.Definition.ID != wallGraphContains && relation.Definition.ID != wallGraphConnects {
					continue
				}
				onPlane := slices.ContainsFunc(catalog[relation.Definition.ID], func(plane graph.PlaneID) bool { return slices.Contains(lens.Planes, plane) })
				if relation.InPlane != onPlane {
					t.Fatalf("%s membership of %s = %t", lens.ID, relation.Definition.ID, relation.InPlane)
				}
			}
		}
	})

	run("availability", func(t *testing.T, host *wallGraphHost) {
		_, result := host.mcpLens(t, wallGraphLens(t, wallGraphHierarchy), "")
		paths := wallGraphResources(t, result, chargers)
		_, composition := host.mcpLens(t, wallGraphLens(t, "lens.equipment_composition"), result.Cut.CutID)
		for index, path := range paths {
			for id, want := range map[semreg.ResourceID][2]semreg.DefinitionID{
				path.evse:      {"evse.service.evse", "evse.capability.read.evse"},
				path.connector: {"evse.service.connector", "evse.capability.read.connector"},
			} {
				var services []semreg.ServiceInstance
				for _, service := range composition.Services {
					if service.Resource != nil && *service.Resource == id {
						services = append(services, service)
					}
				}
				if len(services) != 1 || services[0].AssetID != chargers[index].subject.Asset || services[0].Definition.ID != want[0] ||
					services[0].Qualification != semreg.QualificationQualified || services[0].Availability != semreg.AvailabilityAvailable {
					t.Fatalf("services of %s = %+v", id, services)
				}
				reads := 0
				for _, capability := range composition.Capabilities {
					if capability.ServiceInstance != services[0].InstanceID {
						continue
					}
					if capability.Qualification != semreg.QualificationQualified || capability.Availability != semreg.AvailabilityAvailable {
						t.Fatalf("capability of %s is not qualified and available: %+v", id, capability)
					}
					if capability.Definition.ID == want[1] {
						reads++
					}
				}
				if reads != 1 {
					t.Fatalf("%s capabilities of %s = %d, want 1", want[1], id, reads)
				}
			}
		}
	})

	run("graphql_and_mcp_lens", func(t *testing.T, host *wallGraphHost) {
		energy := wallGraphLens(t, wallGraphEnergy)
		_, served := host.mcpLens(t, energy, "")
		paths := wallGraphResources(t, served, chargers)
		for index, path := range paths {
			requireWallGraphAllocation(t, served, chargers[index].subject.Asset, path.connector, chargers[index].amperes)
		}
		embedded, err := graph.Embedded()
		if err != nil {
			t.Fatal(err)
		}
		for _, lens := range embedded.Lenses() {
			fromMCP, result := host.mcpLens(t, lens, served.Cut.CutID)
			fromGraphQL := host.graphQLLens(t, lens, served.Cut.CutID)
			if result.Cut.CutID != served.Cut.CutID || !bytes.Equal(fromMCP, fromGraphQL) {
				t.Fatalf("%s differs at one cut\nMCP: %s\nGraphQL: %s", lens.ID, fromMCP, fromGraphQL)
			}
		}
	})

	run("portal_catalog_and_lens", func(t *testing.T, host *wallGraphHost) {
		energy := wallGraphLens(t, wallGraphEnergy)
		_, result := host.mcpLens(t, energy, "")
		paths := wallGraphResources(t, result, chargers)
		mcpReply, _ := host.mcpLens(t, energy, result.Cut.CutID)
		if !bytes.Equal(mcpReply, host.graphQLLens(t, energy, result.Cut.CutID)) {
			t.Fatal("GraphQL and MCP energy lenses differ at the Portal cut")
		}
		catalog, rows := host.wallGraphPortalRows(t, result.Cut, chargers, paths)
		reader := portalResourceHost{t: t, surface: host.surface}
		planes := host.catalogPlanes(t)
		for index, row := range rows {
			path, charger := paths[index], chargers[index]
			asset := charger.subject.Asset
			reader.requireGraph(row, result.Cut, wallGraphEVSE, energy.ID)
			snapshot, _ := portalRowRecords(t, row)
			for _, record := range snapshot.Resources {
				at := slices.IndexFunc(result.Resources, func(member graph.LensResource) bool {
					return member.AssetID == asset && member.Resource.ResourceID == record.ResourceID
				})
				if at < 0 || !reflect.DeepEqual(record, result.Resources[at].Resource) {
					t.Fatalf("Portal resource %s differs from the energy lens", record.ResourceID)
				}
				want := slices.DeleteFunc(slices.Clone(planes[record.Kind]), func(plane graph.PlaneID) bool {
					return !slices.Contains(energy.Planes, plane)
				})
				if !slices.Equal(result.Resources[at].Planes, want) {
					t.Fatalf("Portal resource %s belongs to %v in the lens, want %v", record.ResourceID, result.Resources[at].Planes, want)
				}
			}
			if len(snapshot.Resources) != 3 || len(snapshot.Relations) != 2 {
				t.Fatalf("Portal snapshot of %s has %d resources and %d edges", asset, len(snapshot.Resources), len(snapshot.Relations))
			}
			for _, record := range snapshot.Relations {
				if !slices.ContainsFunc(result.Relations, func(edge graph.LensRelation) bool {
					return edge.AssetID == asset && edge.Definition == record.Definition && edge.From == record.From &&
						edge.To == record.To && edge.State == record.State && edge.Coherence == graph.CoherenceCoherent
				}) {
					t.Fatalf("Portal edge %s from %s to %s differs from the energy lens", record.Definition.ID, record.From, record.To)
				}
			}
			requireWallGraphAllocation(t, result, asset, path.connector, charger.amperes)
			facts := reader.rowFacts(row, wallGraphCurrent)
			if len(facts) != 1 {
				t.Fatalf("Portal EVSE %s allocations = %d, want one", row.ID, len(facts))
			}
			requireWallGraphAmperes(t, facts[0], charger.amperes)
			if !slices.ContainsFunc(catalog.Descriptors, func(descriptor catalogv1.ReadDescriptor) bool {
				if descriptor.DriverID != row.ContributionDriverID || descriptor.ManifestID != row.ContributionManifestID ||
					descriptor.ManifestVersion != row.ContributionManifestVersion {
					return false
				}
				return slices.ContainsFunc(descriptor.Fields, func(field contributionv1.Field) bool {
					return field.ServiceRef.ID == row.ServiceID && field.CapabilityRef.ID == row.CapabilityID
				})
			}) {
				t.Fatalf("Portal resource %s has no matching descriptor binding", row.ID)
			}
		}

		sibling := chargers[1].subject
		ref := life.Ref{Driver: sibling.Driver, Instance: sibling.Instance}
		status, err := host.opened.site.Snapshot(ref)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := host.opened.declarations.setDesired(t.Context(), ref, life.MethodStop, status.DesiredRevision); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		status, err = host.opened.site.Snapshot(ref)
		if err != nil || status.ObservedState != life.ObservedStopped {
			t.Fatalf("sibling did not stop: %s %v", status.ObservedState, err)
		}
		_, after := host.mcpLens(t, energy, "")
		if after.Cut.CutID == result.Cut.CutID || slices.ContainsFunc(after.Facts, func(fact graph.LensFact) bool {
			return fact.AssetID == sibling.Asset && fact.Key.FactID == wallGraphCurrent
		}) {
			t.Fatal("stopped sibling still supplies allocated current")
		}
		afterMCP, _ := host.mcpLens(t, energy, after.Cut.CutID)
		if !bytes.Equal(afterMCP, host.graphQLLens(t, energy, after.Cut.CutID)) {
			t.Fatal("GraphQL and MCP differ after sibling withdrawal")
		}
		_, remaining := host.wallGraphPortalRows(t, after.Cut, chargers[:1], paths[:1])
		if remaining[0].Source.SnapshotID != rows[0].Source.SnapshotID {
			t.Fatal("sibling withdrawal changed the remaining Portal publication")
		}
	})

	run("portal_bundle", func(t *testing.T, host *wallGraphHost) {
		reply, result := host.mcpLens(t, wallGraphLens(t, wallGraphEnergy), "")
		_, rows := host.wallGraphPortalRows(t, result.Cut, chargers, wallGraphResources(t, result, chargers))
		requireWallGraphPortalDisplay(t, host, reply, rows, chargers)
	})
}

// The shipped Portal bundle selects the row at the graph cut and renders
// the acquired value in the resource's catalog details.
func requireWallGraphPortalDisplay(t *testing.T, host *wallGraphHost, lens []byte, rows []catalogv1.Resource, chargers []wallGraphCharger) {
	t.Helper()
	amperes := make(map[string]string, len(rows))
	for index, row := range rows {
		amperes[row.ID] = chargers[index].amperes
	}
	body, err := json.Marshal(map[string]any{
		"catalog": json.RawMessage(host.post(t, "/graphql/portal/v1", map[string]any{"operationName": "PortalCatalogV1", "variables": map[string]any{}})),
		"lens":    json.RawMessage(lens), "amperes": amperes,
	})
	if err != nil {
		t.Fatal(err)
	}
	const script = `
const assert = require("node:assert/strict");
const { readFileSync } = require("node:fs");
const vm = require("node:vm");
const input = JSON.parse(readFileSync(0, "utf8"));
const context = vm.createContext({ HTMLElement: class {}, customElements: { define() {} }, console, TextEncoder,
  fetch: async () => ({ ok: true, json: async () => input.catalog }) });
vm.runInContext(readFileSync(process.argv[1], "utf8"), context);
(async () => {
  const catalog = await context.readPortalCatalog("/graphql/portal/v1");
  const shown = context.lensViewResources(catalog, input.lens);
  assert.deepEqual(Array.from(shown, (row) => row.resource_id).sort(), Object.keys(input.amperes).sort());
  for (const row of shown) {
    const resource = row.resource_id;
    const nav = context.portalGraphSelection({ planes: [] }, "resource", resource);
    assert.equal(nav.args.entry.resource, resource);
    const fact = input.lens.facts.find((fact) =>
      fact.asset_id === row.source.asset_id && fact.key.fact_id === "evse.limit.allocated_current");
    assert.ok(fact, resource);
    const candidate = fact.candidates[0].candidate_id;
    const details = context.portalCatalogResourceDetailRows(row, [], [], context.resourcePeers(catalog, row));
    const actual = details.filter(({ text }) => text.startsWith("Quality value: candidate=" + candidate + ";"));
    assert.deepEqual(Array.from(actual, ({ text }) => text), [
      "Quality value: candidate=" + candidate + "; kind=quantity; coefficient=" + input.amperes[resource] + "; exponent10=0; unit=unit.ampere",
    ]);
  }
})().catch((error) => { console.error(error); process.exitCode = 1; });
`
	runPortalCatalogBundle(t, script, body)
}

func TestComposedWallConnectorTargetReports(t *testing.T) {
	fixture, endpoint, frames := wallConnectorFixture(t)
	chargers := wallGraphChargers(fixture)
	// requireDispositions checks the items projected without loss: the five facts
	// a charger publishes, each read from one of its own resources, and the named
	// capabilities. Every other requested item is unknown with the reason of the
	// read, and is returned.
	requireDispositions := func(t *testing.T, report projection.ProjectionReport, path wallGraphPath, capabilities ...semreg.DefinitionID) map[semreg.DefinitionID]semreg.DefinitionID {
		t.Helper()
		reasons := map[projection.ItemKind]semreg.DefinitionID{
			projection.ItemFact:       "semantic.read.reason.value_unknown",
			projection.ItemCapability: "semantic.read.reason.capability_unknown",
		}
		subjects := map[semreg.DefinitionID]semreg.ResourceID{}
		unknown := map[semreg.DefinitionID]semreg.DefinitionID{}
		var admitted []semreg.DefinitionID
		for _, disposition := range report.Dispositions {
			switch {
			case disposition.Outcome == projection.ProjectionUnknown && disposition.Reason != nil && *disposition.Reason == reasons[disposition.Kind] &&
				len(disposition.SourceKeys) == 0 && len(disposition.Loss) == 0 && len(disposition.Resources) == 0:
				unknown[disposition.ItemID] = *disposition.Reason
				continue
			case disposition.Outcome != projection.ProjectionExact || len(disposition.Loss) != 0 || disposition.Reason != nil:
				t.Fatalf("disposition = %+v", disposition)
			}
			if disposition.Kind == projection.ItemCapability {
				admitted = append(admitted, disposition.ItemID)
				continue
			}
			if len(disposition.SourceKeys) != 1 || len(disposition.SourceKeys[0].Dimensions) != 1 || disposition.SourceKeys[0].Dimensions[0].Value.Text == nil {
				t.Fatalf("source keys of %s = %+v", disposition.ItemID, disposition.SourceKeys)
			}
			subject := semreg.ResourceID(*disposition.SourceKeys[0].Dimensions[0].Value.Text)
			wantCitation := []semreg.ResourceID{subject}
			// Connection status belongs to the diagnostic plane, outside energy_flow.
			if disposition.ItemID == "evse.status.connection" {
				wantCitation = nil
			}
			if !slices.Equal(disposition.Resources, wantCitation) {
				t.Fatalf("%s cites %v, want %v", disposition.ItemID, disposition.Resources, wantCitation)
			}
			subjects[disposition.ItemID] = subject
		}
		want := map[semreg.DefinitionID]semreg.ResourceID{
			wallGraphCurrent:                          path.connector,
			"evse.limit.allocated_current_expiry":     path.connector,
			"evse.status.connection":                  path.connector,
			"evse.energy.station_lifetime_charged":    path.station,
			"evse.energy.station_lifetime_discharged": path.station,
		}
		if !maps.Equal(subjects, want) || !slices.Equal(admitted, capabilities) {
			t.Fatalf("exact facts = %v, capabilities = %v, want %v and %v", subjects, admitted, want, capabilities)
		}
		return unknown
	}

	requireReportCut := func(t *testing.T, report projection.ProjectionReport, snapshot semreg.Snapshot, result graph.LensResult, asset semreg.AssetID) {
		t.Helper()
		if snapshot.AssetID != asset || report.SnapshotID != wallGraphCutSnapshot(t, result.Cut, asset) ||
			report.SnapshotID != snapshot.SnapshotID || report.Revisions != snapshot.Revisions ||
			report.Manifest.Lens == nil || *report.Manifest.Lens != result.Lens {
			t.Fatalf("report of %s has the wrong lens or revision at cut %s: %+v", asset, result.Cut.CutID, report.Manifest)
		}
		if _, err := projection.ValidateReport(snapshot, report, &result); err != nil {
			t.Fatalf("the owner refuses the report of %s: %v", asset, err)
		}
	}
	t.Run("portal_catalog_projection", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			host := startWallGraph(t, fixture, wallGraphWire(t, fixture, endpoint, frames), t.TempDir())
			_, result := host.mcpLens(t, wallGraphLens(t, wallGraphEnergy), "")
			paths := wallGraphResources(t, result, chargers)
			_, rows := host.wallGraphPortalRows(t, result.Cut, chargers, paths)
			for index, row := range rows {
				snapshot, report := portalRowRecords(t, row)
				requireReportCut(t, report, snapshot, result, chargers[index].subject.Asset)
				if report.Manifest.TargetID != "target:gateway-semantic-evse" ||
					!slices.Equal(report.Manifest.PackVersions, []semreg.PackRef{{ID: semreg.DefinitionID(hostEVSEPack.ID), Version: semreg.SemanticVersion(hostEVSEPack.Version)}}) {
					t.Fatalf("Portal report = %+v", report.Manifest)
				}
				if unknown := requireDispositions(t, report, paths[index]); len(unknown) != 0 {
					t.Fatalf("Portal report unknown items = %v", unknown)
				}
			}
		})
	})

	t.Run("typed_current_projection", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			host := startWallGraph(t, fixture, wallGraphWire(t, fixture, endpoint, frames), t.TempDir())
			_, result := host.mcpLens(t, wallGraphLens(t, wallGraphEnergy), "")
			paths := wallGraphResources(t, result, chargers)
			for index, charger := range chargers {
				body := host.post(t, "/graphql/m2m/v1", map[string]any{
					"operationName": "SemanticEVSECurrent",
					"query":         `query SemanticEVSECurrent($request:m2m_current_snapshot_request!){semantic_evse_current(request:$request){snapshot evaluation selections projection}}`,
					"variables": map[string]any{"request": map[string]any{
						"contract_id": "PUBLIC_GRAPHQL_SEMANTIC_EVSE_V1", "asset_ref": charger.subject.Asset,
					}},
				})
				current := decodeRecordedCurrent(t, body)
				report := current.Projection
				requireReportCut(t, report, current.Snapshot, result, charger.subject.Asset)
				if report.Manifest.TargetID != "target:gateway-semantic-evse" {
					t.Fatalf("typed current report target = %s", report.Manifest.TargetID)
				}
				if unknown := requireDispositions(t, report, paths[index]); len(unknown) != 0 {
					t.Fatalf("typed current report unknown items = %v", unknown)
				}
			}
		})
	})

	t.Run("semantic_snapshot_projection", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			host := startWallGraph(t, fixture, wallGraphWire(t, fixture, endpoint, frames), t.TempDir())
			_, result := host.mcpLens(t, wallGraphLens(t, wallGraphEnergy), "")
			paths := wallGraphResources(t, result, chargers)
			for index, charger := range chargers {
				asset := charger.subject.Asset
				data, failed := host.surface.call(mcp.SemanticSnapshotTool, map[string]any{"asset_ids": []semreg.AssetID{asset}})
				var view semanticview.View
				if err := json.Unmarshal(data, &view); failed || err != nil || len(view.Assets) != 1 || view.Assets[0].Projection == nil || view.Assets[0].Snapshot == nil {
					t.Fatalf("snapshot of %s: %v %s", asset, err, data)
				}
				report := *view.Assets[0].Projection
				requireReportCut(t, report, *view.Assets[0].Snapshot, result, asset)
				if report.Manifest.TargetID != "target:semantic-snapshot-read" {
					t.Fatalf("semantic read report of %s = %+v at %s", asset, report.Manifest, report.SnapshotID)
				}
				unknown := requireDispositions(t, report, paths[index],
					"evse.capability.read.connector", "evse.capability.read.evse", "evse.capability.set_allocated_current",
					"evse.capability.set_allocated_current_with_expiry", "evse.capability.set_supply")
				// A capability and a fact that the charger does not publish are
				// declared, not left out.
				for _, item := range []semreg.DefinitionID{"evse.capability.read.meter", "evse.ac.active_power"} {
					if unknown[item] == "" {
						t.Fatalf("%s is not declared for %s", item, asset)
					}
				}
			}
		})
	})
}
