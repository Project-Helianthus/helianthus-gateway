package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway/portal"
	"github.com/Project-Helianthus/helianthus-gateway/portal/contributionv1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/tree"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/graph"
)

type servedPage struct {
	DriverID    string `json:"driver_id"`
	Diagnostics []struct {
		MemberID string `json:"member_id"`
		Kind     string `json:"kind"`
	} `json:"diagnostics"`
}

// servedPages reads the catalog that the Portal page reads. A publication that
// lands during the capture refuses that one read, as it does for the page, and
// the catalog is read again.
func servedPages(t *testing.T, catalog http.Handler) []servedPage {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		recorder := httptest.NewRecorder()
		request := httptest.NewRequest(http.MethodPost, "/graphql/portal/v1", strings.NewReader(`{"operationName":"PortalCatalogV1","variables":{}}`))
		request.Header.Set("Content-Type", "application/json")
		catalog.ServeHTTP(recorder, request)
		var reply struct {
			Data struct {
				Catalog *struct {
					Descriptors []servedPage `json:"descriptors"`
				} `json:"portalCatalogV1"`
			} `json:"data"`
		}
		if err := json.Unmarshal(recorder.Body.Bytes(), &reply); err == nil && reply.Data.Catalog != nil {
			return reply.Data.Catalog.Descriptors
		}
		if time.Now().After(deadline) {
			t.Fatalf("catalog: status %d, body %s", recorder.Code, recorder.Body)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func waitForServedPages(t *testing.T, ctx context.Context, catalog http.Handler, want int) []servedPage {
	t.Helper()
	for {
		pages := servedPages(t, catalog)
		if len(pages) == want {
			return pages
		}
		select {
		case <-ctx.Done():
			t.Fatalf("the catalog serves %d pages, want %d", len(pages), want)
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// The pages of the Portal come from the driver: its description is published
// while the instance runs and withdrawn when it stops, and the page reaches the
// members it names through the driver's namespace.
func TestHostedDriverPageFollowsTheInstance(t *testing.T) {
	h := newNamespaceHost(t)
	contributions, err := newGatewayPortalCatalogContributions()
	if err != nil {
		t.Fatal(err)
	}
	source := newGatewayPortalCatalogSource(contributions)
	bindGatewayComposedSurfaces(h.host, source)
	catalog := newPortalCatalogV1Handler(source)
	if pages := servedPages(t, catalog); len(pages) != 0 {
		t.Fatalf("a page without a publication: %+v", pages)
	}
	ctx, cancel := context.WithCancel(h.ctx)
	defer cancel()
	followed := h.host.followDriverPages(ctx, contributions, []driver.Factory{heatingFactory(), h.peer})

	// The second driver describes nothing, so the one page is the heating one.
	page := waitForServedPages(t, h.ctx, catalog, 1)[0]
	if page.DriverID != string(heatingRef.Instance) {
		t.Fatalf("page of %q, want %q", page.DriverID, heatingRef.Instance)
	}
	members := h.members(t)
	member := func(kind, local string) namespaceMember {
		t.Helper()
		key, found := members[string(heatingRef.Driver)+" "+kind+" "+local]
		if !found {
			t.Fatalf("the driver does not list the %s %s", kind, local)
		}
		return key
	}
	described := []string{}
	for _, diagnostic := range page.Diagnostics {
		described = append(described, diagnostic.MemberID)
		member(map[string]string{"action": "method", "field": "attribute"}[diagnostic.Kind], diagnostic.MemberID)
	}
	for _, local := range []string{"explorer_scan_start", "standard_services"} {
		if !slices.Contains(described, local) {
			t.Fatalf("the description lacks %s: %v", local, described)
		}
	}

	call := func(local, input string, out any) {
		t.Helper()
		if err := json.Unmarshal(h.call(t, member("method", local), []byte(input)), out); err != nil {
			t.Fatalf("%s: %v", local, err)
		}
	}

	// The device list.
	var attribute map[string]struct {
		Value struct {
			Encoded []byte `json:"encoded"`
		} `json:"value"`
	}
	devicesKey := member("attribute", "query.devices")
	h.graph(t, `query($key:member_key_input!) { `+devicesKey.Namespace+`_read(key:$key) { value { encoded status } } }`, namespaceVariables(devicesKey, nil), &attribute)
	var devices []struct {
		Address  int    `json:"address"`
		DeviceID string `json:"device_id"`
	}
	if err := json.Unmarshal(attribute[devicesKey.Namespace+"_read"].Value.Encoded, &devices); err != nil || len(devices) == 0 {
		t.Fatalf("devices %s (%v)", attribute[devicesKey.Namespace+"_read"].Value.Encoded, err)
	}

	// The progress stream, opened as the page opens it, and a scan beside it.
	stream := member("stream", "explorer_scan_progress")
	server := httptest.NewServer(h.subscription)
	t.Cleanup(server.Close)
	variables, err := json.Marshal(namespaceVariables(stream, nil))
	if err != nil {
		t.Fatal(err)
	}
	field := stream.Namespace + "_subscribe"
	query := url.Values{"sse": {"1"}, "variables": {string(variables)}, "query": {`subscription($key:member_key_input!) { ` + field + `(key:$key) { native } }`}}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"?"+query.Encode(), nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = response.Body.Close() })
	lines := bufio.NewScanner(response.Body)
	lines.Buffer(nil, 1<<20)
	type scanEvent struct {
		Event   string `json:"event"`
		Phase   string `json:"phase"`
		Results []struct {
			Addr   int    `json:"addr"`
			RawHex string `json:"raw_hex"`
		} `json:"results"`
	}
	next := func() scanEvent {
		t.Helper()
		for lines.Scan() {
			data, ok := strings.CutPrefix(lines.Text(), "data:")
			if !ok || !strings.Contains(data, field) {
				continue
			}
			var result struct {
				Data map[string]struct{ Native []byte }
			}
			var event scanEvent
			if err := json.Unmarshal([]byte(data), &result); err != nil {
				t.Fatalf("stream result %s: %v", data, err)
			}
			if err := json.Unmarshal(result.Data[field].Native, &event); err != nil {
				t.Fatalf("stream event %s: %v", data, err)
			}
			return event
		}
		t.Fatalf("the event stream ended: %v", lines.Err())
		return scanEvent{}
	}
	if first := next(); first.Event != "state" || first.Phase != "idle" {
		t.Fatalf("first event %+v", first)
	}
	var started struct{ Status string }
	call("explorer_scan_start", fmt.Sprintf(`{"kind":"b509","target":%d,"opcode":13,"b509_addr_min":512,"b509_addr_max":513}`, connectedSiteAddresses.heatSource), &started)
	if started.Status != "started" {
		t.Fatalf("scan start: %+v", started)
	}
	event := next()
	steps := 0
	for ; event.Event != "end"; event = next() {
		if event.Event == "step" {
			steps++
		}
	}
	if steps == 0 || event.Phase != "done" || len(event.Results) != 2 || !strings.HasSuffix(event.Results[0].RawHex, "8001") {
		t.Fatalf("after %d steps the scan ended as %+v", steps, event)
	}
	var status, results struct {
		Phase   string
		Results []json.RawMessage
	}
	call("explorer_scan_status", `{}`, &status)
	call("explorer_scan_results", `{}`, &results)
	if status.Phase != "done" || len(status.Results) != 2 || len(results.Results) != 2 {
		t.Fatalf("status %+v, results %+v", status, results)
	}
	var cancelled struct{ Status string }
	call("explorer_scan_cancel", `{}`, &cancelled)
	if cancelled.Status != "no_active_scan" {
		t.Fatalf("cancel after the end: %+v", cancelled)
	}

	// One register and the serial number.
	var register struct {
		RawHex string `json:"raw_hex"`
		Error  string
	}
	readRegister := fmt.Sprintf(`{"kind":"b509","target":%d,"opcode":13,"addr":512}`, connectedSiteAddresses.heatSource)
	call("explorer_read", readRegister, &register)
	if register.Error != "" || !strings.HasSuffix(register.RawHex, "8001") {
		t.Fatalf("register: %+v", register)
	}
	var identification struct {
		Target int
		Chunks []string
		Serial *string
	}
	call("explorer_identification", fmt.Sprintf(`{"target":%d}`, connectedSiteAddresses.heatSource), &identification)
	if identification.Target != int(connectedSiteAddresses.heatSource) || len(identification.Chunks) != 4 ||
		identification.Serial == nil || *identification.Serial != "00-00-00-0011111111-2222-222233-33" {
		t.Fatalf("identification: %+v", identification)
	}

	// The standard-service methods give the documents of the factory catalogue.
	catalogue := heatingFactory()
	namespaceName, _ := catalogue.StandardServicesList()["namespace"].(string)
	commandID := namespaceName + ".service_data.start_counts"
	requestedBlock := uint8(3)
	for _, tc := range []struct {
		local, args string
		want        func() (map[string]any, error)
	}{
		{"standard_services", `{}`, func() (map[string]any, error) { return catalogue.StandardServicesList(), nil }},
		{"standard_commands", `{"pb":3}`, func() (map[string]any, error) { return catalogue.StandardCommandsList(&requestedBlock) }},
		{"standard_command", `{"id":"` + commandID + `"}`, func() (map[string]any, error) { return catalogue.StandardCommandGet(commandID) }},
		{"standard_decode", `{"pb":3,"sb":4,"direction":"request","frame_type":"addressed","payload_hex":"0102"}`,
			func() (map[string]any, error) { return catalogue.StandardDecode(3, 4, "request", "addressed", "0102") }},
	} {
		var method, want any
		call(tc.local, tc.args, &method)
		document, err := tc.want()
		if err != nil {
			t.Fatal(err)
		}
		raw, err := json.Marshal(document)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(raw, &want); err != nil {
			t.Fatal(err)
		}
		if namespaceName == "" || want == nil || !reflect.DeepEqual(method, want) {
			t.Fatalf("%s = %v\nwant = %v", tc.local, method, want)
		}
	}
	var capability map[string]json.RawMessage
	call("standard_responder_capability", `{}`, &capability)
	if _, held := capability["capability"]; !held {
		t.Fatalf("responder capability: %v", capability)
	}

	// A stop withdraws the page; the next generation publishes it again although
	// the host's generation number starts over.
	running, err := h.host.site.Snapshot(heatingRef)
	if err != nil {
		t.Fatal(err)
	}
	requireRecoveryFixtureDecision(t, h.ctx, h.host.site, heatingRef, life.MethodStop, running.DesiredRevision)
	stopped := waitForGatewayHostState(t, h.ctx, h.host, heatingRef, life.ObservedStopped)
	waitForServedPages(t, h.ctx, catalog, 0)
	requireRecoveryFixtureDecision(t, h.ctx, h.host.site, heatingRef, life.MethodStart, stopped.DesiredRevision)
	h.admit(t)
	if replaced := waitForServedPages(t, h.ctx, catalog, 1)[0]; replaced.DriverID != string(heatingRef.Instance) {
		t.Fatalf("replacement page: %+v", replaced)
	}

	// The process's stop takes the page with it.
	cancel()
	select {
	case <-followed:
	case <-h.ctx.Done():
		t.Fatal("the follower did not end")
	}
	if pages := servedPages(t, catalog); len(pages) != 0 {
		t.Fatalf("pages after the follower ended: %+v", pages)
	}
}

// membershipTree is a tree with one reserved instance and no registrations.
func membershipTree(t *testing.T) (*tree.Tree, *tree.InstanceRegistry, func(uint64) *tree.InstanceRegistry) {
	t.Helper()
	catalog, err := graph.Embedded()
	if err != nil {
		t.Fatal(err)
	}
	store := graph.NewCutStore(func() time.Time { return time.Unix(0, 0) })
	cut, err := graph.AssembleCut(nil, catalog, graph.CutPartial)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Retain(cut, nil, catalog); err != nil {
		t.Fatal(err)
	}
	view := tree.CutView{
		Ref: graph.CutRef{CutID: cut.ID(), Completeness: graph.CutPartial, Members: cut.Members()},
		Cut: cut, Store: store, Catalog: catalog,
	}
	built, err := tree.New(tree.Config{
		Registry: tree.RegistryConfig{Installation: "synthetic", Bridge: "bridge.synthetic", Incarnation: "synthetic", Lifecycle: setterCallLifecycle{}},
		Cuts:     setterCallCuts{view: view}, Operations: struct{ tree.OperationPort }{},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(built.Registry.Close)
	if err := built.Registry.Reserve(driver.Namespace{Owner: "synthetic", Key: "synthetic"}, []driver.InstanceKey{"one"}); err != nil {
		t.Fatal(err)
	}
	bind := func(generation uint64) *tree.InstanceRegistry {
		t.Helper()
		bound, err := built.Registry.Bind("synthetic", "one", generation)
		if err != nil {
			t.Fatal(err)
		}
		return bound
	}
	return built, bind(1), bind
}

// The membership that admits a page is read once per state of the tree, so it
// has to follow every change of the tree and a change of the tree itself.
func TestDriverPageMembershipFollowsTheTree(t *testing.T) {
	register := func(bound *tree.InstanceRegistry, local driver.MemberID) {
		t.Helper()
		if err := bound.Method(bound.Root(), driver.MethodSpec{Local: local, Schema: "synthetic-bytes", Scope: "synthetic"},
			func(context.Context, []byte) ([]byte, error) { return nil, nil }); err != nil {
			t.Fatal(err)
		}
	}
	index := &gatewayPortalSemanticIndex{}
	held := func(owner, contract, kind, local string, want bool) {
		t.Helper()
		ref := contributionv1.NativeContractRef{Owner: owner, Contract: contract, Version: "1.0.0"}
		if got := index.HasNativeMember(ref, kind, local); got != want {
			t.Fatalf("member %s %s of %s/%s held = %t, want %t", kind, local, owner, contract, got, want)
		}
	}
	first, bound, rebind := membershipTree(t)
	index.bindHostTree(first)
	held("synthetic", "none", "action", "alpha", false)
	register(bound, "alpha")
	held("synthetic", "none", "action", "alpha", true)        // by owner
	held("other", "synthetic-bytes", "action", "alpha", true) // by schema
	held("other", "none", "action", "alpha", false)
	held("synthetic", "none", "field", "alpha", false)
	held("synthetic", "none", "action", "beta", false)

	first.Registry.Fence(tree.Fence{Instance: tree.InstanceRef{Driver: "synthetic", Instance: "one"}, Generation: 1})
	held("synthetic", "none", "action", "alpha", false)
	register(rebind(2), "alpha")
	held("synthetic", "none", "action", "alpha", true)

	// A second tree with as many changes holds other members.
	second, other, _ := membershipTree(t)
	for _, local := range []driver.MemberID{"beta", "gamma", "delta"} {
		register(other, local)
	}
	if first.Registry.Position() != second.Registry.Position() {
		t.Fatalf("positions differ: %d and %d", first.Registry.Position(), second.Registry.Position())
	}
	index.bindHostTree(second)
	held("synthetic", "none", "action", "alpha", false)
	held("synthetic", "none", "action", "beta", true)
}

type describedPage struct {
	document []byte
	err      error
}

func (d describedPage) PortalContribution(driver.InstanceKey) ([]byte, error) {
	return d.document, d.err
}

// Each publication of one contributor takes a later generation than the one
// before it, and the instance's own generation where that is later still.
func TestDriverPagePublicationGenerations(t *testing.T) {
	contributions, err := newGatewayPortalCatalogContributions()
	if err != nil {
		t.Fatal(err)
	}
	surface := gatewayPortalSurface{contributions: contributions}
	document, err := heatingFactory().PortalContribution("first")
	if err != nil {
		t.Fatal(err)
	}
	other, err := heatingFactory().PortalContribution("second")
	if err != nil {
		t.Fatal(err)
	}
	published := map[string]uint64{}
	publish := func(document []byte, generation life.DriverGeneration, want contributionv1.DriverGeneration) {
		t.Helper()
		// The description's members are not in a bound tree, so admission
		// refuses the page; the generation that it was offered with is the same.
		owner, err := publishDriverPage(surface, &driverPage{describer: describedPage{document: document}, generation: generation}, published)
		if err == nil || owner != want {
			t.Fatalf("owner %+v, want %+v (%v)", owner, want, err)
		}
	}
	publish(document, 1, contributionv1.DriverGeneration{DriverID: "first", Generation: 1})
	publish(document, 1, contributionv1.DriverGeneration{DriverID: "first", Generation: 2})
	publish(document, 7, contributionv1.DriverGeneration{DriverID: "first", Generation: 7})
	publish(document, 1, contributionv1.DriverGeneration{DriverID: "first", Generation: 8})
	publish(other, 1, contributionv1.DriverGeneration{DriverID: "second", Generation: 1})

	for name, describer := range map[string]describedPage{
		"refused":     {err: errors.New("no description")},
		"not a page":  {document: []byte(`{}`)},
		"not decoded": {document: []byte(`{`)},
	} {
		owner, err := publishDriverPage(surface, &driverPage{describer: describer, generation: 1}, published)
		if err == nil || owner != (contributionv1.DriverGeneration{}) {
			t.Fatalf("%s: owner %+v, error %v", name, owner, err)
		}
	}
}

// The pages have no routes of their own in the gateway.
func TestPortalServesNoRouteForDriverPages(t *testing.T) {
	options, err := newGatewayHTTPPortalOptions(newHTTPSurfaceFixture(t).surface)
	if err != nil {
		t.Fatal(err)
	}
	served := portal.NewHandler(options)
	namespaceName, _ := heatingFactory().StandardServicesList()["namespace"].(string)
	if namespaceName == "" {
		t.Fatal("the catalogue names no namespace")
	}
	standard := "/api/v1/" + strings.ReplaceAll(namespaceName, "_", "-") + "/"
	for _, path := range []string{
		"/api/v1/explorer/scans", "/api/v1/explorer/scans/current", "/api/v1/explorer/scans/current/results",
		"/api/v1/explorer/scans/current/stream", "/api/v1/explorer/read/b524", "/api/v1/explorer/read/b509", "/api/v1/explorer/read/scanid",
		standard + "services", standard + "commands", standard + "command", standard + "decode",
	} {
		recorder := httptest.NewRecorder()
		served.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, path, nil))
		if recorder.Code != http.StatusNotFound {
			t.Errorf("GET %s = %d, want 404", path, recorder.Code)
		}
	}
}

// Without a driver that describes a page there is none, and nothing to wait for.
func TestDriverPagesNeedADescribingDriver(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	peer := namespacePeer{ticks: make(chan string)}
	opened, err := openGatewayHost(ctx, filepath.Join(t.TempDir(), "runtime.json"),
		[]gatewayHostInstance{{Kind: string(namespacePeerKind), Instance: "peer.one", Enabled: true}}, peer)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := opened.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	if err := opened.Start(ctx); err != nil {
		t.Fatal(err)
	}
	waitForGatewayHostState(t, ctx, opened, life.Ref{Driver: namespacePeerKind, Instance: "peer.one"}, life.ObservedRunning)
	contributions, err := newGatewayPortalCatalogContributions()
	if err != nil {
		t.Fatal(err)
	}
	catalog := newPortalCatalogV1Handler(newGatewayPortalCatalogSource(contributions))
	select {
	case <-opened.followDriverPages(ctx, contributions, []driver.Factory{peer, heatingFactory()}):
	case <-ctx.Done():
		t.Fatal("the follower waits without a page to follow")
	}
	if pages := servedPages(t, catalog); len(pages) != 0 {
		t.Fatalf("pages without a describing driver: %+v", pages)
	}
}
