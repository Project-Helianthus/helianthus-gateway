package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway/portal"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/tree"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

// The Portal tools read a host with two drivers: the heating driver on a
// synthetic installation and a second driver with members of its own.
func TestPortalToolsReadTheHostedDrivers(t *testing.T) {
	h := newNamespaceHost(t)
	h.site.setSystemTemperatures(1.25, 36.5)
	h.step(t, "discovery", "config", "state", "system")
	read := gatewayPortalInstallation(func() *tree.Tree { return h.host.site.Tree() })

	installation, err := read(h.ctx)
	if err != nil {
		t.Fatal(err)
	}
	// The graph values, with the source that the graph names.
	graphValues := map[string]portal.GraphFact{}
	for _, resource := range installation.Resources {
		for _, fact := range resource.Facts {
			graphValues[fact.FactID] = fact
		}
	}
	for fact, kelvin := range map[string]string{
		"thermal.measurement.outdoor_air_temperature": `"coefficient":"2744"`,  // 274.4 K
		"thermal.measurement.system_flow_temperature": `"coefficient":"30965"`, // 309.65 K
	} {
		value := graphValues[fact]
		if !strings.Contains(string(value.Value), kelvin) || value.Source == "" || value.Freshness == "" {
			t.Errorf("%s = %s source=%q freshness=%q, want %s with its source", fact, value.Value, value.Source, value.Freshness, kelvin)
		}
	}
	var related int
	for _, resource := range installation.Resources {
		for _, relation := range resource.Relations {
			if relation.Definition == "" || len(relation.Planes) == 0 || (relation.From != resource.ResourceID && relation.To != resource.ResourceID) {
				t.Errorf("relation of %s = %+v", resource.ResourceID, relation)
			}
			related++
		}
	}
	t.Logf("relations=%d", related)
	var listed []any
	var adapter, peerLevel bool
	for _, member := range installation.Members {
		switch {
		case member.Driver == string(heatingRef.Driver) && member.Name == "query.devices":
			listed, _ = member.Value.([]any)
		case member.Driver == string(heatingRef.Driver) && member.Name == "query.adapter_hardware_info":
			adapter = true
		case member.Driver == string(namespacePeerKind) && member.Name == "level":
			peerLevel = member.Value == float64(7)
		}
	}
	if len(listed) == 0 || !adapter || !peerLevel {
		t.Fatalf("devices=%d adapter=%v second driver=%v", len(listed), adapter, peerLevel)
	}

	served := portal.NewHandler(portal.Options{ReadInstallation: read})
	get := func(target string) string {
		t.Helper()
		reply := httptest.NewRecorder()
		served.ServeHTTP(reply, httptest.NewRequest(http.MethodGet, target, nil).WithContext(h.ctx))
		if reply.Code != http.StatusOK {
			t.Fatalf("%s status=%d body=%s", target, reply.Code, reply.Body)
		}
		return reply.Body.String()
	}
	device, _ := listed[0].(map[string]any)
	deviceID, _ := device["device_id"].(string)
	for query, want := range map[string]string{
		deviceID:                  "registry/device",
		"resource.zone":           "registry/resource",
		"outdoor_air_temperature": "semantic/value",
		"level":                   "semantic/member",
		"service":                 "projection/plane",
	} {
		var found struct{ Items []portal.SearchResult }
		if err := json.Unmarshal([]byte(get("/api/v1/search?limit=1000&q="+query)), &found); err != nil {
			t.Fatal(err)
		}
		if !slices.ContainsFunc(found.Items, func(item portal.SearchResult) bool { return item.Layer+"/"+item.Kind == want }) {
			t.Errorf("search %q = %+v, want %s", query, found.Items, want)
		}
	}

	first := get("/api/v1/snapshots/capture?label=first")
	for _, want := range []string{deviceID, `"coefficient":"2744"`, `"coefficient":"30965"`, "query.adapter_hardware_info", `"level":7`, `"plane":"Service"`} {
		if !strings.Contains(first, want) {
			t.Errorf("snapshot lacks %s", want)
		}
	}
	// A driver member never supplies the outdoor or the flow temperature.
	for _, absent := range []string{`"outdoor_temperature"`, `"flow_temperature"`, `.outdoor_temperature"`, `.flow_temperature"`} {
		if strings.Contains(first, absent) {
			t.Errorf("snapshot holds %s of a driver member", absent)
		}
	}
	h.site.setSystemTemperatures(2.25, 36.5)
	h.step(t, "state", "system")
	get("/api/v1/snapshots/capture?label=second")
	var diff struct{ Items []portal.SnapshotDiffEntry }
	if err := json.Unmarshal([]byte(get("/api/v1/snapshots/diff?limit=5000")), &diff); err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(diff.Items, func(entry portal.SnapshotDiffEntry) bool {
		return strings.Contains(entry.Path, "outdoor_air_temperature") && strings.HasSuffix(entry.Path, "coefficient") && strings.Contains(entry.To, "2754")
	}) {
		var graphPaths []string
		for _, entry := range diff.Items {
			if strings.Contains(entry.Path, ".resources.") {
				graphPaths = append(graphPaths, entry.Path+" "+entry.From+" -> "+entry.To)
			}
		}
		t.Errorf("comparison lacks the new outdoor temperature: %v", graphPaths)
	}

	stream := get("/api/v1/stream?interval_ms=200&max_events_per_second=30&max_events=1")
	for _, want := range []string{`"device_count"`, `"value_count"`, `"projection_count"`} {
		if !strings.Contains(stream, want) {
			t.Errorf("stream lacks %s: %s", want, stream)
		}
	}
	for _, route := range []string{"timeline/events", "provenance/events"} {
		if got := get("/api/v1/" + route + "?layer=composite"); !strings.Contains(got, `"count":1`) {
			t.Errorf("%s = %s", route, got)
		}
	}
	if report := get("/api/v1/issues/export"); !strings.Contains(report, deviceID) {
		t.Errorf("issue report lacks the device: %s", report)
	}
}

type portalBrokenPeer struct {
	namespacePeer
	level *atomic.Int64
}

const portalFixturePeerKey = "fixture.peer.key"

func (p portalBrokenPeer) Construct(context.Context, driver.InstancePlan) (driver.Instance, error) {
	return p, nil
}

func (p portalBrokenPeer) Start(ctx context.Context, session driver.Session) error {
	native := session.Native()
	root := native.(interface{ Root() driver.NodeRef }).Root()
	for local, read := range map[string]driver.NativeReader{
		"broken": func(context.Context) ([]byte, error) { return nil, errors.New("read failed") },
		"empty":  func(context.Context) ([]byte, error) { return nil, nil },
	} {
		if err := native.ReadMember(root, hookMemberSpec(local, "unit.count"), read); err != nil {
			return err
		}
	}
	transport, err := native.Node(hookNodeSpec("transport.one", nil))
	if err != nil {
		return err
	}
	first, err := native.Node(hookNodeSpec(portalFixturePeerKey, &transport))
	if err != nil {
		return err
	}
	second, err := native.Node(hookNodeSpec("device.two", &transport))
	if err != nil {
		return err
	}
	for _, member := range []struct {
		node driver.NodeRef
		name string
		read driver.NativeReader
	}{
		{first, "level", func(context.Context) ([]byte, error) { return strconv.AppendInt(nil, p.level.Load(), 10), nil }},
		{second, "level", func(context.Context) ([]byte, error) { return []byte("24"), nil }},
		{first, "ski", func(context.Context) ([]byte, error) { return []byte(strconv.Quote(portalFixturePeerKey)), nil }},
		{first, "source", func(context.Context) ([]byte, error) {
			return []byte(strconv.Quote("peer/" + portalFixturePeerKey)), nil
		}},
		{first, "installer_name", func(context.Context) ([]byte, error) { return []byte(`"private-name"`), nil }},
		{second, "nested_fault", func(context.Context) ([]byte, error) { return nil, errors.New("read failed") }},
	} {
		if err := native.ReadMember(member.node, hookMemberSpec(member.name, "unit.count"), member.read); err != nil {
			return err
		}
	}
	return p.namespacePeer.Start(ctx, session)
}

// Mutations caught: a member whose read fails left out of the read, so that a
// comparison shows it as removed only.
func TestPortalNamesAMemberThatCannotBeRead(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	var level atomic.Int64
	level.Store(13)
	host, err := openGatewayHost(ctx, filepath.Join(t.TempDir(), "runtime.json"), []gatewayHostInstance{
		{Kind: string(namespacePeerKind), Instance: "peer.one", Enabled: true},
	}, portalBrokenPeer{namespacePeer: namespacePeer{ticks: make(chan string)}, level: &level})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := host.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	if err := host.Start(ctx); err != nil {
		t.Fatal(err)
	}
	waitForGatewayHostState(t, ctx, host, life.Ref{Driver: namespacePeerKind, Instance: "peer.one"}, life.ObservedRunning)

	read := gatewayPortalInstallation(func() *tree.Tree { return host.site.Tree() })
	installation, err := read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	found := map[string]portal.DriverMember{}
	for _, member := range installation.Members {
		found[member.Name] = member
	}
	if broken := found["broken"]; broken.Unreadable != string(tree.StatusUnavailable) || broken.Value != nil {
		t.Errorf("broken = %+v", broken)
	}
	if level := found["level"]; level.Unreadable != "" || level.Value != float64(7) {
		t.Errorf("level = %+v", level)
	}
	if empty, listed := found["empty"]; listed && empty.Unreadable != "" {
		t.Errorf("empty = %+v", empty)
	}
	t.Run("NestedMembers", func(t *testing.T) {
		served := portal.NewHandler(portal.Options{ReadInstallation: read})
		get := func(route string) string {
			t.Helper()
			reply := httptest.NewRecorder()
			served.ServeHTTP(reply, httptest.NewRequest(http.MethodGet, "/api/v1/"+route, nil).WithContext(ctx))
			body := reply.Body.String()
			if reply.Code != http.StatusOK {
				t.Fatalf("%s status=%d body=%s", route, reply.Code, body)
			}
			for _, private := range []string{portalFixturePeerKey, "/ski", "installer_name", "private-name"} {
				if strings.Contains(body, private) {
					t.Errorf("%s exposes %q", route, private)
				}
			}
			return body
		}
		var found struct{ Items []portal.SearchResult }
		if err := json.Unmarshal([]byte(get("search?q=level")), &found); err != nil {
			t.Fatal(err)
		}
		ids := map[string]bool{}
		for _, member := range found.Items {
			ids[member.ID] = true
		}
		if len(found.Items) != 3 || len(ids) != 3 {
			t.Errorf("search returned %d results with %d distinct IDs, want 3", len(found.Items), len(ids))
		}
		var report struct {
			Evidence struct {
				Members []portal.DriverMember `json:"driver_members"`
			}
		}
		if err := json.Unmarshal([]byte(get("issues/export")), &report); err != nil {
			t.Fatal(err)
		}
		for _, want := range []any{float64(13), float64(24), "peer/withheld"} {
			if !slices.ContainsFunc(report.Evidence.Members, func(member portal.DriverMember) bool { return member.Value == want }) {
				t.Errorf("issue report lacks value %v", want)
			}
		}
		if !slices.ContainsFunc(report.Evidence.Members, func(member portal.DriverMember) bool {
			return strings.HasSuffix(member.Name, "/nested_fault") && member.Unreadable == string(tree.StatusUnavailable) && member.Value == nil
		}) {
			t.Error("issue report lacks the unavailable child member")
		}
		first := get("snapshots/capture?label=first")
		for _, want := range []string{`"level":7`, `/level":13`, `/level":24`, "peer/withheld", "nested_fault", `"read_status":"unavailable"`} {
			if !strings.Contains(first, want) {
				t.Errorf("snapshot lacks %s", want)
			}
		}
		level.Store(14)
		get("snapshots/capture?label=second")
		var diff struct{ Items []portal.SnapshotDiffEntry }
		if err := json.Unmarshal([]byte(get("snapshots/diff")), &diff); err != nil {
			t.Fatal(err)
		}
		var levels []portal.SnapshotDiffEntry
		for _, entry := range diff.Items {
			if strings.Contains(entry.Path, ".semantic.members") && strings.HasSuffix(entry.Path, "level") {
				levels = append(levels, entry)
			}
		}
		if len(levels) != 1 || levels[0].From != "13" || levels[0].To != "14" {
			t.Errorf("level changes = %+v, want only 13 to 14", levels)
		}
		if stream := get("stream?interval_ms=200&max_events=1"); !strings.Contains(stream, `"member_count":6`) {
			t.Errorf("stream member count: %s", stream)
		}
	})
}
