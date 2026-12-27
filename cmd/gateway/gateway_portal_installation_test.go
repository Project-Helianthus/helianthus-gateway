package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/Project-Helianthus/helianthus-gateway/portal"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/tree"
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
