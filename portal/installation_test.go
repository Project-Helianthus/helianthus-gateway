package portal

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"
)

func readFixture(installation Installation) func(context.Context) (Installation, error) {
	return func(context.Context) (Installation, error) { return installation, nil }
}

// deviceInstallation has one driver that lists one device.
func deviceInstallation(deviceID string) Installation {
	return Installation{Members: []DriverMember{{
		Driver: "fixturea", Instance: "one", Name: deviceListMember,
		Value: []any{map[string]any{"address": float64(0x10), "device_id": deviceID, "manufacturer": "Fixture"}},
	}}}
}

// twoDriverInstallation is a synthetic read of two hosted drivers. The first
// lists devices with planes and projections and keeps documents. The second
// publishes graph resources and members of its own.
func twoDriverInstallation() Installation {
	return Installation{
		Resources: []GraphResource{
			{AssetID: "asset:first", ResourceID: "resource:system", Kind: "resource.thermal_system", Facts: []GraphFact{
				{FactID: "thermal.measurement.outdoor_air_temperature", Value: json.RawMessage(`{"kind":"quantity","quantity":{"number":"274.65"}}`), Source: "protocol.first", Validity: "good", Availability: "available", Freshness: "fresh"},
				{FactID: "thermal.measurement.system_flow_temperature", Value: json.RawMessage(`{"kind":"quantity","quantity":{"number":"310.15"}}`), Source: "protocol.first", Validity: "good", Availability: "available", Freshness: "fresh"},
			}},
			{AssetID: "asset:second", ResourceID: "resource:battery", Kind: "resource.battery", Facts: []GraphFact{
				{FactID: "storage.measurement.state_of_charge", Value: json.RawMessage(`{"kind":"quantity","quantity":{"number":"81"}}`), Source: "protocol.second", Validity: "good", Availability: "available", Freshness: "fresh"},
			}},
		},
		Members: []DriverMember{
			{Driver: "fixturea", Instance: "one", Name: deviceListMember, Value: []any{map[string]any{
				"address": float64(0x10), "device_id": "regulator-fixture", "manufacturer": "Fixture", "software_version": "0101",
				"planes": []any{map[string]any{"name": "Heating", "methods": []any{map[string]any{"name": "get_operational_data"}}}},
				"projections": []any{map[string]any{"plane": "Service", "nodes": []any{map[string]any{"id": "n1"}, map[string]any{"id": "n2"}},
					"edges": []any{map[string]any{"from": "n1", "to": "n2"}}}},
			}}},
			{Driver: "fixturea", Instance: "one", Name: "query.zones", Value: []any{map[string]any{"name": "Upstairs", "mode": "auto"}}},
			{Driver: "fixturea", Instance: "one", Name: "query.system", Value: map[string]any{"state": map[string]any{
				"outdoor_temperature": 77.5, "flow_temperature": 88.5, "water_pressure": 1.5,
			}}},
			{Driver: "fixturea", Instance: "one", Name: "system.outdoor_temperature", Value: 77.5},
			{Driver: "fixturea", Instance: "one", Name: "system.flow_temperature", Value: 88.5},
			{Driver: "fixtureb", Instance: "two", Name: "level", Value: float64(7)},
			{Driver: "fixtureb", Instance: "two", Name: "partners", Value: []any{map[string]any{"name": "Wallbox", "state": "connected"}}},
		},
	}
}

func portalGet(t *testing.T, h http.Handler, target string) *httptest.ResponseRecorder {
	t.Helper()
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, target, nil))
	return w
}

func portalJSON[T any](t *testing.T, h http.Handler, target string) T {
	t.Helper()
	w := portalGet(t, h, target)
	var out T
	if w.Code != http.StatusOK {
		t.Fatalf("%s status=%d body=%s", target, w.Code, w.Body.String())
	}
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
		t.Fatalf("%s: %v %s", target, err, w.Body.String())
	}
	return out
}

func TestDeviceValueAndProjectionRoutesAreGone(t *testing.T) {
	h := NewHandler(Options{ReadInstallation: readFixture(twoDriverInstallation())})
	for _, route := range []string{"registry/devices", "semantic/snapshot", "projection/devices", "projection/graph?address=0x10&plane=Service"} {
		if w := portalGet(t, h, "/api/v1/"+route); w.Code != http.StatusNotFound {
			t.Fatalf("%s status=%d", route, w.Code)
		}
	}
}

// Mutations caught: a list, the graph or the members of one driver left out of
// the search.
func TestSearchFindsEveryDriver(t *testing.T) {
	h := NewHandler(Options{ReadInstallation: readFixture(twoDriverInstallation())})
	for query, want := range map[string]string{
		"regulator-fixture": "registry/device/reg:fixturea/one/10",
		"heating":           "registry/plane/reg:fixturea/one/10:heating",
		"operational":       "registry/method/reg:fixturea/one/10:heating:get_operational_data",
		"resource.battery":  "registry/resource/graph:resource:battery",
		"state_of_charge":   "semantic/value/graph:resource:battery:storage.measurement.state_of_charge",
		"274.65":            "semantic/value/graph:resource:system:thermal.measurement.outdoor_air_temperature",
		"protocol.second":   "semantic/value/graph:resource:battery:storage.measurement.state_of_charge",
		"upstairs":          "semantic/entry/fixturea/one/query.zones[0]",
		"wallbox":           "semantic/entry/fixtureb/two/partners[0]",
		"level":             "semantic/member/fixtureb/two/level",
		"service":           "projection/plane/proj:fixturea/one/10:service",
		// A field of a document by its name and by its path.
		"water_pressure":       "semantic/entry/fixturea/one/query.system.state",
		"state.water_pressure": "semantic/entry/fixturea/one/query.system.state",
	} {
		found := portalJSON[struct{ Items []SearchResult }](t, h, "/api/v1/search?q="+query)
		if !slices.ContainsFunc(found.Items, func(item SearchResult) bool { return item.Layer+"/"+item.Kind+"/"+item.ID == want }) {
			t.Errorf("search %q = %+v, want %s", query, found.Items, want)
		}
	}
	for _, query := range []string{"77.5", "88.5"} {
		if found := portalJSON[struct{ Items []SearchResult }](t, h, "/api/v1/search?q="+query); len(found.Items) != 0 {
			t.Errorf("search %q found the value of a driver member: %+v", query, found.Items)
		}
	}
}

// Mutations caught: a layer built from one driver only, and an outdoor or flow
// temperature taken from a driver member instead of the graph.
func TestSnapshotComparisonAndIssueReportReadEveryDriver(t *testing.T) {
	installation := twoDriverInstallation()
	h := NewHandler(Options{ReadInstallation: func(context.Context) (Installation, error) { return installation, nil }})

	capture := portalGet(t, h, "/api/v1/snapshots/capture?label=first")
	body := capture.Body.String()
	for _, want := range []string{
		"regulator-fixture", "resource:battery", "Upstairs", "Wallbox", `"water_pressure":1.5`, `"plane":"Service"`,
		"274.65", "310.15", "protocol.first",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("snapshot lacks %s: %s", want, body)
		}
	}
	for _, absent := range []string{"77.5", "88.5"} {
		if strings.Contains(body, absent) {
			t.Errorf("snapshot holds %s of a driver member: %s", absent, body)
		}
	}

	installation = twoDriverInstallation()
	installation.Resources[0].Facts[0].Value = json.RawMessage(`{"kind":"quantity","quantity":{"number":"275.15"}}`)
	installation.Members[6].Value = []any{map[string]any{"name": "Wallbox", "state": "charging"}}
	portalGet(t, h, "/api/v1/snapshots/capture?label=second")
	diff := portalGet(t, h, "/api/v1/snapshots/diff").Body.String()
	for _, want := range []string{"275.15", "charging"} {
		if !strings.Contains(diff, want) {
			t.Errorf("comparison lacks %s: %s", want, diff)
		}
	}

	draft := portalJSON[IssueDraft](t, h, "/api/v1/issues/draft")
	evidence, err := json.Marshal(draft.Evidence)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"regulator-fixture", "resource:battery", "Wallbox", "275.15"} {
		if !strings.Contains(string(evidence), want) {
			t.Errorf("issue report lacks %s", want)
		}
	}
}

// Mutations caught: a stream count taken from one driver only.
func TestStreamTimelineAndProvenanceCountEveryDriver(t *testing.T) {
	h := NewHandler(Options{ReadInstallation: readFixture(twoDriverInstallation())})
	stream := portalGet(t, h, "/api/v1/stream?interval_ms=200&max_events_per_second=30&max_events=1").Body.String()
	for _, want := range []string{
		`"registry":{"device_count":3}`, `"resource_count":2`, `"value_count":3`, `"member_count":4`,
		`"projection":{"device_count":1,"projection_count":1}`,
	} {
		if !strings.Contains(stream, want) {
			t.Errorf("stream lacks %s: %s", want, stream)
		}
	}
	for _, route := range []string{"timeline/events", "provenance/events"} {
		if got := portalJSON[struct{ Count int }](t, h, "/api/v1/"+route+"?layer=composite"); got.Count != 1 {
			t.Errorf("%s count=%d", route, got.Count)
		}
	}
}

func TestToolsReportAnUnreadableInstallation(t *testing.T) {
	h := NewHandler(Options{ReadInstallation: func(context.Context) (Installation, error) { return Installation{}, errors.New("closed") }})
	for _, route := range []string{"search?q=a", "snapshots/capture"} {
		if w := portalGet(t, h, "/api/v1/"+route); w.Code != http.StatusServiceUnavailable {
			t.Fatalf("%s status=%d", route, w.Code)
		}
	}
}

// Mutations caught: the relations of the graph left out of the projection tools.
func TestProjectionToolsReadGraphRelations(t *testing.T) {
	relation := GraphRelation{Definition: "fixture.contains", From: "resource:battery", To: "resource:cell", Planes: []string{"fixture.power"}}
	installation := Installation{Resources: []GraphResource{
		{AssetID: "asset:second", ResourceID: "resource:battery", Kind: "resource.battery", Relations: []GraphRelation{relation}},
	}}
	h := NewHandler(Options{ReadInstallation: readFixture(installation)})
	found := portalJSON[struct{ Items []SearchResult }](t, h, "/api/v1/search?q=fixture.power")
	if !slices.ContainsFunc(found.Items, func(item SearchResult) bool {
		return item.Layer == "projection" && item.ID == "proj:resource:battery:fixture.power"
	}) {
		t.Errorf("search = %+v", found.Items)
	}
	if body := portalGet(t, h, "/api/v1/snapshots/capture").Body.String(); !strings.Contains(body, `"definition":"fixture.contains"`) {
		t.Errorf("snapshot lacks the relation: %s", body)
	}
	stream := portalGet(t, h, "/api/v1/stream?interval_ms=200&max_events_per_second=30&max_events=1").Body.String()
	if !strings.Contains(stream, `"projection":{"device_count":1,"projection_count":1}`) {
		t.Errorf("stream = %s", stream)
	}
}

// Mutations caught: a private hardware address of a driver in the evidence of
// an issue report.
func TestIssueReportWithholdsHardwareAddresses(t *testing.T) {
	installation := Installation{Members: []DriverMember{
		{Driver: "fixturea", Instance: "one", Name: deviceListMember, Value: []any{map[string]any{
			"address": float64(0x10), "device_id": "regulator-fixture", "mac_address": "private-first",
		}}},
		{Driver: "fixturea", Instance: "one", Name: "query.system", Value: map[string]any{"identity": map[string]any{"MacAddress": "private-second"}}},
		{Driver: "fixturea", Instance: "one", Name: "device.mac_address", Value: "private-third"},
	}}
	h := NewHandler(Options{ReadInstallation: readFixture(installation)})
	portalGet(t, h, "/api/v1/snapshots/capture")
	report := portalGet(t, h, "/api/v1/issues/export").Body.String()
	if !strings.Contains(report, "regulator-fixture") || strings.Contains(report, "private-") {
		t.Errorf("issue report = %s", report)
	}
}

// Mutations caught: the key identifier of a peer in the evidence of an issue
// report, under its own name or inside another text.
func TestIssueReportWithholdsPeerKeys(t *testing.T) {
	installation := Installation{Members: []DriverMember{
		{Driver: "fixturea", Instance: "one", Name: "remotes", Value: []any{map[string]any{"ski": "private-first", "link_state": "connected"}}},
		{Driver: "fixturea", Instance: "one", Name: "sources", Value: []any{map[string]any{"ski": "private-second", "path": "one/private-second/1"}}},
		{Driver: "fixturea", Instance: "one", Name: "view", Value: map[string]any{"remotes": `[{"ski":"private-first"}]`, "remote_ski": "private-third", "local_ski": "private-fourth"}},
	}}
	h := NewHandler(Options{ReadInstallation: readFixture(installation)})
	capture := portalGet(t, h, "/api/v1/snapshots/capture").Body.String()
	report := portalGet(t, h, "/api/v1/issues/export").Body.String()
	for _, body := range []string{capture, report} {
		if !strings.Contains(body, "connected") || !strings.Contains(body, "one/withheld/1") || strings.Contains(body, "private-") {
			t.Errorf("body = %s", body)
		}
	}
}

func TestInvestigationToolsWithholdInstallerFields(t *testing.T) {
	const firstCode = 810011234567
	fixture := func(tag string, code int64, pressure float64) Installation {
		return Installation{Members: []DriverMember{
			{Driver: "fixturea", Instance: "one", Name: "query.system", Value: map[string]any{
				"config": map[string]any{
					"installer_name": "document-name-" + tag, "installer_phone_number": "document-phone-" + tag,
					"installer_access_code": float64(code),
				},
				"state": map[string]any{"water_pressure": pressure},
			}},
			{Driver: "fixturea", Instance: "one", Name: "query.boiler_circuit", Value: map[string]any{
				"config": map[string]any{"installer_phone_number": "boiler-phone-" + tag, "pump_mode": "auto"},
			}},
			{Driver: "fixturea", Instance: "one", Name: "system_config.installer_name", Value: "attribute-name-" + tag},
			{Driver: "fixturea", Instance: "one", Name: "system_config.installer_phone_number", Value: "attribute-phone-" + tag},
			{Driver: "fixturea", Instance: "one", Name: "system_config.installer_access_code", Value: float64(code + 1)},
			{Driver: "fixturea", Instance: "one", Name: "system_state.water_pressure", Value: pressure},
		}}
	}
	installation := fixture("first", firstCode, 1.25)
	h := NewHandler(Options{ReadInstallation: func(context.Context) (Installation, error) { return installation, nil }})
	withheld := []string{"installer_name", "installer_phone_number", "installer_access_code"}
	for i, tag := range []string{"first", "second"} {
		for _, prefix := range []string{"document-name-", "document-phone-", "boiler-phone-", "attribute-name-", "attribute-phone-"} {
			withheld = append(withheld, prefix+tag)
		}
		code := firstCode + 2*int64(i)
		withheld = append(withheld, strconv.FormatInt(code, 10), strconv.FormatInt(code+1, 10))
	}
	assertEvidence := func(surface, text string, allowed ...string) {
		t.Helper()
		for _, term := range withheld {
			if strings.Contains(text, term) {
				t.Errorf("%s exposes synthetic installer field or value %q", surface, term)
			}
		}
		for _, term := range allowed {
			if !strings.Contains(text, term) {
				t.Errorf("%s lacks allowed reading %q", surface, term)
			}
		}
	}
	first := portalJSON[json.RawMessage](t, h, "/api/v1/snapshots/capture?label=first")
	assertEvidence("first snapshot", string(first), `"water_pressure":1.25`, `"system_state.water_pressure":1.25`, `"pump_mode":"auto"`)
	installation = fixture("second", firstCode+2, 1.75)
	second := portalJSON[json.RawMessage](t, h, "/api/v1/snapshots/capture?label=second")
	assertEvidence("second snapshot", string(second), `"water_pressure":1.75`, `"system_state.water_pressure":1.75`, `"pump_mode":"auto"`)
	diff := portalJSON[json.RawMessage](t, h, "/api/v1/snapshots/diff?limit=1000")
	assertEvidence("comparison", string(diff), "query.system", "state.water_pressure", "system_state.water_pressure", "1.25", "1.75")

	for _, query := range withheld {
		found := portalJSON[struct{ Items []SearchResult }](t, h, "/api/v1/search?q="+query)
		if len(found.Items) != 0 {
			t.Errorf("search %q found %d installer results", query, len(found.Items))
		}
	}
	allowed := portalJSON[struct{ Items []SearchResult }](t, h, "/api/v1/search?q=water_pressure")
	for _, id := range []string{"fixturea/one/query.system.state", "fixturea/one/system_state.water_pressure"} {
		if !slices.ContainsFunc(allowed.Items, func(item SearchResult) bool { return item.ID == id }) {
			t.Errorf("search lacks allowed result %q", id)
		}
	}

	for _, route := range []string{"draft", "export"} {
		report := portalJSON[struct {
			Evidence json.RawMessage
			Markdown string
		}](t, h, "/api/v1/issues/"+route)
		assertEvidence(route+" evidence", string(report.Evidence), `"water_pressure":1.25`, `"system_state.water_pressure":1.75`, `"pump_mode":"auto"`)
		assertEvidence(route+" Markdown", report.Markdown, `"water_pressure": 1.25`, `"system_state.water_pressure": 1.75`, `"pump_mode": "auto"`)
	}
}

// Mutations caught: a failed read of a member shown as a removal only.
func TestComparisonNamesUnreadableMembers(t *testing.T) {
	installation := twoDriverInstallation()
	h := NewHandler(Options{ReadInstallation: func(context.Context) (Installation, error) { return installation, nil }})
	portalGet(t, h, "/api/v1/snapshots/capture?label=first")
	installation = twoDriverInstallation()
	for _, at := range []int{0, 1} { // the device list and query.zones
		installation.Members[at].Value, installation.Members[at].Unreadable = nil, "unavailable"
	}
	portalGet(t, h, "/api/v1/snapshots/capture?label=second")
	diff := portalJSON[struct{ Items []SnapshotDiffEntry }](t, h, "/api/v1/snapshots/diff?limit=1000")
	for _, name := range []string{deviceListMember, "query.zones"} {
		path := `$.semantic.members.fixturea/one["` + name + `"].read_status`
		if !slices.ContainsFunc(diff.Items, func(entry SnapshotDiffEntry) bool {
			return entry.Path == path && entry.Change == "added" && entry.To == `"unavailable"`
		}) {
			t.Errorf("comparison lacks %s: %+v", path, diff.Items)
		}
	}
}

// Mutations caught: the fields of a member that one snapshot could not read
// shown as removed or added, and the changes of a readable sibling lost.
func TestComparisonDoesNotRemoveTheFieldsOfAnUnreadMember(t *testing.T) {
	complete := twoDriverInstallation()
	unread := twoDriverInstallation()
	for _, at := range []int{1, 2} { // query.zones and query.system
		unread.Members[at].Value, unread.Members[at].Unreadable = nil, "unavailable"
	}
	unread.Members[5].Value = float64(8) // level
	stale := twoDriverInstallation()
	for _, at := range []int{1, 2} {
		stale.Members[at].Value, stale.Members[at].Unreadable = nil, "stale"
	}
	stale.Members[5].Value = float64(8)

	zones := `$.semantic.members.fixturea/one["query.zones"].read_status`
	system := `$.semantic.members.fixturea/one["query.system"].read_status`
	level := "$.semantic.members.fixtureb/two.level"
	for name, test := range map[string]struct {
		from, to Installation
		change   string
		paths    []string
	}{
		"unread later":   {complete, unread, "added", []string{zones, system, level}},
		"unread earlier": {unread, complete, "removed", []string{zones, system, level}},
		"unread twice":   {unread, stale, "changed", []string{zones, system}},
	} {
		installation := test.from
		h := NewHandler(Options{ReadInstallation: func(context.Context) (Installation, error) { return installation, nil }})
		portalGet(t, h, "/api/v1/snapshots/capture?label=first")
		installation = test.to
		portalGet(t, h, "/api/v1/snapshots/capture?label=second")
		diff := portalJSON[struct{ Items []SnapshotDiffEntry }](t, h, "/api/v1/snapshots/diff?limit=1000")
		var paths []string
		for _, entry := range diff.Items {
			if !strings.HasPrefix(entry.Path, "$.semantic.") {
				continue
			}
			paths = append(paths, entry.Path)
			if entry.Path != level && entry.Change != test.change {
				t.Errorf("%s: entry = %+v, want %s", name, entry, test.change)
			}
		}
		slices.Sort(paths)
		slices.Sort(test.paths)
		if !slices.Equal(paths, test.paths) {
			t.Errorf("%s: paths = %v, want %v", name, paths, test.paths)
		}
	}
}

// Mutations caught: the devices and projections of a driver whose list one
// snapshot could not read shown as removed or added by a comparison.
func TestComparisonDoesNotRemoveTheDevicesOfAnUnreadList(t *testing.T) {
	complete := twoDriverInstallation()
	unread := twoDriverInstallation()
	unread.Members[0].Value, unread.Members[0].Unreadable = nil, "unavailable"
	for name, order := range map[string][]Installation{
		"unread later":   {complete, unread},
		"unread earlier": {unread, complete},
	} {
		installation := order[0]
		h := NewHandler(Options{ReadInstallation: func(context.Context) (Installation, error) { return installation, nil }})
		portalGet(t, h, "/api/v1/snapshots/capture?label=first")
		installation = order[1]
		portalGet(t, h, "/api/v1/snapshots/capture?label=second")
		diff := portalJSON[struct{ Items []SnapshotDiffEntry }](t, h, "/api/v1/snapshots/diff?limit=1000")
		var named bool
		for _, entry := range diff.Items {
			named = named || strings.HasSuffix(entry.Path, `["`+deviceListMember+`"].read_status`)
			if strings.HasPrefix(entry.Path, "$.registry") || strings.HasPrefix(entry.Path, "$.projection") {
				t.Errorf("%s: comparison reports a device of the unread list: %+v", name, entry)
			}
		}
		if !named {
			t.Errorf("%s: comparison does not name the unread list: %+v", name, diff.Items)
		}
	}
}

// Mutations caught: a member whose name holds a dot sharing the path of a
// nested member, so that a comparison loses one of them.
func TestComparisonKeepsDottedNamesApart(t *testing.T) {
	entries := buildSnapshotDiffEntries(
		map[string]any{"meter": map[string]any{"power": 10}, "meter.power": 20},
		map[string]any{"meter": map[string]any{"power": 11}, "meter.power": 20},
	)
	if len(entries) != 1 || entries[0].Path != "$.meter.power" || entries[0].To != "11" {
		t.Fatalf("entries = %+v", entries)
	}
}

// Mutations caught: the candidates of a fact paired by position, so that a new
// candidate makes an unchanged reading look changed.
func TestComparisonPairsCandidatesByName(t *testing.T) {
	fact := func(candidate, value string) GraphFact {
		return GraphFact{FactID: "fixture.level", Candidate: candidate, Value: json.RawMessage(value)}
	}
	installation := Installation{Resources: []GraphResource{
		{AssetID: "asset:one", ResourceID: "resource:one", Facts: []GraphFact{fact("source/b", `"20"`)}},
	}}
	h := NewHandler(Options{ReadInstallation: func(context.Context) (Installation, error) { return installation, nil }})
	portalGet(t, h, "/api/v1/snapshots/capture?label=first")
	installation.Resources[0].Facts = []GraphFact{fact("source/a", `"10"`), fact("source/b", `"20"`)}
	portalGet(t, h, "/api/v1/snapshots/capture?label=second")
	diff := portalJSON[struct{ Items []SnapshotDiffEntry }](t, h, "/api/v1/snapshots/diff?limit=100")
	added := false
	for _, entry := range diff.Items {
		if !strings.HasPrefix(entry.Path, "$.semantic.") {
			continue
		}
		added = true
		if entry.Change != "added" || !strings.Contains(entry.Path, "source/a") {
			t.Errorf("entry = %+v", entry)
		}
	}
	if !added {
		t.Errorf("comparison lacks the new candidate: %+v", diff.Items)
	}
}

// Mutations caught: the value of a plain driver member left out of the search.
func TestSearchFindsThePlainValueOfAMember(t *testing.T) {
	h := NewHandler(Options{ReadInstallation: readFixture(Installation{Members: []DriverMember{
		{Driver: "fixtureb", Instance: "two", Name: "level", Value: float64(7319)},
		{Driver: "fixtureb", Instance: "two", Name: "mode", Value: "eco-fixture"},
	}})})
	for query, want := range map[string]string{"7319": "fixtureb/two/level", "eco-fixture": "fixtureb/two/mode"} {
		found := portalJSON[struct{ Items []SearchResult }](t, h, "/api/v1/search?q="+query)
		if len(found.Items) != 1 || found.Items[0].Kind != "member" || found.Items[0].ID != want {
			t.Errorf("search %q = %+v, want member %s", query, found.Items, want)
		}
	}
}

// Mutations caught: the values of an asset that one snapshot does not include
// shown as removed or added by a comparison.
func TestComparisonDoesNotRemoveTheValuesOfAnOmittedAsset(t *testing.T) {
	complete := twoDriverInstallation()
	partial := twoDriverInstallation()
	partial.Resources = partial.Resources[:1] // without asset:second
	partial.NotIncluded = []OmittedAsset{{AssetID: "asset:second", Reason: "source_unavailable"}}
	for name, order := range map[string][]Installation{
		"omitted later":   {complete, partial},
		"omitted earlier": {partial, complete},
	} {
		installation := order[0]
		h := NewHandler(Options{ReadInstallation: func(context.Context) (Installation, error) { return installation, nil }})
		portalGet(t, h, "/api/v1/snapshots/capture?label=first")
		installation = order[1]
		portalGet(t, h, "/api/v1/snapshots/capture?label=second")
		diff := portalJSON[struct{ Items []SnapshotDiffEntry }](t, h, "/api/v1/snapshots/diff?limit=1000")
		var named bool
		for _, entry := range diff.Items {
			named = named || entry.Path == `$.semantic.not_included.asset:second`
			if strings.Contains(entry.Path, "resource:battery") || strings.HasPrefix(entry.Path, "$.registry") ||
				strings.Contains(entry.From+entry.To, "resource:battery") {
				t.Errorf("%s: comparison reports the omitted asset: %+v", name, entry)
			}
		}
		if !named {
			t.Errorf("%s: comparison does not name the omitted asset: %+v", name, diff.Items)
		}
	}
}
