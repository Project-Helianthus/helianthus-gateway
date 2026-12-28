package main

import (
	"context"
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/portal/contributionv1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

// TestH08RecordCarriesEveryEndpointOption varies every field of one endpoint
// entry. Each change must change exactly the operand it names, and only the
// label and the family may change the instance key.
func TestH08RecordCarriesEveryEndpointOption(t *testing.T) {
	base := func() ebusgateway.ModbusTCPEndpointConfig {
		return ebusgateway.ModbusTCPEndpointConfig{Label: "roof", Family: "huawei.emma", Endpoint: h08EndpointA, DialTimeout: 2 * time.Second, Units: []byte{1, 2},
			Pacing: ebusgateway.ModbusTCPPacing{Gap: 300 * time.Millisecond, Settle: 2 * time.Second, Cycle: 45 * time.Second, BackoffFloor: 6 * time.Second, BackoffCeiling: 200 * time.Second}}
	}
	record := func(entry ebusgateway.ModbusTCPEndpointConfig) (string, map[string]any) {
		t.Helper()
		records, err := modbusTCPHostInstances(ebusgateway.ModbusTCPConfig{Enabled: true, Endpoints: []ebusgateway.ModbusTCPEndpointConfig{entry}})
		if err != nil || len(records) != 1 || !records[0].Enabled || records[0].Kind != managedHostKind() || records[0].Instance != string(records[0].statusID) {
			t.Fatalf("records=%+v err=%v", records, err)
		}
		operands := map[string]any{}
		for section, raw := range map[string]json.RawMessage{"transport": records[0].Transport, "options": records[0].Options} {
			var members map[string]any
			if err := json.Unmarshal(raw, &members); err != nil {
				t.Fatal(err)
			}
			for name, value := range members {
				if pacing, ok := value.(map[string]any); ok {
					for field, duration := range pacing {
						operands[section+"."+name+"."+field] = duration
					}
					continue
				}
				operands[section+"."+name] = value
			}
		}
		return records[0].Instance, operands
	}
	key, want := record(base())
	if expected := map[string]any{
		"transport.endpoint": h08EndpointA, "transport.dial_timeout": 2e9, "options.label": "roof", "options.family": "huawei.emma", "options.units": []any{1.0, 2.0},
		"options.pacing.gap": 3e8, "options.pacing.settle": 2e9, "options.pacing.cycle": 45e9, "options.pacing.backoff_floor": 6e9, "options.pacing.backoff_ceiling": 200e9,
	}; key != "modbus.huawei.emma.roof" || !reflect.DeepEqual(want, expected) {
		t.Fatalf("instance=%s operands=%v; want %v", key, want, expected)
	}
	for operand, tc := range map[string]struct {
		mutate func(*ebusgateway.ModbusTCPEndpointConfig)
		value  any
		key    string
	}{
		"transport.endpoint":             {func(e *ebusgateway.ModbusTCPEndpointConfig) { e.Endpoint = h08EndpointB }, h08EndpointB, key},
		"transport.dial_timeout":         {func(e *ebusgateway.ModbusTCPEndpointConfig) { e.DialTimeout = 3 * time.Second }, 3e9, key},
		"options.label":                  {func(e *ebusgateway.ModbusTCPEndpointConfig) { e.Label = "barn" }, "barn", "modbus.huawei.emma.barn"},
		"options.family":                 {func(e *ebusgateway.ModbusTCPEndpointConfig) { e.Family = "huawei.sdongle" }, "huawei.sdongle", "modbus.huawei.sdongle.roof"},
		"options.units":                  {func(e *ebusgateway.ModbusTCPEndpointConfig) { e.Units = []byte{3} }, []any{3.0}, key},
		"options.pacing.gap":             {func(e *ebusgateway.ModbusTCPEndpointConfig) { e.Pacing.Gap = 400 * time.Millisecond }, 4e8, key},
		"options.pacing.settle":          {func(e *ebusgateway.ModbusTCPEndpointConfig) { e.Pacing.Settle = 3 * time.Second }, 3e9, key},
		"options.pacing.cycle":           {func(e *ebusgateway.ModbusTCPEndpointConfig) { e.Pacing.Cycle = 50 * time.Second }, 50e9, key},
		"options.pacing.backoff_floor":   {func(e *ebusgateway.ModbusTCPEndpointConfig) { e.Pacing.BackoffFloor = 7 * time.Second }, 7e9, key},
		"options.pacing.backoff_ceiling": {func(e *ebusgateway.ModbusTCPEndpointConfig) { e.Pacing.BackoffCeiling = 250 * time.Second }, 250e9, key},
	} {
		t.Run(operand, func(t *testing.T) {
			entry := base()
			tc.mutate(&entry)
			gotKey, got := record(entry)
			expected := map[string]any{}
			for name, value := range want {
				expected[name] = value
			}
			expected[operand] = tc.value
			if gotKey != tc.key || !reflect.DeepEqual(got, expected) {
				t.Fatalf("instance=%s operands=%v; want %s %v", gotKey, got, tc.key, expected)
			}
		})
	}
}

// TestH08EveryFamilyReachesTheDriver: the gateway withholds no family. Each
// entry is planned by the driver, or reported with the driver's own reason.
func TestH08EveryFamilyReachesTheDriver(t *testing.T) {
	cfg := ebusgateway.DefaultConfig()
	cfg.ModbusTCPConfig = h08V2(
		ebusgateway.ModbusTCPEndpointConfig{Label: "default", Family: "sunspec", Endpoint: h08EndpointA},
		ebusgateway.ModbusTCPEndpointConfig{Label: "site-a", Family: "huawei.smartlogger", Endpoint: "tcp://logger-a.example.invalid:502", Units: []byte{1, 2}},
		ebusgateway.ModbusTCPEndpointConfig{Label: "site-b", Family: "huawei.sdongle", Endpoint: "tcp://dongle-b.example.invalid:502", Units: []byte{1}},
		ebusgateway.ModbusTCPEndpointConfig{Label: "site-c", Family: "huawei.emma", Endpoint: "tcp://emma-c.example.invalid:502", Units: []byte{1}},
	)
	records, err := modbusTCPHostInstances(cfg.ModbusTCPConfig)
	if err != nil || len(records) != 4 {
		t.Fatalf("records = %+v, %v", records, err)
	}
	planned, refused := configuredHostInstances(records, nil)
	if len(planned) != 4 || len(refused) != 0 {
		t.Fatalf("planned %d records, refused %+v", len(planned), refused)
	}
	sidecars := prepareManagedSidecars(context.Background(), cfg, newTestSemanticHub(t), rctlGUID, nil)
	var ids []runtimecontrol.DriverID
	for _, record := range h08HostRecords(sidecars) {
		ids = append(ids, record.statusID)
	}
	want := []runtimecontrol.DriverID{managedSunSpecID, "modbus.huawei.smartlogger.site-a", "modbus.huawei.sdongle.site-b", "modbus.huawei.emma.site-c"}
	if !slices.Equal(ids, want) || !slices.Equal(sidecars.endpoints, want) {
		t.Fatalf("host records = %v endpoints = %v; want %v", ids, sidecars.endpoints, want)
	}
}

const dongleFamily = "huawei.sdongle"

// TestInstancePortalPanelIsAdmittedFromTheDriverDeclaration: the page of an
// instance is the driver's, under the instance's key, and the validator admits
// its diagnostics from the reply the driver declares. A live namespace member
// cannot extend that reply.
func TestInstancePortalPanelIsAdmittedFromTheDriverDeclaration(t *testing.T) {
	records := h08HostRecords(prepareManagedSidecars(context.Background(), h08RoofConfig(dongleFamily), newTestSemanticHub(t), rctlGUID, nil))
	if len(records) != 1 {
		t.Fatalf("host records = %+v", records)
	}
	factory := registeredInstanceFactory(t)
	describer, ok := factory.(driverPageDescriber)
	if !ok {
		t.Fatalf("%T describes no page", factory)
	}
	if _, err := factory.Plan(driver.Config{Instance: records[0].Instance, Enabled: true, Transport: records[0].Transport, Options: records[0].Options}); err != nil {
		t.Fatal(err)
	}
	page := &driverPage{describer: describer, kind: driver.DriverKind(managedHostKind()), key: driver.InstanceKey(records[0].Instance), generation: 1}
	admit := func(factories ...driver.Factory) ([]contributionv1.AcceptedDescriptor, error) {
		t.Helper()
		contributions, err := newGatewayPortalCatalogContributions()
		if err != nil {
			t.Fatal(err)
		}
		contributions.bindDrivers(factories)
		_, err = publishDriverPage(gatewayPortalSurface{contributions: contributions}, page, map[string]uint64{})
		return contributions.snapshot().Accepted, err
	}
	if accepted, err := admit(); err == nil || len(accepted) != 0 {
		t.Fatalf("without the driver: accepted = %+v, %v", accepted, err)
	}
	accepted, err := admit(factory)
	if err != nil || len(accepted) != 1 {
		t.Fatalf("accepted = %+v, %v", accepted, err)
	}
	manifest := accepted[0].Manifest
	if manifest.Contributor.DriverID != string(h08Roof(dongleFamily)) || manifest.ManifestID != "portal.huawei.instance" || len(manifest.Fields) != 0 {
		t.Fatalf("manifest = %+v", manifest)
	}
	var shown []string
	for _, diagnostic := range manifest.Diagnostics {
		shown = append(shown, diagnostic.MemberID+"="+diagnostic.Label.Default)
	}
	var recorded contributionv1.Manifest
	if err := json.Unmarshal(recordedFile(t, "consumers/portal_instance_page.json"), &recorded); err != nil {
		t.Fatal(err)
	}
	var want []string
	for _, diagnostic := range recorded.Diagnostics {
		want = append(want, diagnostic.MemberID+"="+diagnostic.Label.Default)
	}
	slices.Sort(shown)
	slices.Sort(want)
	if len(want) != 11 || !slices.Equal(shown, want) {
		t.Fatalf("diagnostics = %v, recorded %v", shown, want)
	}

	index, err := newGatewayPortalSemanticIndex()
	if err != nil {
		t.Fatal(err)
	}
	index.bindDrivers([]driver.Factory{factory})
	contract := manifest.Contributor.NativeContract
	if !index.HasNativeMember(contract, "field", "family") {
		t.Fatalf("%+v: family is refused", contract)
	}
	owner, schema, version := contract, contract, contract
	owner.Owner, schema.Contract, version.Version = "other", strings.TrimSuffix(contract.Contract, "/v1")+"/v2", "2.0.0"
	for name, refused := range map[string]bool{
		"owner": index.HasNativeMember(owner, "field", "family"), "contract": index.HasNativeMember(schema, "field", "family"),
		"version": index.HasNativeMember(version, "field", "family"), "kind": index.HasNativeMember(contract, "method", "family"),
		"member": index.HasNativeMember(contract, "field", "register"),
	} {
		if refused {
			t.Errorf("another %s is a member", name)
		}
	}

	hostTree, _, _ := membershipTree(t)
	namespace := driver.Namespace{Owner: driver.DriverKind(contract.Owner), Key: driver.NamespaceID(contract.Owner)}
	if err := hostTree.Registry.Reserve(namespace, []driver.InstanceKey{page.key}); err != nil {
		t.Fatal(err)
	}
	instance, err := hostTree.Registry.Bind(namespace.Key, page.key, 1)
	if err != nil {
		t.Fatal(err)
	}
	lastCycle := driver.MemberSpec{Local: "last-cycle", Schema: "synthetic.cycle", Mode: "read", Scope: "instance"}
	if err := instance.ReadMember(instance.Root(), lastCycle, func(context.Context) ([]byte, error) {
		return []byte(`{}`), nil
	}); err != nil {
		t.Fatal(err)
	}
	index.bindHostTree(hostTree)
	if !index.HasNativeMember(schema, "field", string(lastCycle.Local)) {
		t.Fatal("an undeclared reply contract lost its live namespace member")
	}
	if index.HasNativeMember(contract, "field", string(lastCycle.Local)) {
		t.Errorf("%+v: last-cycle was admitted through the live namespace", contract)
	}
	if !index.HasNativeMember(contract, "field", "family") {
		t.Errorf("%+v: family is refused with a live namespace", contract)
	}
}

// TestDocumentedInstanceStatusMembersExist: every member that the operator page
// names for a child of the instance status is one that the pinned driver
// answers with, and the page promises no source-descriptor count.
func TestDocumentedInstanceStatusMembersExist(t *testing.T) {
	members := pinnedChildStatusMembers(t)
	raw, err := os.ReadFile("../../docs/architecture/managed-sidecar-composition.md")
	if err != nil {
		t.Fatal(err)
	}
	page := string(raw)
	_, rest, found := strings.Cut(page, "Each child of the instance status also reports")
	paragraph, _, ended := strings.Cut(rest, "A retained group keeps")
	if !found || !ended {
		t.Fatal("operator page is missing the child status paragraph")
	}
	named := regexp.MustCompile("`([a-z]+(?:_[a-z]+)+)`").FindAllStringSubmatch(paragraph, -1)
	if len(named) == 0 {
		t.Fatal("the child status paragraph names no member")
	}
	for _, name := range named {
		if !slices.Contains(members, name[1]) {
			t.Errorf("the page names %s; the driver answers with %v", name[1], members)
		}
	}
	if slices.Contains(members, "source_descriptors") {
		t.Fatal("the driver reports the source-descriptor count; document it")
	}
	flat := strings.Join(strings.Fields(page), " ")
	if !strings.Contains(flat, "The status does not report how many source descriptors the asset holds.") ||
		strings.Contains(flat, "source-descriptor counts so the growth toward a bound is visible") {
		t.Error("the page promises a source-descriptor count that no read returns")
	}
}

// pinnedChildStatusMembers returns the JSON names of a child in the answer of
// the driver method read-instance-status: the one record of the pinned driver
// that carries the state of an identity link.
func pinnedChildStatusMembers(t *testing.T) []string {
	t.Helper()
	pkg := reflect.TypeOf(gatewayDriverFactories()[1]).Elem().PkgPath()
	dir, err := exec.Command("go", "list", "-f", "{{.Dir}}", pkg).Output()
	if err != nil {
		t.Fatal(err)
	}
	files, err := filepath.Glob(filepath.Join(strings.TrimSpace(string(dir)), "*.go"))
	if err != nil {
		t.Fatal(err)
	}
	var records [][]string
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		ast.Inspect(file, func(node ast.Node) bool {
			record, ok := node.(*ast.StructType)
			if !ok {
				return true
			}
			var members []string
			for _, field := range record.Fields.List {
				if field.Tag == nil {
					continue
				}
				tag, err := strconv.Unquote(field.Tag.Value)
				if err != nil {
					t.Fatal(err)
				}
				member, _, _ := strings.Cut(reflect.StructTag(tag).Get("json"), ",")
				members = append(members, member)
			}
			if slices.Contains(members, "identity_link_state") {
				records = append(records, members)
			}
			return true
		})
	}
	if len(records) != 1 {
		t.Fatalf("the pinned driver declares %d child status records, want one: %v", len(records), records)
	}
	return records[0]
}
