package graphql

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-ebusgo/types"
	"github.com/Project-Helianthus/helianthus-ebusreg/registry"
	"github.com/Project-Helianthus/helianthus-ebusreg/schema"
)

func TestBuildSchema_ReflectsRegistry(t *testing.T) {
	canonical := registry.ProjectionPath{
		Plane: registry.ServicePlane,
		Segments: []registry.PathSegment{
			{Name: "devices"},
			{Name: "boiler"},
		},
	}
	canonicalB := registry.ProjectionPath{
		Plane: registry.ServicePlane,
		Segments: []registry.PathSegment{
			{Name: "devices"},
			{Name: "boiler"},
			{Name: "status"},
		},
	}
	path := registry.ProjectionPath{
		Plane: "Observability",
		Segments: []registry.PathSegment{
			{Name: "devices"},
			{Name: "boiler"},
		},
	}
	pathB := registry.ProjectionPath{
		Plane: "Observability",
		Segments: []registry.PathSegment{
			{Name: "devices"},
			{Name: "boiler"},
			{Name: "status"},
		},
	}
	node, err := registry.NewNode(path, canonical)
	if err != nil {
		t.Fatalf("NewNode error = %v", err)
	}
	nodeB, err := registry.NewNode(pathB, canonicalB)
	if err != nil {
		t.Fatalf("NewNodeB error = %v", err)
	}
	edge, err := registry.NewEdge("Observability", node.ID, nodeB.ID)
	if err != nil {
		t.Fatalf("NewEdge error = %v", err)
	}
	projection, err := registry.NewProjection("Observability", []registry.Node{node, nodeB}, []registry.Edge{edge})
	if err != nil {
		t.Fatalf("NewProjection error = %v", err)
	}

	entryA := mockEntry{
		info: registry.DeviceInfo{
			Address:         0x10,
			Manufacturer:    "vaillant",
			DeviceID:        "device-a",
			SoftwareVersion: "1.0",
			HardwareVersion: "7603",
		},
		addresses: []byte{0x10, 0x11},
		planes: []registry.Plane{
			mockPlane{
				name: "heating",
				methods: []registry.Method{
					mockMethod{
						name:     "get_status",
						readOnly: true,
						template: mockTemplate{primary: 0xB5, secondary: 0x04},
						response: schema.SchemaSelector{
							Default: schema.Schema{Fields: []schema.SchemaField{{Name: "base", Type: types.DATA1b{}}}},
							Conditions: []schema.SchemaCondition{
								{
									HasMinHW: true,
									MinHW:    7600,
									Schema:   schema.Schema{Fields: []schema.SchemaField{{Name: "hw", Type: types.WORD{}}}},
								},
							},
						},
					},
				},
			},
		},
		projections: []registry.Projection{projection},
	}

	entryB := mockEntry{
		info: registry.DeviceInfo{
			Address:         0x08,
			Manufacturer:    "vaillant",
			DeviceID:        "device-b",
			SoftwareVersion: "2.0",
			HardwareVersion: "7500",
		},
		planes: []registry.Plane{
			mockPlane{
				name: "dhw",
				methods: []registry.Method{
					mockMethod{
						name:     "get_parameters",
						readOnly: true,
						template: mockTemplate{primary: 0xB5, secondary: 0x09},
						response: schema.SchemaSelector{
							Default: schema.Schema{Fields: []schema.SchemaField{{Name: "base", Type: types.DATA1b{}}}},
						},
					},
				},
			},
		},
	}

	reg := mockRegistry{entries: []registry.DeviceEntry{entryA, entryB}}
	got, err := BuildSchema(reg)
	if err != nil {
		t.Fatalf("BuildSchema error = %v", err)
	}
	if len(got.Devices) != 2 {
		t.Fatalf("Devices = %d; want 2", len(got.Devices))
	}
	if got.Devices[0].Address != 0x10 {
		t.Fatalf("DeviceA address = 0x%02x; want 0x10", got.Devices[0].Address)
	}
	if len(got.Devices[0].Addresses) != 2 || got.Devices[0].Addresses[0] != 0x10 || got.Devices[0].Addresses[1] != 0x11 {
		t.Fatalf("DeviceA addresses = %v; want [16 17]", got.Devices[0].Addresses)
	}
	if len(got.Devices[1].Addresses) != 1 || got.Devices[1].Addresses[0] != 0x08 {
		t.Fatalf("DeviceB addresses = %v; want [8]", got.Devices[1].Addresses)
	}

	methodA := got.Devices[0].Planes[0].Methods[0]
	if methodA.Name != "get_status" || methodA.Primary != 0xB5 || methodA.Secondary != 0x04 {
		t.Fatalf("MethodA = %+v; want name=get_status primary=0xB5 secondary=0x04", methodA)
	}
	if len(methodA.Response.Fields) != 1 || methodA.Response.Fields[0].Name != "hw" || methodA.Response.Fields[0].Type != "WORD" {
		t.Fatalf("MethodA response = %+v; want field hw WORD", methodA.Response.Fields)
	}

	methodB := got.Devices[1].Planes[0].Methods[0]
	if methodB.Name != "get_parameters" || methodB.Primary != 0xB5 || methodB.Secondary != 0x09 {
		t.Fatalf("MethodB = %+v; want name=get_parameters primary=0xB5 secondary=0x09", methodB)
	}
	if len(methodB.Response.Fields) != 1 || methodB.Response.Fields[0].Name != "base" || methodB.Response.Fields[0].Type != "DATA1b" {
		t.Fatalf("MethodB response = %+v; want field base DATA1b", methodB.Response.Fields)
	}

	if len(got.Devices[0].Projections) != 1 {
		t.Fatalf("Projections = %d; want 1", len(got.Devices[0].Projections))
	}
	gotProjection := got.Devices[0].Projections[0]
	if gotProjection.Plane != "Observability" {
		t.Fatalf("projection plane = %s; want Observability", gotProjection.Plane)
	}
	if len(gotProjection.Nodes) != 2 {
		t.Fatalf("projection nodes = %d; want 2", len(gotProjection.Nodes))
	}
	nodeOut := gotProjection.Nodes[0]
	if nodeOut.ID != canonical.String() {
		t.Fatalf("projection node id = %s; want %s", nodeOut.ID, canonical.String())
	}
	if nodeOut.Path != path.String() {
		t.Fatalf("projection node path = %s; want %s", nodeOut.Path, path.String())
	}
	if nodeOut.CanonicalPath != canonical.String() {
		t.Fatalf("projection node canonical = %s; want %s", nodeOut.CanonicalPath, canonical.String())
	}
	if len(gotProjection.Edges) != 1 {
		t.Fatalf("projection edges = %d; want 1", len(gotProjection.Edges))
	}
	edgeOut := gotProjection.Edges[0]
	if edgeOut.ID == "" || edgeOut.From != canonical.String() || edgeOut.To != canonicalB.String() {
		t.Fatalf("projection edge = %+v; want from=%s to=%s", edgeOut, canonical.String(), canonicalB.String())
	}
}

func TestBuildSchema_ProjectionCanonicalIDs(t *testing.T) {
	canonicalRoot := registry.ProjectionPath{
		Plane: registry.ServicePlane,
		Segments: []registry.PathSegment{
			{Name: "devices"},
			{Name: "boiler"},
		},
	}
	canonicalChild := registry.ProjectionPath{
		Plane: registry.ServicePlane,
		Segments: []registry.PathSegment{
			{Name: "devices"},
			{Name: "boiler"},
			{Name: "status"},
		},
	}
	pathRoot := registry.ProjectionPath{
		Plane: "Observability",
		Segments: []registry.PathSegment{
			{Name: "devices"},
			{Name: "boiler"},
		},
	}
	pathChild := registry.ProjectionPath{
		Plane: "Observability",
		Segments: []registry.PathSegment{
			{Name: "devices"},
			{Name: "boiler"},
			{Name: "status"},
		},
	}
	root := registry.Node{
		ID:            registry.NodeID("obs-root"),
		Path:          pathRoot,
		CanonicalPath: canonicalRoot,
	}
	child := registry.Node{
		ID:            registry.NodeID("obs-child"),
		Path:          pathChild,
		CanonicalPath: canonicalChild,
	}
	edge := registry.Edge{
		ID:   registry.EdgeID("edge-custom"),
		From: root.ID,
		To:   child.ID,
	}
	projection, err := registry.NewProjection("Observability", []registry.Node{root, child}, []registry.Edge{edge})
	if err != nil {
		t.Fatalf("NewProjection error = %v", err)
	}

	entry := mockEntry{
		info: registry.DeviceInfo{
			Address:         0x10,
			Manufacturer:    "vaillant",
			DeviceID:        "device-a",
			SoftwareVersion: "1.0",
			HardwareVersion: "7603",
		},
		projections: []registry.Projection{projection},
	}

	reg := mockRegistry{entries: []registry.DeviceEntry{entry}}
	got, err := BuildSchema(reg)
	if err != nil {
		t.Fatalf("BuildSchema error = %v", err)
	}
	if len(got.Devices) != 1 || len(got.Devices[0].Projections) != 1 {
		t.Fatalf("Projections = %d; want 1", len(got.Devices[0].Projections))
	}
	gotProjection := got.Devices[0].Projections[0]
	if gotProjection.Nodes[0].ID != canonicalRoot.String() || gotProjection.Nodes[0].CanonicalPath != canonicalRoot.String() {
		t.Fatalf("Root node = %+v; want id=%s canonical=%s", gotProjection.Nodes[0], canonicalRoot.String(), canonicalRoot.String())
	}
	if gotProjection.Nodes[1].ID != canonicalChild.String() || gotProjection.Nodes[1].CanonicalPath != canonicalChild.String() {
		t.Fatalf("Child node = %+v; want id=%s canonical=%s", gotProjection.Nodes[1], canonicalChild.String(), canonicalChild.String())
	}
	expectedEdgeID, err := registry.StableEdgeID("Observability", registry.NodeID(canonicalRoot.String()), registry.NodeID(canonicalChild.String()))
	if err != nil {
		t.Fatalf("StableEdgeID error = %v", err)
	}
	if gotProjection.Edges[0].ID != string(expectedEdgeID) || gotProjection.Edges[0].From != canonicalRoot.String() || gotProjection.Edges[0].To != canonicalChild.String() {
		t.Fatalf("Edge = %+v; want id=%s from=%s to=%s", gotProjection.Edges[0], expectedEdgeID, canonicalRoot.String(), canonicalChild.String())
	}
}

func TestBuilder_RebuildsOnChange(t *testing.T) {
	entryA := mockEntry{
		info: registry.DeviceInfo{
			Address:         0x10,
			Manufacturer:    "vaillant",
			HardwareVersion: "7603",
		},
		planes: []registry.Plane{
			mockPlane{
				name: "heating",
				methods: []registry.Method{
					mockMethod{
						name:     "get_status",
						readOnly: true,
						template: mockTemplate{primary: 0xB5, secondary: 0x04},
						response: schema.SchemaSelector{
							Default: schema.Schema{Fields: []schema.SchemaField{{Name: "status", Type: types.DATA1b{}}}},
						},
					},
				},
			},
		},
	}

	entryB := mockEntry{
		info: registry.DeviceInfo{
			Address:         0x08,
			Manufacturer:    "vaillant",
			HardwareVersion: "7500",
		},
		planes: []registry.Plane{
			mockPlane{
				name: "dhw",
				methods: []registry.Method{
					mockMethod{
						name:     "get_parameters",
						readOnly: true,
						template: mockTemplate{primary: 0xB5, secondary: 0x09},
						response: schema.SchemaSelector{
							Default: schema.Schema{Fields: []schema.SchemaField{{Name: "base", Type: types.DATA1b{}}}},
						},
					},
				},
			},
		},
	}

	reg := &mutableRegistry{entries: []registry.DeviceEntry{entryA}}
	changes := make(chan struct{}, 1)

	builder := NewBuilder(reg, changes)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := builder.Start(ctx); err != nil {
		t.Fatalf("Start error = %v", err)
	}

	rev := builder.Revision()
	if len(builder.Schema().Devices) != 1 {
		t.Fatalf("Devices = %d; want 1", len(builder.Schema().Devices))
	}

	reg.SetEntries([]registry.DeviceEntry{entryA, entryB})
	changes <- struct{}{}

	waitForRevision(t, builder, rev)

	if len(builder.Schema().Devices) != 2 {
		t.Fatalf("Devices = %d; want 2", len(builder.Schema().Devices))
	}
}

func TestBuilder_StopsOnClosedChannel(t *testing.T) {
	reg := mockRegistry{}
	changes := make(chan struct{})

	builder := NewBuilder(reg, changes)
	close(changes)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan struct{})
	go func() {
		builder.watchChanges(ctx)
		close(done)
	}()

	select {
	case <-done:
		return
	case <-time.After(200 * time.Millisecond):
		cancel()
		select {
		case <-done:
		case <-time.After(200 * time.Millisecond):
		}
		t.Fatalf("watchChanges did not exit after changes closed")
	}
}

func TestBuilder_FreshSchemaRebuildsWithoutChangeChannel(t *testing.T) {
	entry := mockEntry{
		info: registry.DeviceInfo{
			Address:         0x10,
			Manufacturer:    "vaillant",
			DeviceID:        "device-a",
			HardwareVersion: "7603",
		},
		planes: []registry.Plane{
			mockPlane{name: "heating"},
		},
	}

	reg := &mutableRegistry{}
	builder := NewBuilder(reg, nil)
	if err := builder.Start(context.Background()); err != nil {
		t.Fatalf("Start error = %v", err)
	}

	if len(builder.Schema().Devices) != 0 {
		t.Fatalf("Schema devices = %d; want 0", len(builder.Schema().Devices))
	}

	reg.SetEntries([]registry.DeviceEntry{entry})

	fresh := builder.FreshSchema()
	if len(fresh.Devices) != 1 {
		t.Fatalf("FreshSchema devices = %d; want 1", len(fresh.Devices))
	}
	if fresh.Devices[0].Address != 0x10 {
		t.Fatalf("FreshSchema address = 0x%02x; want 0x10", fresh.Devices[0].Address)
	}
}

func waitForRevision(t *testing.T, builder *Builder, last uint64) {
	t.Helper()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if builder.Revision() > last {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("revision did not advance from %d", last)
}

type mockRegistry struct {
	entries []registry.DeviceEntry
}

func (reg mockRegistry) Iterate(fn func(registry.DeviceEntry) bool) {
	for _, entry := range reg.entries {
		if !fn(entry) {
			return
		}
	}
}

// IterateSnapshots — P9.x. Synthesizes a DeviceEntrySnapshot from each
// stored DeviceEntry so the test fixture continues to drive
// BuildSchema after the migration to snapshot-based iteration.
func (reg mockRegistry) IterateSnapshots(fn func(registry.DeviceEntrySnapshot) bool) {
	for _, entry := range reg.entries {
		if !fn(snapshotFromTestEntry(entry)) {
			return
		}
	}
}

type emptyRegistry struct{}

func (emptyRegistry) Iterate(func(registry.DeviceEntry) bool) {}

// IterateSnapshots implements graphql.Registry (P9.x).
func (emptyRegistry) IterateSnapshots(func(registry.DeviceEntrySnapshot) bool) {}

type mutableRegistry struct {
	mu      sync.RWMutex
	entries []registry.DeviceEntry
}

func (reg *mutableRegistry) Iterate(fn func(registry.DeviceEntry) bool) {
	reg.mu.RLock()
	entries := append([]registry.DeviceEntry(nil), reg.entries...)
	reg.mu.RUnlock()
	for _, entry := range entries {
		if !fn(entry) {
			return
		}
	}
}

// IterateSnapshots — P9.x companion of Iterate (see mockRegistry).
func (reg *mutableRegistry) IterateSnapshots(fn func(registry.DeviceEntrySnapshot) bool) {
	reg.mu.RLock()
	entries := append([]registry.DeviceEntry(nil), reg.entries...)
	reg.mu.RUnlock()
	for _, entry := range entries {
		if !fn(snapshotFromTestEntry(entry)) {
			return
		}
	}
}

// snapshotFromTestEntry converts a test fixture's DeviceEntry into a
// DeviceEntrySnapshot. Production builds snapshots inside the
// registry under RLock; tests don't need that lock discipline since
// fixtures are single-threaded. Method/Plane/Projection slices are
// passed through (they are immutable after fixture construction).
//
// CONTRACT FOR FUTURE TESTS (angry-tester P9.x LOW finding 2026-05-10):
// callers MUST treat snap.Planes / snap.Projections / their nested
// slices as READ-ONLY. The production snapshot path uses
// snapshotPlaneFromLocked to return a fresh Methods() slice on each
// call; this test helper passes the live fixture's slice through, so
// mutating the returned slice would corrupt the fixture and leak
// across iterations. If you need a mutation-isolated snapshot for a
// new test, switch the fixture to a real DeviceRegistry and call
// reg.LookupEntrySnapshot, which uses the production wrapper.
func snapshotFromTestEntry(entry registry.DeviceEntry) registry.DeviceEntrySnapshot {
	if entry == nil {
		return registry.DeviceEntrySnapshot{}
	}
	return registry.DeviceEntrySnapshot{
		PrimaryAddress:  entry.PrimaryDisplayAddress(),
		Addresses:       entry.Addresses(),
		Manufacturer:    entry.Manufacturer(),
		DeviceID:        entry.DeviceID(),
		SerialNumber:    entry.SerialNumber(),
		MacAddress:      entry.MacAddress(),
		SoftwareVersion: entry.SoftwareVersion(),
		HardwareVersion: entry.HardwareVersion(),
		Planes:          entry.Planes(),
		Projections:     entry.Projections(),
	}
}

func (reg *mutableRegistry) SetEntries(entries []registry.DeviceEntry) {
	reg.mu.Lock()
	reg.entries = entries
	reg.mu.Unlock()
}

type mockEntry struct {
	info        registry.DeviceInfo
	addresses   []byte
	planes      []registry.Plane
	projections []registry.Projection
}

func (entry mockEntry) Address() byte {
	return entry.info.Address
}

func (entry mockEntry) PrimaryDisplayAddress() byte {
	return entry.info.Address
}

func (entry mockEntry) AddressByRole(registry.SlotRole) (byte, bool) {
	return entry.info.Address, true
}

func (entry mockEntry) Addresses() []byte {
	if len(entry.addresses) == 0 {
		return []byte{entry.info.Address}
	}
	out := make([]byte, len(entry.addresses))
	copy(out, entry.addresses)
	return out
}

func (entry mockEntry) Manufacturer() string {
	return entry.info.Manufacturer
}

func (entry mockEntry) DeviceID() string {
	return entry.info.DeviceID
}

func (entry mockEntry) SerialNumber() string {
	return entry.info.SerialNumber
}

func (entry mockEntry) MacAddress() string {
	return entry.info.MacAddress
}

func (entry mockEntry) SoftwareVersion() string {
	return entry.info.SoftwareVersion
}

func (entry mockEntry) HardwareVersion() string {
	return entry.info.HardwareVersion
}

func (entry mockEntry) Planes() []registry.Plane {
	return entry.planes
}

func (entry mockEntry) Projections() []registry.Projection {
	return entry.projections
}

type mockPlane struct {
	name    string
	methods []registry.Method
}

func (plane mockPlane) Name() string {
	return plane.name
}

func (plane mockPlane) Methods() []registry.Method {
	return plane.methods
}

type mockMethod struct {
	name     string
	readOnly bool
	template registry.FrameTemplate
	response schema.SchemaSelector
}

func (method mockMethod) Name() string {
	return method.name
}

func (method mockMethod) ReadOnly() bool {
	return method.readOnly
}

func (method mockMethod) Template() registry.FrameTemplate {
	return method.template
}

func (method mockMethod) ResponseSchema() schema.SchemaSelector {
	return method.response
}

type mockTemplate struct {
	primary   byte
	secondary byte
}

func (template mockTemplate) Primary() byte {
	return template.primary
}

func (template mockTemplate) Secondary() byte {
	return template.secondary
}
