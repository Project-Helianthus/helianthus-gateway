package main

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	rootpkg "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-gateway/portal/catalogv1"
	"github.com/Project-Helianthus/helianthus-gateway/portal/contributionv1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/host"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/graph"
)

// TestServedPortalOfConfiguredEnergyPeers follows the actual registered peer
// driver's publications from the isolated peers to the served Portal.
func TestServedPortalOfConfiguredEnergyPeers(t *testing.T) {
	clock := &haClock{start: time.Now()}
	var age time.Duration
	now := func() time.Time { return clock.Now().Add(age) }
	eastWatts, westWatts, replacementWatts := [2]int{3711, 4857}, [2]int{6217, 7441}, [2]int{3923, 5147}
	served, first, second := startPortalEnergyPeers(t, clock, now, eastWatts, westWatts, replacementWatts)

	firstLink := watchPortalPeerMeasurement(first.ctx, first.wire, 0)
	secondLink := watchPortalPeerMeasurement(second.ctx, second.wire, 0)
	began := time.Now()
	pairPeerTestPartner(t, first.ctx, first.host.site, first.wire.ski)
	east := acceptPortalPeerMeasurement(t, first.ctx, firstLink)
	first.acquisition(false, eastWatts, began)
	second.pair()
	west := acceptPortalPeerMeasurement(t, second.ctx, secondLink)
	second.acquisition(false, westWatts, began)

	power := func(ref life.Ref, ids [2]semreg.ResourceID, values [2]int, since time.Time) []portalPeerReading {
		readings := make([]portalPeerReading, len(ids))
		for i, id := range ids {
			readings[i] = portalPeerReading{ref, string(ref.Instance), id, "evse", "evse.ac.total_active_power", strconv.Itoa(values[i]), "unit.watt", since}
		}
		return readings
	}
	eastPhases, westPhases, replacementPhases := [2]int{3, 1}, [2]int{2, 3}, [2]int{1, 2}
	// Both peers publish at the held host instant. The reads and client render
	// can take longer than the driver's freshness window under the race detector.
	clock.hold(true)
	at := clock.Now()
	east.notify(t, eastWatts, eastPhases)
	west.notify(t, westWatts, westPhases)
	eastIDs := first.acquisition(false, eastWatts, at)
	westIDs := second.acquisition(false, westWatts, at)
	eastConnectors := portalPeerPhaseReadings(first, eastPhases, at)
	westConnectors := portalPeerPhaseReadings(second, westPhases, at)
	sibling := append(power(second.ref, westIDs, westWatts, at), westConnectors...)
	initial := append(power(first.ref, eastIDs, eastWatts, at), eastConnectors...)
	initial = append(initial, sibling...)
	before := requirePortalPeerReadings(t, served, now, initial, false)

	first.lifecycle(life.MethodStop)
	first.waitState(life.ObservedStopped)
	m06Wait(t, func() bool { return len(served.contributions.snapshot().Accepted) == 1 })
	afterStop := requirePortalPeerReadings(t, served, now, sibling, false)
	for id, source := range afterStop {
		if source != before[id] {
			t.Errorf("%s took a withdrawn peer's source: %+v -> %+v", id, before[id], source)
		}
	}
	clock.hold(false)
	restart := time.Now()
	replacementLink := watchPortalPeerMeasurement(first.ctx, first.wire, 1)
	first.lifecycle(life.MethodStart)
	first.waitState(life.ObservedRunning)
	replacement := acceptPortalPeerMeasurement(t, first.ctx, replacementLink)
	first.acquisition(false, replacementWatts, restart)
	clock.hold(true)
	at = clock.Now()
	replacement.notify(t, replacementWatts, replacementPhases)
	west.notify(t, westWatts, westPhases)
	if successor := first.acquisition(false, replacementWatts, at); successor != eastIDs {
		t.Fatalf("replacement changed the charging point identities: %v -> %v", eastIDs, successor)
	}
	if survivor := second.acquisition(false, westWatts, at); survivor != westIDs {
		t.Fatalf("replacing the other peer changed the surviving charging point identities: %v -> %v", westIDs, survivor)
	}
	m06Wait(t, func() bool { return len(served.contributions.snapshot().Accepted) == 2 })
	replaced := append(power(first.ref, eastIDs, replacementWatts, at), portalPeerPhaseReadings(first, replacementPhases, at)...)
	replaced = append(replaced, power(second.ref, westIDs, westWatts, at)...)
	replaced = append(replaced, portalPeerPhaseReadings(second, westPhases, at)...)
	afterStart := requirePortalPeerReadings(t, served, now, replaced, false)
	// Each read already checks the selected generation against the running
	// instance in its own epoch. A new epoch can start at the same generation.
	for i, reading := range replaced {
		id := reading.resource
		if id != initial[i].resource {
			t.Fatalf("replacement changed resource identity: %s -> %s", initial[i].resource, id)
		}
		if reading.ref == first.ref && afterStart[id].epoch == before[id].epoch {
			t.Errorf("%s retained predecessor source: %+v -> %+v", id, before[id], afterStart[id])
		}
		if reading.ref == second.ref && afterStart[id] != before[id] {
			t.Errorf("restarting the other peer changed %s: %+v -> %+v", id, before[id], afterStart[id])
		}
	}
	age = time.Minute
	if expired := requirePortalPeerReadings(t, served, now, replaced, true); !reflect.DeepEqual(expired, afterStart) {
		t.Fatalf("expiry changed the resources' sources: %+v -> %+v", afterStart, expired)
	}
}

func startPortalEnergyPeers(t *testing.T, clock *haClock, now func() time.Time, eastWatts, westWatts, replacementWatts [2]int) (*portalResourceHost, *composedEnergyPeer, *composedEnergyPeer) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	t.Cleanup(cancel)
	var fixture energyPeerFixture
	raw, err := os.ReadFile("testdata/offline_acceptance/energy_peer.json")
	energyPeerRequire(t, err)
	energyPeerRequire(t, json.Unmarshal(raw, &fixture))
	addPortalPeerVehicles(&fixture)
	east := startEnergyPeerWire(t, &fixture, "synthetic-energy-peer", eastWatts, replacementWatts)
	west := startEnergyPeerWire(t, &fixture, "synthetic-sibling", westWatts, westWatts)
	usePeerFlags(t, energyPeerOptions(t, east)...)
	second := life.Ref{Driver: peerRef.Driver, Instance: "synthetic-sibling"}
	cfg, flags := parseGatewayFlagSet(t, energyPeerDeclaration(t, energyPeerOptions(t, west), second))
	old := flag.CommandLine
	flag.CommandLine = flags
	t.Cleanup(func() { flag.CommandLine = old })

	sidecars := prepareManagedSidecars(ctx, cfg, newTestSemanticHub(t), rctlGUID, nil)
	factories := gatewayDriverFactories()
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
		energyPeerRequire(t, opened.Close(closeCtx))
	})
	energyPeerRequire(t, opened.Start(ctx))
	energyPeerRequire(t, site.WaitInitial(ctx))
	served := servePortalPeerResources(t, opened, 2, now, factories...)
	first := &composedEnergyPeer{t: t, ctx: ctx, host: opened, ref: peerRef, wire: east, surface: served.surface}
	sibling := &composedEnergyPeer{t: t, ctx: ctx, host: opened, ref: second, wire: west, surface: served.surface}
	first.waitState(life.ObservedRunning)
	sibling.waitState(life.ObservedRunning)
	return served, first, sibling
}

// Extend the wire fixture with an EV attached to each charging point and the
// electrical connection server responsible for reporting its phase count.
func addPortalPeerVehicles(fixture *energyPeerFixture) {
	const firstVehicle = `{"device":%[1]q},{"entity":[1,1]}`
	const secondVehicle = `{"device":%[1]q},{"entity":[2,1]}`
	const functions = `[[{"function":"electricalConnectionDescriptionListData"},{"possibleOperations":[{"read":[]}]}]]`
	vehicle := func(address string) string {
		return fmt.Sprintf(fixture.DiscoveryEntity, address, "EV")
	}
	feature := func(address string) string {
		return fmt.Sprintf(fixture.DiscoveryFeature, address, 1, "ElectricalConnection", "server", functions)
	}
	fixture.Discovery = strings.Replace(fixture.Discovery, `"entityInformation":[%s,%s,%s]`,
		`"entityInformation":[%s,%s,%s,`+vehicle(firstVehicle)+`,`+vehicle(secondVehicle)+`]`, 1)
	fixture.Discovery = strings.Replace(fixture.Discovery, `"featureInformation":[%s,%s,%s]`,
		`"featureInformation":[%[5]s,%[6]s,%[7]s,`+feature(firstVehicle)+`,`+feature(secondVehicle)+`]`, 1)
	fixture.UseCaseEntry += `,[{"address":[{"device":%[1]q},{"entity":[%[2]d,1]}]},{"actor":"EV"},` +
		`{"useCaseSupport":[[{"useCaseName":"measurementOfElectricityDuringEvCharging"},{"useCaseVersion":"1.0.1"},` +
		`{"useCaseAvailable":true},{"scenarioSupport":[1]},{"useCaseDocumentSubRevision":"release"}]]}]`
}

// Hold the first measurement reply to obtain the addresses for notifications
// from the request on the wire, as in the offline Home Assistant peer test.
func watchPortalPeerMeasurement(ctx context.Context, wire *energyPeerWire, connection int) <-chan *energyPeerLink {
	connected := make(chan *energyPeerLink, 1)
	go func() {
		tick := time.NewTicker(time.Millisecond)
		defer tick.Stop()
		for {
			if link := wire.link(connection); link != nil {
				link.hold.Store(true)
				connected <- link
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
		}
	}()
	return connected
}

type portalPeerMeasurement struct {
	link    *energyPeerLink
	reply   string
	counter int
}

func acceptPortalPeerMeasurement(t *testing.T, ctx context.Context, connected <-chan *energyPeerLink) *portalPeerMeasurement {
	t.Helper()
	select {
	case link := <-connected:
		select {
		case reply := <-link.held:
			haPeerSend(t, link, reply)
			return &portalPeerMeasurement{link: link, reply: reply, counter: 1000}
		case <-ctx.Done():
			t.Fatalf("the peer received no measurement read: %v", ctx.Err())
		}
	case <-ctx.Done():
		t.Fatalf("the peer received no connection: %v", ctx.Err())
	}
	return nil
}

func (m *portalPeerMeasurement) notify(t *testing.T, watts, phases [2]int) {
	t.Helper()
	for i, count := range phases {
		m.counter++
		haPeerSend(t, m.link, portalPeerPhaseNotification(t, m.reply, m.counter, i+1, count))
	}
	for i, value := range watts {
		m.counter++
		haPeerSend(t, m.link, haNotification(t, m.reply, m.counter, i+1, watts[0], value))
	}
}

func portalPeerPhaseNotification(t *testing.T, reply string, counter, station, phases int) string {
	t.Helper()
	type fields = []map[string]json.RawMessage
	var message struct{ Data fields }
	var packet struct{ Datagram fields }
	var header, source, destination fields
	energyPeerRequire(t, json.Unmarshal([]byte(reply), &message))
	energyPeerRequire(t, json.Unmarshal(energyPeerField(message.Data, "payload"), &packet))
	energyPeerRequire(t, json.Unmarshal(energyPeerField(packet.Datagram, "header"), &header))
	energyPeerRequire(t, json.Unmarshal(energyPeerField(header, "addressSource"), &source))
	energyPeerRequire(t, json.Unmarshal(energyPeerField(header, "addressDestination"), &destination))
	var measurementClient int
	energyPeerRequire(t, json.Unmarshal(energyPeerField(destination, "feature"), &measurementClient))
	// The hosted CEM registers its ElectricalConnection client immediately
	// before Measurement. Take its device and entity from the held reply.
	const frame = `{"data":[{"header":[{"protocolId":"ee1.0"}]},{"payload":{"datagram":[` +
		`{"header":[{"specificationVersion":"1.3.0"},{"addressSource":[{"device":%s},{"entity":[%d,1]},{"feature":1}]},` +
		`{"addressDestination":[{"device":%s},{"entity":%s},{"feature":%d}]},{"msgCounter":%d},{"cmdClassifier":"notify"}]},` +
		`{"payload":[{"cmd":[[{"electricalConnectionDescriptionListData":[{"electricalConnectionDescriptionData":[` +
		`[{"electricalConnectionId":1},{"powerSupplyType":"ac"},{"acConnectedPhases":%d}]]}]}]]}]}]}}]}`
	return fmt.Sprintf(frame, energyPeerField(source, "device"), station, energyPeerField(destination, "device"),
		energyPeerField(destination, "entity"), measurementClient-1, counter, phases)
}

func portalPeerPhaseReadings(peer *composedEnergyPeer, phases [2]int, since time.Time) []portalPeerReading {
	peer.t.Helper()
	readings := make([]portalPeerReading, len(phases))
	peerInboundWait(peer.t, 20*time.Second, "connector observations from the configured peer", func() bool {
		snapshot := peer.read(false).Snapshot
		if snapshot == nil {
			return false
		}
		for i, count := range phases {
			slot := fmt.Sprintf(peer.wire.fixture.ResourceSlot, peer.wire.name, i+1) + "/connector"
			resource := slices.IndexFunc(snapshot.Resources, func(resource semreg.Resource) bool {
				return resource.Kind == "resource.connector" && resource.State == semreg.ResourceCurrent &&
					resource.Anchor.Slot != nil && *resource.Anchor.Slot == slot
			})
			if resource < 0 {
				return false
			}
			id := snapshot.Resources[resource].ResourceID
			reading := portalPeerReading{peer.ref, string(peer.ref.Instance), id, "connector", "evse.ac.connected_phases", strconv.Itoa(count), "unit.one", since}
			if !slices.ContainsFunc(snapshot.Facts, func(fact semreg.FactEnvelope) bool {
				return fact.Key.FactID == reading.fact && len(fact.Key.Dimensions) == 1 &&
					fact.Key.Dimensions[0].Value.Text != nil && *fact.Key.Dimensions[0].Value.Text == string(id) &&
					slices.ContainsFunc(fact.Candidates, func(candidate semreg.FactCandidate) bool {
						received, err := strconv.ParseInt(string(candidate.Times.ReceivedAt.UnixNanoseconds), 10, 64)
						return err == nil && received >= since.UnixNano()
					})
			}) {
				return false
			}
			readings[i] = reading
		}
		return true
	})
	return readings
}

func TestPortalPeerConnectorRowsWithoutStationRelations(t *testing.T) {
	var age time.Duration
	now := func() time.Time { return time.Now().Add(age) }
	served, east, west := openPortalPeerPageCollision(t, false, now)
	readings := append(east, west...)
	fresh := requirePortalPeerReadings(t, served, now, readings, false)
	age = 3 * time.Hour
	if expired := requirePortalPeerReadings(t, served, now, readings, true); !reflect.DeepEqual(expired, fresh) {
		t.Fatalf("expiry changed the connector sources: %+v -> %+v", fresh, expired)
	}
}

// Naming the report lens explicitly requires root membership, even when that
// same lens can be entered directly at a published resource.
func TestPortalPeerNamedLensRequiresRootMembership(t *testing.T) {
	served, east, west := openPortalPeerPageCollision(t, true, time.Now)
	want := append(east, west...)
	catalog := portalReadServedFixture(t, served.catalog)
	requirePeerPageDescriptors(t, catalog, want)
	if len(catalog.Resources) != 0 {
		t.Fatalf("named lens admitted rows outside its root walk: %v", catalog.Resources)
	}
	omissions := served.omissions()
	for _, expected := range want {
		if !slices.Contains(omissions, expected.contributor+" "+string(expected.resource)+" "+portalDropOutsideLens) {
			t.Errorf("%s missing its named-lens refusal: %v", expected.resource, omissions)
		}
	}
}

type portalPeerReading struct {
	ref         life.Ref
	contributor string
	resource    semreg.ResourceID
	kind        string
	fact        semreg.DefinitionID
	value       string
	unit        semreg.DefinitionID
	since       time.Time
}

type portalPeerSource struct {
	asset, binding, epoch string
	generation            uint64
}

func portalPeerConnector(contributor string, ref life.Ref, site string, slot int, phases string) portalPeerReading {
	return portalPeerReading{ref, contributor, portalPeerResource("connector", site, slot), "connector", "evse.ac.connected_phases", phases, "unit.one", time.Time{}}
}

func portalPeerResource(kind, site string, slot int) semreg.ResourceID {
	return semreg.ResourceID(fmt.Sprintf("resource:%s:%s:%d", kind, site, slot))
}

// requirePortalPeerReadings compares the catalog declarations and their row
// reports with the public lens at the catalog's own cut, then renders those
// responses with the served client.
func requirePortalPeerReadings(t *testing.T, served *portalResourceHost, now func() time.Time, want []portalPeerReading, expired bool) map[semreg.ResourceID]portalPeerSource {
	t.Helper()
	body := portalMuxPost(t, served.catalog, "/graphql/portal/v1", portalCatalogRequest)
	catalog := portalDecodeCatalog(t, body)
	requirePeerPageDescriptors(t, catalog, want)
	if len(catalog.Resources) != len(want) {
		capture, err := gatewayServedPortalCapture(t.Context(), served.host.site.Tree(), served.contributions, now)
		var absent []string
		for _, expected := range want {
			for _, omission := range capture.Omissions {
				if omission.ResourceID == string(expected.resource) && omission.DriverID == expected.contributor {
					absent = append(absent, omission.ResourceID+"="+omission.Reason)
				}
			}
		}
		t.Fatalf("served %d resources, want %d; selected omissions %v (%v)", len(catalog.Resources), len(want), absent, err)
	}
	cutID := catalog.Resources[0].Source.Revision
	type card struct {
		Resource  string
		Reading   string
		Candidate string
		Quantity  *semreg.Quantity
		Lens      json.RawMessage
		Expired   bool
	}
	var cards []card
	sources := map[semreg.ResourceID]portalPeerSource{}
	for _, expected := range want {
		i := slices.IndexFunc(catalog.Resources, func(row catalogv1.Resource) bool { return row.ID == string(expected.resource) })
		if i < 0 {
			t.Fatalf("catalog lacks %s", expected.resource)
		}
		row := catalog.Resources[i]
		status, err := served.host.site.Snapshot(expected.ref)
		energyPeerRequire(t, err)
		source := row.Source
		pack := semreg.PackRef{ID: "helianthus.pack.evse", Version: "1.0.0"}
		serviceRef := semreg.DefinitionRef{Pack: pack, ID: semreg.DefinitionID("evse.service." + expected.kind), Version: pack.Version}
		capabilityRef := semreg.DefinitionRef{Pack: pack, ID: semreg.DefinitionID("evse.capability.read." + expected.kind), Version: pack.Version}
		if row.State != "CURRENT" || row.Domain != string(pack.ID) || source.AssetID != string(served.host.declarations.assets.of(expected.ref)) ||
			source.SourceEpoch != string(status.Epoch) || source.DriverGeneration != uint64(status.Generation) ||
			row.ContributionDriverID != expected.contributor || source.BindingID == "" || source.Revision != cutID ||
			row.ServiceID != string(serviceRef.ID) || row.CapabilityID != string(capabilityRef.ID) {
			t.Fatalf("%s metadata: source %s/%s/%s/%d, contributor %s, path %s/%s, lifecycle %+v", row.ID,
				source.AssetID, source.BindingID, source.SourceEpoch, source.DriverGeneration,
				row.ContributionDriverID, row.ServiceID, row.CapabilityID, status)
		}
		member := graph.CutMember{AssetID: semreg.AssetID(source.AssetID), SnapshotID: semreg.SnapshotID(source.SnapshotID)}
		snapshot, report := portalRowRecords(t, row)
		generation := strconv.FormatUint(source.DriverGeneration, 10)
		binding := slices.IndexFunc(snapshot.Bindings, func(binding semreg.NativeBinding) bool {
			return string(binding.BindingID) == source.BindingID && binding.AssetID == member.AssetID &&
				string(binding.SourceEpochID) == source.SourceEpoch && string(binding.DriverGeneration) == generation && binding.State == semreg.BindingCurrent
		})
		if binding < 0 {
			t.Fatalf("%s has no current native binding for its selected source", row.ID)
		}
		if report.Manifest.Lens == nil || *report.Manifest.Lens != "lens.energy_flow" || report.SnapshotID != member.SnapshotID ||
			snapshot.SnapshotID != member.SnapshotID || snapshot.AssetID != member.AssetID || report.Revisions != snapshot.Revisions {
			t.Fatalf("%s report does not name its lens and snapshot", row.ID)
		}
		entry := graph.EntryPoint{Kind: graph.EntryResource, Resource: expected.resource}
		raw, lens := portalPeerGraphRead(t, served, entry, *report.Manifest.Lens, cutID)
		if len(lens.Relations) != 0 || len(lens.Resources) != 1 || lens.Resources[0].Depth != 0 {
			t.Fatalf("%s reached resources outside its isolated entry: %v, %v", row.ID, lens.Resources, lens.Relations)
		}
		if !slices.Contains(lens.Cut.Members, member) || !slices.ContainsFunc(lens.Resources, func(held graph.LensResource) bool {
			return held.AssetID == member.AssetID && held.Resource.ResourceID == expected.resource && string(held.Resource.Kind) == "resource."+expected.kind
		}) {
			t.Fatalf("%s is outside its lens or cut", row.ID)
		}
		if !slices.ContainsFunc(lens.Services, func(service semreg.ServiceInstance) bool {
			return service.Resource != nil && *service.Resource == expected.resource && service.AssetID == member.AssetID &&
				service.Definition == serviceRef && string(service.BindingID) == source.BindingID &&
				string(service.SourceEpochID) == source.SourceEpoch && string(service.DriverGeneration) == generation &&
				service.Availability == semreg.AvailabilityAvailable && service.Qualification == semreg.QualificationQualified &&
				slices.ContainsFunc(lens.Capabilities, func(capability semreg.CapabilityInstance) bool {
					return capability.ServiceInstance == service.InstanceID && capability.Definition == capabilityRef &&
						capability.AssetID == service.AssetID && capability.BindingID == service.BindingID &&
						capability.SourceEpochID == service.SourceEpochID && capability.DriverGeneration == service.DriverGeneration &&
						capability.Availability == semreg.AvailabilityAvailable && capability.Qualification == semreg.QualificationQualified
				})
		}) {
			t.Fatalf("%s lacks its graph-authorized read capability", row.ID)
		}
		sources[expected.resource] = portalPeerSource{source.AssetID, source.BindingID, source.SourceEpoch, source.DriverGeneration}
		candidates := served.rowFacts(row, expected.fact)
		if expected.value == "" {
			if len(candidates) != 0 || slices.ContainsFunc(lens.Facts, func(fact graph.LensFact) bool {
				return fact.AssetID == member.AssetID && fact.Subject == expected.resource && fact.Key.FactID == expected.fact
			}) {
				t.Fatalf("%s acquired a reading while its value was absent", row.ID)
			}
			cards = append(cards, card{Resource: row.ID, Reading: "Connected phases: unknown", Lens: raw})
			continue
		}
		value, unit := portalQuantity(t, candidates)
		candidate := candidates[0]
		cited := false
		for _, disposition := range report.Dispositions {
			if slices.ContainsFunc(disposition.SourceKeys, func(key semreg.FactKey) bool { return reflect.DeepEqual(key, candidate.Key) }) {
				cited = slices.Equal(disposition.Resources, []semreg.ResourceID{expected.resource})
				break
			}
		}
		if value != expected.value || unit != expected.unit || candidate.BindingID == nil || string(*candidate.BindingID) != source.BindingID ||
			candidate.SourceEpochID == nil || string(*candidate.SourceEpochID) != source.SourceEpoch ||
			candidate.DriverGeneration == nil || string(*candidate.DriverGeneration) != generation ||
			candidate.Origin.Kind != semreg.OriginNativeObservation || candidate.Origin.SourceID == nil ||
			*candidate.Origin.SourceID != snapshot.Bindings[binding].SourceID || len(candidate.Evidence) == 0 || !cited ||
			!slices.ContainsFunc(lens.Facts, func(fact graph.LensFact) bool {
				return fact.AssetID == member.AssetID && fact.Subject == expected.resource && reflect.DeepEqual(fact.Key, candidate.Key) &&
					slices.ContainsFunc(fact.Candidates, func(held semreg.FactCandidate) bool { return reflect.DeepEqual(held, candidate) })
			}) {
			t.Fatalf("%s: wrong reading or evidence, got %s %s (%s), want %s %s", row.ID, value, unit, candidate.CandidateID, expected.value, expected.unit)
		}
		quantity := candidate.Value.Quantity
		var evaluation semreg.EvaluationView
		energyPeerRequire(t, json.Unmarshal(source.Evaluation, &evaluation))
		freshness, availability := semreg.FreshnessFresh, semreg.AvailabilityAvailable
		if expired {
			freshness, availability = semreg.FreshnessExpired, semreg.AvailabilityUnavailable
		}
		if !slices.ContainsFunc(evaluation.Facts, func(fact semreg.EvaluatedFact) bool {
			return fact.CandidateID == candidate.CandidateID && fact.CandidateRevision == candidate.Revision &&
				fact.Freshness == freshness && fact.EffectiveAvailability == availability
		}) {
			t.Fatalf("%s candidate %s has no %s/%s evaluation: %+v", row.ID, candidate.CandidateID, freshness, availability, evaluation.Facts)
		}
		if !expected.since.IsZero() {
			received, err := strconv.ParseInt(string(candidate.Times.ReceivedAt.UnixNanoseconds), 10, 64)
			if err != nil || received < expected.since.UnixNano() || received > now().UnixNano() {
				t.Fatalf("%s receipt %s did not come from the controlled peer publication at %s", row.ID, candidate.Times.ReceivedAt.UnixNanoseconds, expected.since)
			}
		}
		label := "Connected phases"
		if expected.kind == "evse" {
			label = "Total active power"
		}
		reading := fmt.Sprintf("%s: %se%d %s;", label, quantity.Number.Coefficient, quantity.Number.Exponent10, unit)
		if expired {
			reading = label + ": withheld;"
		}
		cards = append(cards, card{row.ID, reading, string(candidate.CandidateID), quantity, raw, expired})
	}
	shared := portalPeerSharedRead(t, served, catalog)
	payload, err := json.Marshal(map[string]any{"response": json.RawMessage(body), "shared": shared, "cards": cards})
	energyPeerRequire(t, err)
	const script = `
const assert = require("node:assert/strict");
const { readFileSync } = require("node:fs");
const vm = require("node:vm");
const { response, shared, cards } = JSON.parse(readFileSync(0, "utf8"));
const rows = response.data.portalCatalogV1.resources;
const fetch = async (endpoint, request) => {
  if (endpoint === "/graphql/portal/v1") return { ok: true, json: async () => response };
  assert.equal(endpoint, "/graphql");
  const body = JSON.parse(request.body);
  assert.equal(body.operationName, "PortalSemanticContributions");
  assert.deepEqual(new Set(body.variables.asset_ids), new Set(rows.map((row) => row.source.asset_id)));
  return { ok: true, json: async () => shared };
};
const cardOf = (html, id) => html.split('<li class="portal-catalog-resource">').find((row) => row.includes(" — " + id + "</strong>"));
const requireReading = (html, { Resource, Reading, Candidate, Quantity, Expired }) => {
  const card = cardOf(html, Resource);
  assert.ok(card?.includes(Reading), "missing " + Reading + " on " + Resource + ": " + card);
  if (Candidate) assert.ok(card.includes("candidate=" + Candidate), "wrong evidence on " + Resource);
  assert.ok(!cards.some((other) => other.Resource !== Resource && other.Reading !== Reading && card.includes(other.Reading)),
    "sibling value on " + Resource);
  if (Expired) {
    const { number, unit } = Quantity;
    assert.ok(card.includes("freshness=expired; availability=unavailable"), "expired evidence appears current on " + Resource);
    assert.ok(!card.includes(": " + number.coefficient + "e" + number.exponent10 + " " + unit + ";"), "expired reading shown on " + Resource);
  }
  if (Reading.startsWith("Total active power")) assert.ok(card.includes("Frequency: unknown"), "absent frequency on " + Resource);
};
(async () => {
  const { graphHarness } = await import("../../portal/web/test/graph-fixture.mjs");
  const { context, node } = graphHarness("../../static/assets/app.js", { fetch, console, TextEncoder, AbortController, setTimeout, clearTimeout });
  const shell = vm.runInContext("new PortalShell()", context);
  const list = node(), detail = node(), notice = node();
  const controls = {
    '[data-role="semantic-notice"]': notice,
    '[data-role="portal-catalog-notice"]': notice,
    '[data-role="portal-catalog-body"]': detail,
  };
  shell.querySelector = (selector) => controls[selector] ?? null;
  shell.isConnected = true;
  shell._portalCatalogEndpoint = "/graphql/portal/v1";
  shell._semanticGraphqlEndpoint = "/graphql";
  shell.beginBootstrapLifecycle();
  shell._portalRead = { snapshot_operation: "semantic_snapshot", unavailable_operations: [] };
  assert.equal(await shell.loadSemanticPreview(list), true, notice.textContent);
  assert.equal(list.innerHTML.split('<li class="portal-catalog-resource">').length - 1, cards.length);
  for (const card of cards) requireReading(list.innerHTML, card);

  const catalog = await context.readPortalCatalog("/graphql/portal/v1");
  for (const card of cards) {
    const shown = context.lensViewResources(catalog, card.Lens);
    assert.deepEqual(Array.from(shown, (row) => row.resource_id), [card.Resource], "a different resource or instance entered this lens");
    const [selected] = shown;
    const other = rows.find((row) => row.source.asset_id !== selected.source.asset_id);
    for (const [field, wrong] of [
      ["asset_id", other?.source.asset_id ?? "asset:other-peer"],
      ["snapshot_id", other?.source.snapshot_id ?? "wrong-snapshot"],
      ["revision", "wrong-cut"],
    ]) {
      const wrongRow = { ...selected, source: { ...selected.source, [field]: wrong } };
      assert.equal(context.lensViewResources({ ...catalog, resources: [wrongRow] }, card.Lens).length, 0,
        "accepted a row with a different " + field);
    }
    // The client accumulates omitted wire arrays as empty arrays when it reads a view.
    const lens = { ...card.Lens, facts: card.Lens.facts ?? [] };
    requireReading(context.semanticContributionCards(catalog, [], lens, shown), card);
  }

  assert.equal(await shell.refreshPortalCatalog(), true, notice.textContent);
  const selected = () => detail.children[0].children.find((child) => child.className === "portal-catalog-detail");
  const button = (label) => selected().children.find((child) => child.textContent === label);
  for (const [at, row] of rows.entries()) {
    const panel = selected();
    assert.ok(panel.text.includes("Resource " + (at + 1) + " of " + rows.length + ": " + row.resource_id));
    assert.ok(panel.text.includes("binding_id=" + context.catalogBrief(row.source.binding_id, 160)), "wrong selected binding");
    assert.ok(panel.text.includes("source_epoch=" + context.catalogBrief(row.source.source_epoch, 160)), "wrong selected source epoch");
    const evidence = [...panel.children.map((child) => child.textContent)];
    while (!button("Next Evidence").disabled) {
      button("Next Evidence").click();
      evidence.push(...selected().children.map((child) => child.textContent));
    }
    const card = cards.find(({ Resource }) => Resource === row.resource_id);
    const values = evidence.filter((line) => line.startsWith("Quality value: candidate="));
    if (card.Quantity) {
      const { unit, number } = card.Quantity;
      const prefix = "Quality value: candidate=" + context.catalogBrief(card.Candidate, 80);
      assert.ok(values.includes(prefix + "; kind=quantity; coefficient=" + number.coefficient + "; exponent10=" + number.exponent10 + "; unit=" + unit),
        "selected evidence is missing the reading for " + row.resource_id);
    } else assert.deepEqual(values, [], "selected evidence took a sibling's reading");
    assert.ok(!cards.some((other) => other.Resource !== card.Resource && other.Candidate &&
      values.some((line) => line.startsWith("Quality value: candidate=" + context.catalogBrief(other.Candidate, 80) + ";"))),
      "selected evidence took a different resource's candidate");
    const next = button("Next Resource");
    assert.equal(next.disabled, at + 1 === rows.length);
    if (!next.disabled) next.click();
  }
  if (rows.length > 1) {
    button("Previous Resource").click();
    assert.ok(selected().text.includes(rows.at(-2).resource_id), "previous resource reused the last resource");
  }
})().catch((error) => { console.error(error); process.exitCode = 1; });
`
	runPortalCatalogBundle(t, script, payload)
	return sources
}

func servePortalPeerResources(t *testing.T, opened *gatewayHost, pages int, now func() time.Time, factories ...driver.Factory) *portalResourceHost {
	t.Helper()
	contributions, withdraw := followedPages(t, opened, factories...)
	source := newGatewayPortalCatalogSource(contributions).(*gatewayPortalCatalogSource)
	source.now = now
	bindGatewayComposedSurfaces(opened, source)
	t.Cleanup(resetGatewayComposedSurfaces)
	provider := &hubSemanticSnapshotProvider{hub: newTestSemanticHub(t), now: now}
	serveManagedInstanceAssets(provider, gatewayComposedSurfaceState.Load())
	builder, hub := composedSurfaceHTTPParts()
	query, snapshot, subscription, mcpServer, err := newHTTPControlPlaneSemanticHandlers(builder, hub, provider)
	energyPeerRequire(t, err)
	energyPeerRequire(t, attachGatewaySemanticGraph(mcpServer))
	cfg := rootpkg.DefaultConfig()
	cfg.GraphQLPath, cfg.MCPPath = "/graphql", "/mcp"
	mux := http.NewServeMux()
	registerHTTPControlPlaneCoreRoutes(mux, newHTTPControlPlaneRoutePlan(cfg, false), nil, query, snapshot, subscription, mcpServer)
	mux.Handle("/graphql/portal/v1", newPortalCatalogV1Handler(source))
	m06Wait(t, func() bool { return len(contributions.snapshot().Accepted) == pages })
	return &portalResourceHost{t: t, host: opened, surface: managedReplaySurface{t: t, mux: mux}, catalog: mux,
		contributions: contributions, withdraw: withdraw}
}

func portalPeerSharedRead(t *testing.T, served *portalResourceHost, catalog catalogv1.Catalog) json.RawMessage {
	t.Helper()
	query := runPortalCatalogBundle(t, `
const { readFileSync } = require("node:fs");
const vm = require("node:vm");
const context = vm.createContext({ HTMLElement: class {}, customElements: { define() {} } });
vm.runInContext(readFileSync(process.argv[1], "utf8"), context);
console.log(vm.runInContext("PORTAL_SEMANTIC_QUERY", context));
`, nil)
	var assets []string
	for _, row := range catalog.Resources {
		if !slices.Contains(assets, row.Source.AssetID) {
			assets = append(assets, row.Source.AssetID)
		}
	}
	request, err := json.Marshal(map[string]any{
		"operationName": "PortalSemanticContributions", "query": string(query),
		"variables": map[string]any{"asset_ids": assets},
	})
	energyPeerRequire(t, err)
	return json.RawMessage(portalMuxPost(t, served.catalog, "/graphql", string(request)))
}

func portalPeerGraphRead(t *testing.T, served *portalResourceHost, entry graph.EntryPoint, lensID semreg.DefinitionID, cutID string) (json.RawMessage, graph.LensResult) {
	t.Helper()
	definition, ok := projectionLens([]semreg.DefinitionID{"helianthus.pack.evse"})
	if !ok || definition.ID != lensID {
		t.Fatalf("the EVSE projection does not declare %s", lensID)
	}
	depth := definition.MaxDepth
	if depth == 0 {
		depth = graph.MaxTraversalDepth
	}
	variables := map[string]any{
		"entry": entry,
		"lens":  lensID, "direction": graph.DirectionBoth, "depth": depth,
		"page_size": graph.MaxPageSize, "cut_id": cutID,
	}
	raw, failed := served.surface.call(mcp.SemanticLensGetTool, variables)
	var lens graph.LensResult
	if err := json.Unmarshal(raw, &lens); err != nil || failed || string(lens.Cut.CutID) != cutID || lens.Entry != entry || lens.Lens != lensID || lens.NextPage != nil {
		t.Fatalf("energy-flow lens at catalog cut %s: %v %s", cutID, err, raw)
	}
	request, err := json.Marshal(map[string]any{"operationName": "SemanticLens", "query": surfaceLensQuery, "variables": variables})
	energyPeerRequire(t, err)
	req := httptest.NewRequest(http.MethodPost, "/graphql", bytes.NewReader(request))
	req.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	served.surface.mux.ServeHTTP(response, req)
	graphql, code := surfaceGraphPayload(t, response.Body.Bytes(), "semantic_lens")
	if response.Code != http.StatusOK || code != "" || !bytes.Equal(graphql, raw) {
		t.Fatalf("%s: GraphQL and MCP lens results differ (%s)", entry.Resource, code)
	}
	return graphql, lens
}

// publishPortalPeerFixture publishes connector observations through the host's normal
// transaction. The connectors have native parents but no inferred graph edges.
func publishPortalPeerFixture(t *testing.T, page contributionv1.Manifest, site string, phases ...string) func(context.Context, driver.Session) error {
	t.Helper()
	catalog := portalIndex(t).catalog
	field := page.Fields[slices.IndexFunc(page.Fields, func(field contributionv1.Field) bool { return field.Ref.ID == "evse.ac.connected_phases" })]
	return func(ctx context.Context, session driver.Session) (err error) {
		defer func() {
			if err != nil {
				t.Errorf("publish synthetic peer %s: %v", site, err)
			}
		}()
		tx, err := session.Publisher().Begin(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Abort(ctx) }()
		proof := surfaceEvidence("synthetic peer connector " + site)
		evidence := []semreg.EvidenceRef{proof}
		now := time.Now()
		wall := surfaceTime(now)
		monotonic := semreg.MonotonicPoint{ClockEpochID: "clock:synthetic-peer", Nanoseconds: "1"}
		batch, err := session.Prepare(func(batch *semreg.PublicationBatch) {
			batch.SourceUpserts = []semreg.SourceDescriptor{{
				SourceID: batch.SourceID, SourceEpochID: batch.SourceEpochID, ProtocolID: "protocol.test", ProfileID: "profile.test",
				ProfileVersion: "1", RegistryEvidence: proof, StartedAt: surfaceTime(now.Add(-time.Second)), State: semreg.SourceCurrent, Revision: "1",
			}}
			for i, value := range phases {
				point, connector := portalPeerResource("evse", site, i+1), portalPeerResource("connector", site, i+1)
				station := portalPeerResource("charging_station", site, 0)
				slot := fmt.Sprintf("%s-%d", site, i+1)
				binding := semreg.NativeBindingID("binding:" + string(connector))
				source, epoch, generation := batch.SourceID, batch.SourceEpochID, batch.DriverGeneration
				origin := semreg.OriginRef{Kind: semreg.OriginNativeObservation, OriginID: semreg.OriginID("origin:" + slot), SourceID: &source,
					SourceEpochID: &epoch, BindingID: &binding, Evidence: evidence}
				for _, item := range []struct {
					id     semreg.ResourceID
					kind   semreg.DefinitionID
					parent *semreg.ResourceID
				}{{station, "resource.charging_station", nil}, {point, "resource.evse", &station}, {connector, "resource.connector", &point}} {
					if i != 0 && item.id == station {
						continue
					}
					class, _ := catalog.ResourceKindClass(item.kind)
					batch.ResourceUpserts = append(batch.ResourceUpserts, semreg.Resource{ResourceID: item.id, Kind: item.kind, State: semreg.ResourceCurrent, Revision: "1",
						Anchor: semreg.ResourceAnchor{Class: class, Basis: semreg.AnchorNativeSlot, Slot: &slot, Parent: item.parent, Evidence: evidence}, Origin: origin})
				}
				batch.BindingUpserts = append(batch.BindingUpserts, semreg.NativeBinding{BindingID: binding, AssetID: batch.AssetID, SourceID: source,
					SourceEpochID: epoch, DriverGeneration: generation, NativeResource: proof, State: semreg.BindingCurrent, Revision: "1"})
				batch.IdentityLinkUpserts = append(batch.IdentityLinkUpserts, semreg.IdentityLink{AssetID: batch.AssetID, BindingID: binding,
					Resource: &connector, State: semreg.LinkQualified, Basis: evidence, Revision: "1"})
				surfacePublishCapability(batch, connector, binding, field, proof)
				service := &batch.ServiceUpserts[len(batch.ServiceUpserts)-1]
				service.AssetID, service.SourceEpochID, service.DriverGeneration = batch.AssetID, epoch, generation
				capability := &batch.CapabilityUpserts[len(batch.CapabilityUpserts)-1]
				capability.AssetID, capability.SourceEpochID, capability.DriverGeneration = batch.AssetID, epoch, generation
				if value == "" {
					continue
				}
				subject := string(connector)
				batch.FactUpserts = append(batch.FactUpserts, semreg.FactCandidate{
					CandidateID: semreg.CandidateID("candidate:" + subject), Revision: "1", Evidence: evidence, Origin: origin,
					Key: semreg.FactKey{PackID: "helianthus.pack.evse", PackVersion: "1.0.0", FactID: "evse.ac.connected_phases",
						Dimensions: []semreg.Dimension{{ID: "evse.dimension.connector", Value: semreg.Value{Kind: semreg.ValueText, Text: &subject}}}},
					Value: &semreg.Value{Kind: semreg.ValueQuantity, Quantity: &semreg.Quantity{Number: semreg.Decimal{Coefficient: value}, Unit: "unit.one"}},
					Quality: semreg.Quality{Assertion: semreg.AssertionObserved, Qualification: semreg.QualificationQualified, Promotion: semreg.PromotionPromoted,
						Validity: semreg.ValidityGood, Availability: semreg.AvailabilityAvailable, Freshness: semreg.FreshnessFresh, Reasons: []semreg.DefinitionID{}},
					Times:           semreg.Times{ReceivedAt: wall, ReceiptMonotonic: monotonic, EvaluatedAt: wall, EvaluateMonotonic: monotonic},
					FreshnessPolicy: semreg.FreshnessPolicy{PolicyID: "policy.test", Version: "1.0.0", FreshForNS: "3600000000000", RetainForNS: "7200000000000", MaxWallUncertaintyNS: "0"},
					BindingID:       &binding, SourceEpochID: &epoch, DriverGeneration: &generation,
				})
			}
			slices.SortFunc(batch.ResourceUpserts, func(a, b semreg.Resource) int { return cmp.Compare(a.ResourceID, b.ResourceID) })
		})
		if err != nil {
			return err
		}
		if err := tx.Stage(batch); err != nil {
			return err
		}
		return tx.Commit(ctx)
	}
}
