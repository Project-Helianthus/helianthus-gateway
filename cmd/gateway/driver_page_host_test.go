package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/portal/catalogv1"
	"github.com/Project-Helianthus/helianthus-gateway/portal/contributionv1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

// pageComposition is testdata/characterization/driver-pages.json.
type pageComposition struct {
	ReplacedOptions []string                           `json:"replaced_options"`
	Options         []string                           `json:"options"`
	Document        json.RawMessage                    `json:"document"`
	Instances       map[string]runtimecontrol.DriverID `json:"instances"`
	Rows            map[string]string                  `json:"rows"`
}

func readPageComposition(t *testing.T) pageComposition {
	t.Helper()
	var composition pageComposition
	if err := json.Unmarshal(recordedFile(t, "driver-pages.json"), &composition); err != nil {
		t.Fatal(err)
	}
	return composition
}

// pageGateway is a started host with its driver pages followed, as the process
// follows them.
type pageGateway struct {
	bindings      *managedSidecarBindings
	contributions *gatewayPortalCatalogContributions
	registered    driverPageDescriber
	lines         *recordedSerialLines
}

// servePageGatewayPeers serves the photovoltaic and the plant logger devices of
// recorded replies. It runs outside the bubble of the test clock.
func servePageGatewayPeers(t *testing.T) (photovoltaic, plant string) {
	t.Helper()
	peer := h08ServePeer(t, "127.0.0.1:0")
	peer.image = recordedPVImage()
	logger := loadPlantLoggerScenario(t).serve(t, "127.0.0.1:0", nil)
	return peer.endpoint(), "tcp://" + logger.listener.Addr().String()
}

// openPageGateway starts the instances of the composition on the recorded
// replies. Only the serial lines are replaced.
func openPageGateway(t *testing.T, device recordedDeviceData, composition pageComposition, photovoltaic, plant string) pageGateway {
	t.Helper()
	flags := slices.DeleteFunc(slices.Clone(device.GatewayFlags), func(option string) bool {
		return slices.ContainsFunc(composition.ReplacedOptions, func(prefix string) bool { return strings.HasPrefix(option, prefix) })
	})
	document := strings.NewReplacer("{photovoltaic}", photovoltaic, "{plant}", plant).Replace(string(composition.Document))
	flags = append(flags, composition.Options...)
	flags = append(flags, h08WriteDocument(t, []byte(document), 0o600))
	parsed, inputs := h08ParseFlags(t, flags...)
	if err := h08Resolve(parsed, inputs); err != nil {
		t.Fatal(err)
	}
	cfg := *parsed
	_, fs := parseGatewayFlagSet(t, flags...)
	previous := flag.CommandLine
	flag.CommandLine = fs
	t.Cleanup(func() { flag.CommandLine = previous })
	sidecars := prepareManagedSidecars(t.Context(), cfg, newTestSemanticHub(t), rctlGUID, nil)
	records := h08HostRecords(sidecars)

	factories := gatewayDriverFactories()
	describers := slices.Clone(factories)
	at := slices.IndexFunc(factories, func(factory driver.Factory) bool {
		return slices.Contains(factory.Descriptor().Kinds, driver.DriverKind(managedHostKind()))
	})
	lines := newRecordedSerialLines(t, device)
	lines.learnEndpoint(t, gatewayDriverFactories()[at], records)
	factories[at] = recordedSerialFactory{Factory: factories[at], lines: lines}
	host, err := openGatewayHost(t.Context(), t.TempDir()+"/runtime_state.json", records, factories...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := host.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	if err := host.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := host.site.WaitInitial(t.Context()); err != nil {
		t.Fatal(err)
	}
	contributions, err := newGatewayPortalCatalogContributions()
	if err != nil {
		t.Fatal(err)
	}
	contributions.bindInstanceAssets(host.declarations.assets)
	ctx, stop := context.WithCancel(context.Background())
	followed := host.followDriverPages(ctx, contributions, describers)
	t.Cleanup(func() {
		stop()
		<-followed
	})
	registered, ok := describers[at].(driverPageDescriber)
	if !ok {
		t.Fatalf("registered factory = %T", describers[at])
	}
	return pageGateway{bindings: &managedSidecarBindings{sidecars: sidecars, host: host}, contributions: contributions, registered: registered, lines: lines}
}

// waitFor advances the test clock a second at a time until done holds.
func waitFor(t *testing.T, what string, done func() bool) {
	t.Helper()
	for range 180 {
		synctest.Wait()
		if done() {
			return
		}
		time.Sleep(time.Second)
	}
	t.Fatalf("no %s", what)
}

// factValues holds the current values of every fact of a snapshot, as JSON.
// The dimensions that name a resource are left out of the key, because the host
// allocates those names.
func factValues(t *testing.T, snapshot semreg.Snapshot) map[semreg.DefinitionID]string {
	t.Helper()
	collected := map[semreg.DefinitionID][]string{}
	for _, envelope := range snapshot.Facts {
		for _, candidate := range envelope.Candidates {
			encoded, err := json.Marshal(candidate.Value)
			if err != nil {
				t.Fatal(err)
			}
			collected[envelope.Key.FactID] = append(collected[envelope.Key.FactID], string(encoded))
		}
	}
	joined := map[semreg.DefinitionID]string{}
	for fact, values := range collected {
		slices.Sort(values)
		joined[fact] = strings.Join(values, " ")
	}
	return joined
}

// TestPortalCatalogComesFromTheDescriptionsOfTheDriver: with one photovoltaic,
// one battery, one charger and one plant logger instance the catalog has the
// recorded panels, labels and values and the recorded diagnostics, and every
// page is the one the driver describes for that instance.
func TestPortalCatalogComesFromTheDescriptionsOfTheDriver(t *testing.T) {
	var device recordedDeviceData
	if err := json.Unmarshal(recordedFile(t, "m2m/device-data.json"), &device); err != nil {
		t.Fatal(err)
	}
	var before catalogv1.Catalog
	if err := json.Unmarshal(recordedFile(t, "consumers/portal_catalog.json"), &before); err != nil {
		t.Fatal(err)
	}
	// The values of each row are those the machine interface is recorded to
	// answer with for the same asset.
	want := map[string]map[semreg.DefinitionID]string{}
	for row, file := range map[string]string{"inverter": "m2m/pv.json", "pack": "m2m/storage.json", "evse": "m2m/evse.json"} {
		var answer struct {
			Data map[string]struct{ Snapshot semreg.Snapshot }
		}
		if err := json.Unmarshal(recordedFile(t, file), &answer); err != nil {
			t.Fatal(err)
		}
		for _, current := range answer.Data {
			want[row] = factValues(t, current.Snapshot)
		}
		if len(want[row]) == 0 {
			t.Fatalf("%s holds no fact", file)
		}
	}
	var instancePage catalogv1.ReadDescriptor
	if err := json.Unmarshal(recordedFile(t, "consumers/portal_instance_page.json"), &instancePage); err != nil {
		t.Fatal(err)
	}
	before.Descriptors = append(before.Descriptors, instancePage)
	composition := readPageComposition(t)
	photovoltaic, plant := servePageGatewayPeers(t)
	synctest.Test(t, func(t *testing.T) {
		gateway := openPageGateway(t, device, composition, photovoltaic, plant)
		source := newGatewayPortalCatalogSource(gateway.contributions).(*gatewayPortalCatalogSource)
		waitFor(t, "four pages with three rows", func() bool {
			rows, _, diagnostics, err := source.CaptureDiagnostics(time.Now)
			return err == nil && len(rows) == 3 && len(diagnostics) == 0 && len(gateway.contributions.snapshot().Accepted) == 4
		})

		for _, accepted := range gateway.contributions.snapshot().Accepted {
			id := composition.Instances[accepted.Key.ManifestID]
			document, err := gateway.registered.PortalContribution(driver.InstanceKey(id))
			if err != nil {
				t.Fatal(err)
			}
			described, err := contributionv1.Decode(document)
			if err != nil {
				t.Fatal(err)
			}
			if accepted.Key.DriverID != string(id) || accepted.Manifest.Contributor != described.Contributor || described.Contributor.NativeContract.Owner != managedHostKind() ||
				!reflect.DeepEqual(accepted.Manifest.Fields, described.Fields) || len(accepted.Manifest.Diagnostics) != len(described.Diagnostics) {
				t.Errorf("accepted %+v is not the description %+v", accepted.Manifest, described)
			}
		}

		composer, err := gateway.contributions.composer(source)
		if err != nil {
			t.Fatal(err)
		}
		catalog, err := composer.Catalog()
		if err != nil {
			t.Fatal(err)
		}
		if len(catalog.Descriptors) != 4 || len(catalog.Quarantines) != 0 || len(catalog.Actions) != len(before.Actions) || len(catalog.Fields) != len(before.Fields) {
			t.Fatalf("catalog = %+v", catalog)
		}
		for _, descriptor := range catalog.Descriptors {
			i := slices.IndexFunc(before.Descriptors, func(old catalogv1.ReadDescriptor) bool { return old.ManifestID == descriptor.ManifestID })
			if i < 0 {
				t.Fatalf("no recorded page %s", descriptor.ManifestID)
			}
			// The contributor is the instance, and the digest covers it.
			old := before.Descriptors[i]
			old.DriverID, old.Digest = string(composition.Instances[descriptor.ManifestID]), descriptor.Digest
			if !reflect.DeepEqual(descriptor, old) {
				t.Errorf("page %+v; recorded %+v", descriptor, old)
			}
		}

		assets := map[string]string{
			"inverter": string(managedInstanceAsset(composition.Instances[composition.Rows["inverter"]])),
			"pack":     device.Battery.AssetRef, "evse": device.Charger.AssetRef,
		}
		var rows []string
		for _, row := range catalog.Resources {
			rows = append(rows, row.ID)
			if row.ContributionManifestID != composition.Rows[row.ID] || row.ContributionDriverID != string(composition.Instances[row.ContributionManifestID]) {
				t.Errorf("row %s is of %s %s", row.ID, row.ContributionDriverID, row.ContributionManifestID)
			}
			var snapshot semreg.Snapshot
			if err := json.Unmarshal(row.Source.Snapshot, &snapshot); err != nil {
				t.Fatal(err)
			}
			if got := factValues(t, snapshot); !reflect.DeepEqual(got, want[row.ID]) || row.Source.AssetID != assets[row.ID] {
				t.Errorf("row %s of %s: values %v, want %v", row.ID, row.Source.AssetID, got, want[row.ID])
			}
		}
		slices.Sort(rows)
		if !slices.Equal(rows, []string{"evse", "inverter", "pack"}) {
			t.Errorf("rows = %v", rows)
		}
	})
}

// TestMachineSerialReadsFollowTheDriverCycle: the typed storage and charger
// reads of the machine interface send nothing to a device. They answer with the
// values of the driver's last read cycle, and with the values of the next one
// after the driver has read by itself.
func TestMachineSerialReadsFollowTheDriverCycle(t *testing.T) {
	var device recordedDeviceData
	if err := json.Unmarshal(recordedFile(t, "m2m/device-data.json"), &device); err != nil {
		t.Fatal(err)
	}
	composition := readPageComposition(t)
	photovoltaic, plant := servePageGatewayPeers(t)
	synctest.Test(t, func(t *testing.T) {
		gateway := openPageGateway(t, device, composition, photovoltaic, plant)
		battery, charger := gateway.lines.lines[device.Battery.SerialPath], gateway.lines.lines[device.Charger.SerialPath]
		current := func(read func(context.Context, string) (json.RawMessage, bool), asset string, fact semreg.DefinitionID) string {
			t.Helper()
			raw, ok := read(t.Context(), asset)
			if !ok {
				return ""
			}
			var answer struct{ Snapshot semreg.Snapshot }
			if err := json.Unmarshal(raw, &answer); err != nil {
				t.Fatal(err)
			}
			return factValues(t, answer.Snapshot)[fact]
		}
		soc := func() string {
			return current(gateway.bindings.batteryCurrentRead, device.Battery.AssetRef, "storage.state.soc")
		}
		amperes := func() string {
			return current(gateway.bindings.chargerCurrentRead, device.Charger.AssetRef, "evse.limit.allocated_current")
		}
		waitFor(t, "serial currents", func() bool { return soc() != "" && amperes() != "" })
		time.Sleep(time.Second)
		synctest.Wait()

		sent, sentByCharger := battery.requests(), charger.requests()
		first := soc()
		for range 8 {
			if soc() != first || amperes() == "" {
				t.Fatal("a repeated read changed the answer")
			}
		}
		synctest.Wait()
		if battery.requests() != sent || charger.requests() != sentByCharger {
			t.Fatalf("the reads sent %d battery and %d charger requests", battery.requests()-sent, charger.requests()-sentByCharger)
		}
		if !strings.Contains(first, `"coefficient":"75"`) {
			t.Fatalf("state of charge = %s", first)
		}

		// The device changes. The answer follows when the driver reads again.
		index := slices.IndexFunc(device.Battery.Registers, func(read managedReplayRead) bool { return read.Offset == 13 })
		changed := device.Battery.Registers[index]
		changed.Count, changed.Words = uint16(len(changed.Words)), slices.Clone(changed.Words)
		changed.Words[8] = 60
		battery.mu.Lock()
		battery.replies[string(managedRTURequest(device.Battery.Unit, changed))] = managedRTUReply(device.Battery.Unit, changed.Words)
		battery.mu.Unlock()
		if got := soc(); got != first || battery.requests() != sent {
			t.Fatalf("before the next cycle the read is %s with %d new requests", got, battery.requests()-sent)
		}
		waitFor(t, "next battery cycle", func() bool { return strings.Contains(soc(), `"coefficient":"6"`) })
		if battery.requests() == sent {
			t.Fatal("the value changed without a read cycle of the driver")
		}
	})
}

// describingDrivers is the scripted driver with a page for some instances.
type describingDrivers struct {
	*scriptedDrivers
	pages map[driver.InstanceKey]describedPage
}

func (d describingDrivers) PortalContribution(key driver.InstanceKey) ([]byte, error) {
	page := d.pages[key]
	return page.document, page.err
}

// contributedBy is a page description under another instance key.
func contributedBy(t *testing.T, document []byte, key runtimecontrol.DriverID) []byte {
	t.Helper()
	var manifest contributionv1.Manifest
	if err := json.Unmarshal(document, &manifest); err != nil {
		t.Fatal(err)
	}
	manifest.Contributor.DriverID = string(key)
	encoded, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

// followedChargers opens the given charger instances in this order and follows
// the pages that pages holds for them.
func followedChargers(t *testing.T, pages map[driver.InstanceKey]describedPage, ids ...runtimecontrol.DriverID) (*gatewayPortalCatalogContributions, func()) {
	t.Helper()
	drivers := &scriptedDrivers{}
	bindings := scriptedBindings(t, drivers, ids...)
	return followedPages(t, bindings.host, describingDrivers{drivers, pages})
}

// followedPages follows the pages of a started host.
func followedPages(t *testing.T, host *gatewayHost, factories ...driver.Factory) (*gatewayPortalCatalogContributions, func()) {
	t.Helper()
	contributions, err := newGatewayPortalCatalogContributions()
	if err != nil {
		t.Fatal(err)
	}
	contributions.bindInstanceAssets(configuredInstanceAssets(nil))
	if host.declarations != nil {
		contributions.bindInstanceAssets(host.declarations.assets)
	}
	ctx, cancel := context.WithCancel(context.Background())
	followed := host.followDriverPages(ctx, contributions, factories)
	var once sync.Once
	stop := func() {
		once.Do(func() {
			cancel()
			<-followed
		})
	}
	t.Cleanup(stop)
	return contributions, stop
}

type pageLog struct {
	mu     sync.Mutex
	buffer bytes.Buffer
}

func (l *pageLog) Write(line []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buffer.Write(line)
}

func (l *pageLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buffer.String()
}

func capturePageLog(t *testing.T) *pageLog {
	t.Helper()
	logged, previous := &pageLog{}, log.Writer()
	log.SetOutput(logged)
	t.Cleanup(func() { log.SetOutput(previous) })
	return logged
}

// TestInstanceWithoutAnAdmittedPageLeavesTheOthers: an instance whose driver
// gives no description, or one the contract refuses, has no page. The page and
// the row of the other instance stay, and the log names the instance and the
// reason.
func TestInstanceWithoutAnAdmittedPageLeavesTheOthers(t *testing.T) {
	const silent, refused = managedChargerID + ".silent", managedChargerID + ".refused"
	good := recordedDriverPageDocument(t, managedChargerID)
	unknown := bytes.ReplaceAll(contributedBy(t, good, refused), []byte("evse.limit.configured_current"), []byte("evse.limit.unknown"))
	logged := capturePageLog(t)
	contributions, _ := followedChargers(t, map[driver.InstanceKey]describedPage{
		driver.InstanceKey(managedChargerID): {document: good},
		driver.InstanceKey(silent):           {err: errors.New("this instance has no Portal description")},
		driver.InstanceKey(refused):          {document: unknown},
	}, silent, refused, managedChargerID)
	line := func(id runtimecontrol.DriverID, reason string) bool {
		name := `driver=["` + managedHostKind() + `","` + string(id) + `"]: `
		return slices.ContainsFunc(strings.Split(logged.String(), "\n"), func(line string) bool {
			return strings.Contains(line, "portal page not published "+name) && strings.Contains(line, reason)
		})
	}
	source := newGatewayPortalCatalogSource(contributions).(*gatewayPortalCatalogSource)
	m06Wait(t, func() bool {
		rows, _, _, err := source.CaptureDiagnostics(time.Now)
		return err == nil && len(rows) == 1 && line(silent, "no Portal description") && line(refused, "evse.limit.unknown")
	})
	accepted := contributions.snapshot().Accepted
	if len(accepted) != 1 || accepted[0].Key.DriverID != string(managedChargerID) || strings.Count(logged.String(), "portal page not published") != 2 {
		t.Fatalf("accepted = %+v\nlog:\n%s", accepted, logged.String())
	}
}

// TestPortalRowOfASharedResourceContext: two instances whose pages show a value
// of one resource context give one row, that of the instance configured first,
// and the unlabelled instance stands before its labelled siblings. The log names
// the other one. The row goes with the pages.
func TestPortalRowOfASharedResourceContext(t *testing.T) {
	const east, west = managedChargerID + ".east", managedChargerID + ".west"
	const longer, shorter = managedChargerID + ".northfield", managedChargerID + ".s"
	const roof = runtimecontrol.DriverID("roof.charger")
	page := recordedDriverPageDocument(t, managedChargerID)
	for name, tc := range map[string]struct {
		configured []runtimecontrol.DriverID
		row        runtimecontrol.DriverID
		dropped    []runtimecontrol.DriverID
		// silent are configured and have no page.
		silent []runtimecontrol.DriverID
		// declared instances are listed by a digest and not by their key.
		declared bool
	}{
		"first configured":           {configured: []runtimecontrol.DriverID{west, east}, row: west, dropped: []runtimecontrol.DriverID{east}},
		"other order":                {configured: []runtimecontrol.DriverID{east, west}, row: east, dropped: []runtimecontrol.DriverID{west}},
		"unlabelled before labelled": {configured: []runtimecontrol.DriverID{east, managedChargerID}, row: managedChargerID, dropped: []runtimecontrol.DriverID{east}},
		"labelled keep their order": {configured: []runtimecontrol.DriverID{managedChargerID, longer, shorter}, row: longer,
			dropped: []runtimecontrol.DriverID{shorter}, silent: []runtimecontrol.DriverID{managedChargerID}},
		"independent dotted keys keep their order": {configured: []runtimecontrol.DriverID{"inverter-a.east", "inverter-a"}, row: "inverter-a.east",
			dropped: []runtimecontrol.DriverID{"inverter-a"}, declared: true},
		"a sibling without a row lends no place": {configured: []runtimecontrol.DriverID{east, roof, managedChargerID, west}, row: roof,
			dropped: []runtimecontrol.DriverID{west}, silent: []runtimecontrol.DriverID{east, managedChargerID}},
	} {
		t.Run(name, func(t *testing.T) {
			logged := capturePageLog(t)
			pages := map[driver.InstanceKey]describedPage{}
			for _, id := range tc.configured {
				pages[driver.InstanceKey(id)] = describedPage{document: contributedBy(t, page, id)}
			}
			for _, id := range tc.silent {
				pages[driver.InstanceKey(id)] = describedPage{err: errors.New("this instance has no Portal description")}
			}
			var records []gatewayHostInstance
			for _, id := range tc.configured {
				record := gatewayHostInstance{Kind: managedHostKind(), Instance: string(id), Enabled: true, statusID: id}
				if tc.declared {
					record.statusID = declaredHostStatusID(hostInstanceRef(record))
				}
				records = append(records, record)
			}
			drivers := &scriptedDrivers{}
			bindings := scriptedRecordBindings(t, drivers, records)
			contributions, stop := followedPages(t, bindings.host, describingDrivers{drivers, pages})
			source := newGatewayPortalCatalogSource(contributions).(*gatewayPortalCatalogSource)
			var rows []catalogv1.Resource
			m06Wait(t, func() bool {
				var diagnostics []gatewayPortalCatalogDiagnostic
				var err error
				rows, _, diagnostics, err = source.CaptureDiagnostics(time.Now)
				var dropped []runtimecontrol.DriverID
				for _, diagnostic := range diagnostics {
					if diagnostic.Reason != portalDropResourceHeld {
						return false
					}
					dropped = append(dropped, runtimecontrol.DriverID(diagnostic.DriverID))
				}
				return err == nil && len(rows) == 1 && slices.Equal(dropped, tc.dropped) &&
					len(contributions.snapshot().Accepted) == len(tc.configured)-len(tc.silent)
			})
			if rows[0].ContributionDriverID != string(tc.row) || rows[0].Source.AssetID != string(managedInstanceAsset(tc.row)) {
				t.Fatalf("row of %s on %s", rows[0].ContributionDriverID, rows[0].Source.AssetID)
			}
			composer, err := contributions.composer(source)
			if err != nil {
				t.Fatal(err)
			}
			if catalog, err := composer.Catalog(); err != nil || len(catalog.Resources) != 1 || len(catalog.Descriptors) != len(tc.configured)-len(tc.silent) {
				t.Fatalf("catalog = %+v, %v", catalog, err)
			}
			if !strings.Contains(logged.String(), portalDropResourceHeld) || !strings.Contains(logged.String(), string(tc.dropped[0])) {
				t.Fatalf("log:\n%s", logged.String())
			}
			stop()
			if rows, _, diagnostics, err := source.CaptureDiagnostics(time.Now); err != nil || len(rows) != 0 || len(diagnostics) != 0 || len(contributions.snapshot().Accepted) != 0 {
				t.Fatalf("after the pages are withdrawn: rows=%+v diagnostics=%+v err=%v", rows, diagnostics, err)
			}
		})
	}
}

// TestPortalRowOfInstancesThatShareAnAsset: instances that name one configured
// asset are separate sources of it. Each page reads the path of its own
// instance, so the row of the first one stays.
func TestPortalRowOfInstancesThatShareAnAsset(t *testing.T) {
	const east, west = managedChargerID + ".east", managedChargerID + ".west"
	const asset = "asset:charger:shared"
	page := recordedDriverPageDocument(t, managedChargerID)
	drivers := &scriptedDrivers{}
	var records []gatewayHostInstance
	pages := map[driver.InstanceKey]describedPage{}
	for _, id := range []runtimecontrol.DriverID{west, east} {
		records = append(records, gatewayHostInstance{Kind: managedHostKind(), Instance: string(id), Enabled: true, statusID: id, asset: asset})
		pages[driver.InstanceKey(id)] = describedPage{document: contributedBy(t, page, id)}
	}
	bindings := scriptedRecordBindings(t, drivers, records)
	contributions, _ := followedPages(t, bindings.host, describingDrivers{drivers, pages})
	source := newGatewayPortalCatalogSource(contributions).(*gatewayPortalCatalogSource)
	var rows []catalogv1.Resource
	var diagnostics []gatewayPortalCatalogDiagnostic
	var err error
	deadline := time.Now().Add(5 * time.Second)
	for {
		rows, _, diagnostics, err = source.CaptureDiagnostics(time.Now)
		if err == nil && len(rows) == 1 && len(diagnostics) == 1 && diagnostics[0].Reason == portalDropResourceHeld {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("rows=%+v diagnostics=%+v err=%v", rows, diagnostics, err)
		}
		time.Sleep(time.Millisecond)
	}
	if rows[0].ContributionDriverID != string(west) || rows[0].Source.AssetID != asset || diagnostics[0].DriverID != string(east) {
		t.Fatalf("row of %s on %s, held back %s", rows[0].ContributionDriverID, rows[0].Source.AssetID, diagnostics[0].DriverID)
	}
	var snapshot semreg.Snapshot
	if err := json.Unmarshal(rows[0].Source.Snapshot, &snapshot); err != nil {
		t.Fatal(err)
	}
	if portalCurrentSources(snapshot) != 2 {
		t.Fatalf("the asset holds %d sources", portalCurrentSources(snapshot))
	}
	status, err := bindings.host.site.Snapshot(hostInstanceRef(records[0]))
	if err != nil || rows[0].Source.SourceEpoch != string(status.Epoch) {
		t.Fatalf("row of epoch %s, instance %s, %v", rows[0].Source.SourceEpoch, status.Epoch, err)
	}
}

// secondKindDrivers is the scripted driver under another driver kind.
type secondKindDrivers struct{ describingDrivers }

const secondDriverKind = driver.DriverKind("test.second")

func (secondKindDrivers) Descriptor() driver.Descriptor {
	return driver.Descriptor{Kinds: []driver.DriverKind{secondDriverKind}}
}

func (secondKindDrivers) Plan(config driver.Config) ([]driver.InstancePlan, error) {
	return []driver.InstancePlan{{Driver: secondDriverKind, Instance: driver.InstanceKey(config.Instance)}}, nil
}

// TestPortalPagesOfTwoDriversUnderOneKey: two drivers may use one instance key.
// Both pages stay, the second under its driver and key together, or under their
// digest where the two exceed the length of a contributor identifier. A third
// instance whose key is that digest keeps its own page beside them.
func TestPortalPagesOfTwoDriversUnderOneKey(t *testing.T) {
	t.Run("short key", func(t *testing.T) {
		testPortalPagesUnderOneKey(t, "primary", func(ref life.Ref) string { return string(ref.ID()) }, "")
	})
	t.Run("longest key", func(t *testing.T) {
		testPortalPagesUnderOneKey(t, runtimecontrol.DriverID(strings.Repeat("k", 128)),
			func(ref life.Ref) string { return string(declaredHostStatusID(ref)) }, "")
	})
	t.Run("a key that is the digest of another", func(t *testing.T) {
		long := runtimecontrol.DriverID(strings.Repeat("k", 128))
		digest := declaredHostStatusID(hostInstanceRef(gatewayHostInstance{Kind: string(secondDriverKind), Instance: string(long)}))
		testPortalPagesUnderOneKey(t, long, func(life.Ref) string {
			return fmt.Sprintf("host.instance.%x", sha256.Sum256([]byte(digest)))
		}, digest)
	})
}

func testPortalPagesUnderOneKey(t *testing.T, key runtimecontrol.DriverID, qualified func(life.Ref) string, third runtimecontrol.DriverID) {
	t.Helper()
	page := contributedBy(t, recordedDriverPageDocument(t, managedChargerID), key)
	pages := map[driver.InstanceKey]describedPage{driver.InstanceKey(key): {document: page}}
	first, second := &scriptedDrivers{}, &scriptedDrivers{silent: map[runtimecontrol.DriverID]bool{key: true}}
	first.surfaceDriverFactory, second.surfaceDriverFactory = newSurfaceDriverFactory(false), newSurfaceDriverFactory(false)
	records := []gatewayHostInstance{
		{Kind: managedHostKind(), Instance: string(key), Enabled: true},
		{Kind: string(secondDriverKind), Instance: string(key), Enabled: true},
	}
	want := []string{qualified(hostInstanceRef(records[1])), string(key)}
	if third != "" {
		pages[driver.InstanceKey(third)] = describedPage{document: contributedBy(t, page, third)}
		records = append(records, gatewayHostInstance{Kind: managedHostKind(), Instance: string(third), Enabled: true})
		want = append(want, string(third))
	}
	slices.Sort(want)
	factories := []driver.Factory{describingDrivers{first, pages}, secondKindDrivers{describingDrivers{second, pages}}}
	host := openPlannedHostForTest(t, records, factories...)
	if err := host.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	logged := capturePageLog(t)
	contributions, stop := followedPages(t, host, factories...)
	contributors := func() []string {
		var ids []string
		for _, accepted := range contributions.snapshot().Accepted {
			ids = append(ids, accepted.Key.DriverID)
		}
		slices.Sort(ids)
		return ids
	}
	m06Wait(t, func() bool { return slices.Equal(contributors(), want) })
	if strings.Contains(logged.String(), "portal page not published") {
		t.Fatalf("log:\n%s", logged.String())
	}
	stop()
	if left := contributors(); len(left) != 0 {
		t.Fatalf("pages after the stop = %v", left)
	}
}
