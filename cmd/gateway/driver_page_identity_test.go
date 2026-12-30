package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/portal/catalogv1"
	"github.com/Project-Helianthus/helianthus-gateway/portal/contributionv1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

// identityPage is one configured instance and the contributor its driver
// describes. Without a contributor the driver gives no description.
type identityPage struct {
	kind        driver.DriverKind
	key         string
	contributor string
}

func (p identityPage) ref() life.Ref {
	return life.Ref{Driver: p.kind, Instance: driver.InstanceKey(p.key)}
}

// qualifiedName is the instance reference as a contributor.
func (p identityPage) qualifiedName() string { return string(p.ref().ID()) }

func digestName(name string) string {
	return fmt.Sprintf("host.instance.%x", sha256.Sum256([]byte(name)))
}

// shortenedKey is a bounded name a driver can derive from a long key.
func shortenedKey(key string) string {
	return fmt.Sprintf("family.%x", sha256.Sum256([]byte(key)))
}

func portalIndex(t *testing.T) *gatewayPortalSemanticIndex {
	t.Helper()
	index, err := newGatewayPortalSemanticIndex()
	if err != nil {
		t.Fatal(err)
	}
	return index
}

// changedDocument is a page description after a change of its manifest.
func changedDocument(t *testing.T, document []byte, change func(*contributionv1.Manifest)) []byte {
	t.Helper()
	var manifest contributionv1.Manifest
	if err := json.Unmarshal(document, &manifest); err != nil {
		t.Fatal(err)
	}
	change(&manifest)
	encoded, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

func unsupportedContract(manifest *contributionv1.Manifest) { manifest.Contract = "unsupported" }

// fullDocument is a page description of exactly the largest manifest size.
func fullDocument(t *testing.T, document []byte) []byte {
	t.Helper()
	full := changedDocument(t, document, func(manifest *contributionv1.Manifest) {
		encoded, err := json.Marshal(manifest)
		if err != nil {
			t.Fatal(err)
		}
		manifest.Groups[0].Label.Default += strings.Repeat("x", contributionv1.MaxManifestBytes-len(encoded))
	})
	if len(full) != contributionv1.MaxManifestBytes {
		t.Fatalf("the document has %d bytes", len(full))
	}
	return full
}

const firstDriverKind = driver.DriverKind("test.first")

// TestDriverPageIdentityAssignment: every page has a contributor of its own,
// which follows the configuration. A valid name that no other page needs stays
// as the driver describes it.
func TestDriverPageIdentityAssignment(t *testing.T) {
	document := recordedDriverPageDocument(t, managedChargerID)
	const first, second = firstDriverKind, secondDriverKind
	long := strings.Repeat("k", 200)
	loser := identityPage{second, "north", "shared"}
	for name, tc := range map[string]struct {
		pages []identityPage
		want  []string
	}{
		"apart": {
			[]identityPage{{first, "east", "east"}, {second, "west", "west"}, {second, long, shortenedKey(long)}},
			[]string{"east", "west", shortenedKey(long)}},
		"one derived name, two drivers": {
			[]identityPage{{first, "south", "shared"}, loser},
			[]string{"shared", loser.qualifiedName()}},
		"one derived name, two drivers, other order": {
			[]identityPage{loser, {first, "south", "shared"}},
			[]string{"shared", identityPage{kind: first, key: "south"}.qualifiedName()}},
		"one derived name, two instances of a driver": {
			[]identityPage{{second, "south", "shared"}, loser},
			[]string{"shared", loser.qualifiedName()}},
		"derived name before the literal key": {
			[]identityPage{{first, "south", "shared"}, {second, "shared", "shared"}},
			[]string{identityPage{kind: first, key: "south"}.qualifiedName(), "shared"}},
		"derived name after the literal key": {
			[]identityPage{{second, "shared", "shared"}, {first, "south", "shared"}},
			[]string{"shared", identityPage{kind: first, key: "south"}.qualifiedName()}},
		"one key, two drivers": {
			[]identityPage{{first, "primary", "primary"}, {second, "primary", "primary"}},
			[]string{"primary", identityPage{kind: second, key: "primary"}.qualifiedName()}},
		"one key, two drivers, other order": {
			[]identityPage{{second, "primary", "primary"}, {first, "primary", "primary"}},
			[]string{"primary", identityPage{kind: first, key: "primary"}.qualifiedName()}},
		"one key, names apart": {
			[]identityPage{{first, "primary", "first.primary"}, {second, "primary", "second.primary"}},
			[]string{"first.primary", "second.primary"}},
		"a long key loses its derived name": {
			[]identityPage{{first, long, shortenedKey(long)}, {second, shortenedKey(long), shortenedKey(long)}},
			[]string{string(declaredHostStatusID(identityPage{kind: first, key: long}.ref())), shortenedKey(long)}},
		"another page describes the generated name": {
			[]identityPage{{first, "south", "shared"}, loser, {first, "third", loser.qualifiedName()}},
			[]string{"shared", digestName(loser.qualifiedName()), loser.qualifiedName()}},
		"other pages describe both generated names": {
			[]identityPage{{first, "south", "shared"}, loser, {first, "third", loser.qualifiedName()}, {first, "fourth", digestName(loser.qualifiedName())}},
			[]string{"shared", digestName(digestName(loser.qualifiedName())), loser.qualifiedName(), digestName(loser.qualifiedName())}},
		"the generated name is the key of another page": {
			[]identityPage{{first, "south", "shared"}, loser, {first, loser.qualifiedName(), "third"}},
			[]string{"shared", digestName(loser.qualifiedName()), "third"}},
		"a key that its own page does not describe": {
			[]identityPage{{first, "shared", "elsewhere"}, loser},
			[]string{"elsewhere", "shared"}},
		"an instance without a description keeps its key": {
			[]identityPage{loser, {first, "shared", ""}},
			[]string{loser.qualifiedName(), "shared"}},
	} {
		t.Run(name, func(t *testing.T) {
			followed := map[life.InstanceID]*driverPage{}
			var pages []*driverPage
			for rank, instance := range tc.pages {
				description := describedPage{err: errors.New("no description")}
				if instance.contributor != "" {
					description = describedPage{document: contributedBy(t, document, runtimecontrol.DriverID(instance.contributor))}
				}
				page := &driverPage{describer: description, kind: instance.kind, key: driver.InstanceKey(instance.key), rank: rank}
				followed[instance.ref().ID()], pages = page, append(pages, page)
			}
			identities := newDriverPageIdentities(followed, portalIndex(t))
			// The last instance publishes first, and each one twice.
			for range 2 {
				for i := len(pages) - 1; i >= 0; i-- {
					described := tc.pages[i].contributor
					if described == "" {
						described = tc.pages[i].key
					}
					if got := identities.contributor(pages[i], described, contributionv1.MaxManifestBytes); got != tc.want[i] {
						t.Errorf("%s contributes as %q, want %q", pages[i].ref(), got, tc.want[i])
					}
				}
			}
		})
	}
}

// TestDriverPageIdentityOfAChangedDescription: a replacement may describe
// another contributor. It takes none that belongs to another instance, and the
// one it leaves is not given away.
func TestDriverPageIdentityOfAChangedDescription(t *testing.T) {
	document := recordedDriverPageDocument(t, managedChargerID)
	page := func(key string, rank int) *driverPage {
		return &driverPage{describer: describedPage{document: contributedBy(t, document, runtimecontrol.DriverID(key))}, kind: firstDriverKind, key: driver.InstanceKey(key), rank: rank}
	}
	east, west := page("east", 0), page("west", 1)
	identities := newDriverPageIdentities(map[life.InstanceID]*driverPage{east.ref().ID(): east, west.ref().ID(): west}, portalIndex(t))
	for _, step := range []struct {
		page            *driverPage
		described, want string
	}{
		{west, "east", string(west.ref().ID())},
		{east, "west", string(east.ref().ID())},
		{east, "roof", "roof"},
		{west, "roof", string(west.ref().ID())},
		{west, "west", "west"},
		{east, "east", "east"},
	} {
		if got := identities.contributor(step.page, step.described, contributionv1.MaxManifestBytes); got != step.want {
			t.Errorf("%s describes %q and contributes as %q, want %q", step.page.ref(), step.described, got, step.want)
		}
	}
}

// TestDriverPageIdentityOfFullManifests: a page whose manifest has the largest
// size and that loses its name gets one that keeps the manifest admissible, also
// where a single byte is left for it and there are as many pages as characters
// that take one byte in a manifest, the space and the delete character included.
func TestDriverPageIdentityOfFullManifests(t *testing.T) {
	for _, described := range []string{"s", "shared"} {
		t.Run(described, func(t *testing.T) {
			index := portalIndex(t)
			full := fullDocument(t, contributedBy(t, recordedDriverPageDocument(t, managedChargerID), runtimecontrol.DriverID(described)))
			followed := map[life.InstanceID]*driverPage{}
			for rank := range 91 {
				page := &driverPage{describer: describedPage{document: full}, kind: firstDriverKind, key: driver.InstanceKey(fmt.Sprintf("page-%d", rank)), rank: rank}
				followed[page.ref().ID()] = page
			}
			identities, names := newDriverPageIdentities(followed, index), map[string]bool{}
			for _, page := range followed {
				manifest, err := page.manifest()
				if err != nil {
					t.Fatal(err)
				}
				name := identities.contributor(page, described, contributorRoom(manifest))
				if again := identities.contributor(page, described, contributorRoom(manifest)); again != name {
					t.Errorf("%s contributes as %q and then as %q", page.ref(), name, again)
				}
				if (name == described) != (page.rank == 0) || names[name] {
					t.Errorf("%s contributes as %q", page.ref(), name)
				}
				names[name] = true
				manifest.Contributor.DriverID = name
				if _, err := contributionv1.CanonicalDigest(manifest, describedIndex{index}); err != nil {
					t.Errorf("%s as %q: %v", page.ref(), name, err)
				}
			}
		})
	}
}

// TestDriverPageIdentityOfFullManifestsAfterARefusal: there are as many valid
// pages as names of one byte, and one page more that is refused at its first
// publication. Every valid page gets a name that keeps its manifest admissible,
// whichever page is refused and whether the page without a name was tried before
// the refusal or not.
func TestDriverPageIdentityOfFullManifestsAfterARefusal(t *testing.T) {
	const described, count = "s", 92
	index := portalIndex(t)
	full := fullDocument(t, contributedBy(t, recordedDriverPageDocument(t, managedChargerID), described))
	for _, refused := range []int{0, 44} {
		for _, tried := range []bool{false, true} {
			t.Run(fmt.Sprintf("page %d, last page tried before %t", refused, tried), func(t *testing.T) {
				followed := map[life.InstanceID]*driverPage{}
				var pages []*driverPage
				for rank := range count {
					page := &driverPage{describer: describedPage{document: full}, kind: firstDriverKind, key: driver.InstanceKey(fmt.Sprintf("page-%d", rank)), rank: rank}
					followed[page.ref().ID()], pages = page, append(pages, page)
				}
				identities := newDriverPageIdentities(followed, index)
				manifest, err := pages[0].manifest()
				if err != nil {
					t.Fatal(err)
				}
				room, last := contributorRoom(manifest), pages[count-1]
				if tried {
					if name := identities.contributor(last, described, room); encodedLength(name) <= room {
						t.Fatalf("the last page contributes as %q before the refusal", name)
					}
					identities.refused(last)
				}
				identities.refused(pages[refused])
				if !identities.retry() || identities.retry() {
					t.Error("the page without a name is not tried again exactly once")
				}
				names := map[string]bool{}
				for rank, page := range pages {
					if rank == refused {
						continue
					}
					name := identities.contributor(page, described, room)
					if encodedLength(name) > room || names[name] {
						t.Errorf("%s contributes as %q", page.ref(), name)
					}
					names[name] = true
				}
			})
		}
	}
}

// TestDriverPageIdentityGivesUpAReservedKey: a page that reserved its key, had
// it as a generated name and never published it gives it up once it describes
// another name. It does not contribute under that key again while another page
// holds it.
func TestDriverPageIdentityGivesUpAReservedKey(t *testing.T) {
	index := portalIndex(t)
	document := contributedBy(t, recordedDriverPageDocument(t, managedChargerID), "s")
	first := &driverPage{describer: describedPage{document: document}, kind: firstDriverKind, key: "first", rank: 0}
	holder := &driverPage{describer: describedPage{err: errors.New("no description")}, kind: firstDriverKind, key: "k", rank: 1}
	other := &driverPage{describer: describedPage{document: document}, kind: secondDriverKind, key: "other", rank: 2}
	identities := newDriverPageIdentities(map[life.InstanceID]*driverPage{first.ref().ID(): first, holder.ref().ID(): holder, other.ref().ID(): other}, index)
	describe := func(page *driverPage, described string, room int) string {
		page.described = described
		page.contributor = identities.contributor(page, described, room)
		identities.changed(page)
		return page.contributor
	}
	holder.generated = "k" // A short name can be the key that the page reserves.
	if got := describe(holder, "s", 1); got != "k" {
		t.Fatalf("the page contributes as %q before the change", got)
	}
	identities.refused(holder)
	if got := describe(holder, "later", contributionv1.MaxManifestBytes); got != "later" {
		t.Fatalf("the page contributes as %q", got)
	}
	if got := describe(other, "k", contributionv1.MaxManifestBytes); got != "k" {
		t.Errorf("the key that was given up is not free: %q", got)
	}
	if got := describe(holder, "s", 1); got == "k" || encodedLength(got) != 1 {
		t.Errorf("the page contributes as %q while another page holds its key", got)
	}
}

// identityDriver is an ordinary driver of one kind whose instances each publish
// a charge counter and describe a page.
type identityDriver struct {
	*scriptedDrivers
	kind      driver.DriverKind
	mu        sync.Mutex
	documents map[driver.InstanceKey][]byte
}

func (d *identityDriver) Descriptor() driver.Descriptor {
	return driver.Descriptor{Kinds: []driver.DriverKind{d.kind}}
}

func (d *identityDriver) Plan(config driver.Config) ([]driver.InstancePlan, error) {
	return []driver.InstancePlan{{Driver: d.kind, Instance: driver.InstanceKey(config.Instance)}}, nil
}

func (d *identityDriver) PortalContribution(key driver.InstanceKey) ([]byte, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if document := d.documents[key]; document != nil {
		return document, nil
	}
	return nil, errors.New("this instance has no Portal description")
}

func (d *identityDriver) describe(key driver.InstanceKey, document []byte) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.documents[key] = document
}

// identityHost is a started host with one driver for each kind.
type identityHost struct {
	host          *gatewayHost
	pages         []identityPage
	drivers       map[driver.DriverKind]*identityDriver
	contributions *gatewayPortalCatalogContributions
	catalog       http.Handler
	stop          func()
}

// identityContext and identityJoules are the resource context and the counter
// of the page at one place of the configuration.
func identityContext(place int) string { return fmt.Sprintf("resource:page.%d", place) }
func identityJoules(place int) string  { return fmt.Sprintf("%d1", place+3) }

func identityDocument(t *testing.T, place int, contributor string) []byte {
	t.Helper()
	var manifest contributionv1.Manifest
	if err := json.Unmarshal(contributedBy(t, recordedDriverPageDocument(t, managedChargerID), runtimecontrol.DriverID(contributor)), &manifest); err != nil {
		t.Fatal(err)
	}
	for i := range manifest.Groups {
		manifest.Groups[i].ResourceContext = identityContext(place)
	}
	document, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	return document
}

func openIdentityHost(t *testing.T, pages ...identityPage) *identityHost {
	t.Helper()
	return openIdentityHostOn(t, "", pages...)
}

// openIdentityHostOn configures one asset for all instances if asset names one.
func openIdentityHostOn(t *testing.T, asset string, pages ...identityPage) *identityHost {
	t.Helper()
	h := &identityHost{pages: pages, drivers: map[driver.DriverKind]*identityDriver{}}
	var records []gatewayHostInstance
	for place, page := range pages {
		drivers := h.drivers[page.kind]
		if drivers == nil {
			drivers = &identityDriver{kind: page.kind, documents: map[driver.InstanceKey][]byte{}, scriptedDrivers: &scriptedDrivers{
				surfaceDriverFactory: newSurfaceDriverFactory(false), starts: map[runtimecontrol.DriverID]func(context.Context, driver.Session) error{}}}
			h.drivers[page.kind] = drivers
		}
		if page.contributor != "" {
			drivers.documents[page.ref().Instance] = identityDocument(t, place, page.contributor)
		}
		drivers.starts[runtimecontrol.DriverID(page.key)] = func(ctx context.Context, session driver.Session) (err error) {
			defer func() {
				if err != nil {
					drivers.fail(err)
				}
			}()
			resource := identityContext(place)
			if err := drivers.publish(ctx, session, &surfaceInstanceState{key: driver.InstanceKey(identityContext(place)), resourceID: resource}); err != nil {
				return err
			}
			station := semreg.ResourceID("resource:surface:station:" + identityContext(place))
			fact, evidence := feederCounter(station, time.Now().Add(-time.Second), identityJoules(place), 1), []semreg.EvidenceRef{surfaceEvidence(string(station))}
			return commitFeeder(ctx, session, semreg.PublicationBatch{ObservedAt: fact.Times.ReceivedAt, FactUpserts: []semreg.FactCandidate{fact},
				BindingUpserts:      []semreg.NativeBinding{{BindingID: *fact.BindingID, NativeResource: evidence[0], State: semreg.BindingCurrent, Revision: "1"}},
				IdentityLinkUpserts: []semreg.IdentityLink{{BindingID: *fact.BindingID, Resource: &station, State: semreg.LinkQualified, Basis: evidence, Revision: "1"}}})
		}
		records = append(records, gatewayHostInstance{Kind: string(page.kind), Instance: page.key, Enabled: true, statusID: declaredHostStatusID(page.ref()), asset: asset})
	}
	h.host = openPlannedHostForTest(t, records, h.factories()...)
	if err := h.host.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	for place := range pages {
		h.settled(t, place, life.ObservedRunning, nil)
	}
	return h
}

func (h *identityHost) factories() []driver.Factory {
	var factories []driver.Factory
	for _, kind := range slices.Sorted(maps.Keys(h.drivers)) {
		factories = append(factories, h.drivers[kind])
	}
	return factories
}

func (h *identityHost) follow(t *testing.T) {
	t.Helper()
	h.contributions, h.stop = followedPages(t, h.host, h.factories()...)
	source := newGatewayPortalCatalogSource(h.contributions)
	t.Cleanup(resetGatewayComposedSurfaces)
	bindGatewayComposedSurfaces(h.host, source)
	h.catalog = newPortalCatalogV1Handler(source)
}

// settled waits until one instance is in a state and reached holds for it.
func (h *identityHost) settled(t *testing.T, place int, state life.ObservedState, reached func(life.Status) bool) {
	t.Helper()
	page := h.pages[place]
	for deadline := time.Now().Add(time.Minute); ; time.Sleep(time.Millisecond) {
		status, err := h.host.site.Snapshot(page.ref())
		if err == nil && status.ObservedState == state && (reached == nil || reached(status)) {
			return
		}
		if failure := h.drivers[page.kind].failure(); failure != nil || time.Now().After(deadline) {
			t.Fatalf("%s is not %s: %+v, %v, %v", page.ref(), state, status, err, failure)
		}
	}
}

// decide changes one instance and waits until the host has done so.
func (h *identityHost) decide(t *testing.T, place int, method life.Method) {
	t.Helper()
	ref := h.pages[place].ref()
	before, err := h.host.site.Snapshot(ref)
	if err != nil {
		t.Fatal(err)
	}
	m06Wait(t, func() bool {
		_, err := h.host.site.SetDesired(t.Context(), ref, method, before.DesiredRevision)
		// The previous change can still be settling.
		if refusal := new(life.Refusal); errors.As(err, &refusal) && refusal.Code == life.RefusalTransitionBusy {
			return false
		}
		if err != nil {
			t.Fatalf("%s of %s: %v", method, ref, err)
		}
		return true
	})
	if method == life.MethodStop {
		h.settled(t, place, life.ObservedStopped, nil)
		return
	}
	h.settled(t, place, life.ObservedRunning, func(status life.Status) bool {
		return status.Epoch != before.Epoch || status.Generation != before.Generation
	})
}

// manifest is the description that the driver gives for one instance now.
func (h *identityHost) manifest(t *testing.T, place int) contributionv1.Manifest {
	t.Helper()
	document, err := h.drivers[h.pages[place].kind].PortalContribution(h.pages[place].ref().Instance)
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := contributionv1.Decode(document)
	if err != nil {
		t.Fatal(err)
	}
	return manifest
}

// published returns the accepted page of a contributor.
func (h *identityHost) published(contributor string) contributionv1.AcceptedDescriptor {
	for _, accepted := range h.contributions.snapshot().Accepted {
		if accepted.Key.DriverID == contributor {
			return accepted
		}
	}
	return contributionv1.AcceptedDescriptor{}
}

// served waits until the catalog holds exactly the wanted pages, by place in
// the configuration, and each has the row and the value of its own instance in
// the current epoch of that instance.
func (h *identityHost) served(t *testing.T, want map[int]string) {
	t.Helper()
	var problem string
	deadline := time.Now().Add(time.Minute)
	for {
		if problem = h.differs(t, want); problem == "" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal(problem)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (h *identityHost) differs(t *testing.T, want map[int]string) string {
	t.Helper()
	recorder := httptest.NewRecorder()
	h.catalog.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/graphql/portal/v1", strings.NewReader(`{"operationName":"PortalCatalogV1","variables":{}}`)))
	var reply struct {
		Data struct {
			Catalog *catalogv1.Catalog `json:"portalCatalogV1"`
		} `json:"data"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &reply); err != nil || reply.Data.Catalog == nil {
		return fmt.Sprintf("catalog: status %d, body %s, %v", recorder.Code, recorder.Body, err)
	}
	catalog := reply.Data.Catalog
	var contributors []string
	for _, descriptor := range catalog.Descriptors {
		contributors = append(contributors, descriptor.DriverID)
	}
	slices.Sort(contributors)
	if wanted := slices.Sorted(maps.Values(want)); !slices.Equal(contributors, wanted) || len(catalog.Resources) != len(want) || len(catalog.Quarantines) != 0 {
		return fmt.Sprintf("the catalog serves %q with %d rows and %d quarantines, want %q", contributors, len(catalog.Resources), len(catalog.Quarantines), wanted)
	}
	for place, contributor := range want {
		at := slices.IndexFunc(catalog.Resources, func(row catalogv1.Resource) bool { return row.ID == identityContext(place) })
		if at < 0 {
			return fmt.Sprintf("no row of page %d", place)
		}
		row, ref := catalog.Resources[at], h.pages[place].ref()
		status, err := h.host.site.Snapshot(ref)
		if err != nil {
			t.Fatal(err)
		}
		var snapshot semreg.Snapshot
		if err := json.Unmarshal(row.Source.Snapshot, &snapshot); err != nil {
			t.Fatal(err)
		}
		value := factValues(t, snapshot)["evse.energy.station_lifetime_charged"]
		if row.ContributionDriverID != contributor || row.Source.AssetID != string(h.host.declarations.assets.of(ref)) ||
			row.Source.SourceEpoch != string(status.Epoch) || !strings.Contains(value, `"coefficient":"`+identityJoules(place)+`"`) {
			return fmt.Sprintf("page %d: row of %q on %s in %s with value %s", place, row.ContributionDriverID, row.Source.AssetID, row.Source.SourceEpoch, value)
		}
	}
	return ""
}

// TestHostedPagesThatDescribeOneContributor: two instances describe one
// contributor. The catalog serves both pages with their values in both orders
// of the configuration. A stop, a start or a replacement of either instance
// leaves the publication of the other as it was, and every page keeps its
// contributor.
func TestHostedPagesThatDescribeOneContributor(t *testing.T) {
	long := strings.Repeat("k", 200)
	derived, literal := identityPage{firstDriverKind, long, shortenedKey(long)}, identityPage{secondDriverKind, shortenedKey(long), shortenedKey(long)}
	fallback := string(declaredHostStatusID(derived.ref()))
	one, other := identityPage{firstDriverKind, "south", "shared"}, identityPage{secondDriverKind, "north", "shared"}
	equal, twin := identityPage{firstDriverKind, "primary", "primary"}, identityPage{secondDriverKind, "primary", "primary"}
	for name, tc := range map[string]struct {
		pages []identityPage
		want  []string
		// changed instances are stopped, started and replaced.
		changed []int
	}{
		"distinct keys":             {[]identityPage{one, other}, []string{"shared", other.qualifiedName()}, []int{0, 1}},
		"distinct keys, reversed":   {[]identityPage{other, one}, []string{"shared", one.qualifiedName()}, nil},
		"derived before literal":    {[]identityPage{derived, literal}, []string{fallback, literal.key}, []int{0, 1}},
		"literal before derived":    {[]identityPage{literal, derived}, []string{literal.key, fallback}, nil},
		"equal keys":                {[]identityPage{equal, twin}, []string{"primary", twin.qualifiedName()}, []int{0, 1}},
		"equal keys, reversed":      {[]identityPage{twin, equal}, []string{"primary", equal.qualifiedName()}, nil},
		"names that do not collide": {[]identityPage{{firstDriverKind, long, shortenedKey(long)}, {secondDriverKind, "north", "north"}}, []string{shortenedKey(long), "north"}, nil},
	} {
		t.Run(name, func(t *testing.T) {
			logged := capturePageLog(t)
			h := openIdentityHost(t, tc.pages...)
			h.follow(t)
			both := map[int]string{0: tc.want[0], 1: tc.want[1]}
			h.served(t, both)
			for _, changed := range tc.changed {
				kept := 1 - changed
				before := h.published(tc.want[kept])
				generation := h.published(tc.want[changed]).Generation
				h.decide(t, changed, life.MethodStop)
				h.served(t, map[int]string{kept: tc.want[kept]})
				h.decide(t, changed, life.MethodStart)
				h.served(t, both)
				h.decide(t, changed, life.MethodRestart)
				h.served(t, both)
				if after := h.published(tc.want[changed]).Generation; after <= generation {
					t.Errorf("the replaced page has generation %d after %d", after, generation)
				}
				if after := h.published(tc.want[kept]); after.Generation != before.Generation || after.Digest != before.Digest {
					t.Errorf("page of %q: generation %d, was %d", tc.want[kept], after.Generation, before.Generation)
				}
			}
			if strings.Contains(logged.String(), "portal page not published") {
				t.Errorf("log:\n%s", logged.String())
			}
			h.stop()
			h.served(t, nil)
		})
	}
}

// TestHostedPageContributorIgnoresTheStartOrder: an instance that is stopped,
// or that gives no description yet, when the pages are first published keeps
// the contributor the configuration gives it.
func TestHostedPageContributorIgnoresTheStartOrder(t *testing.T) {
	other := identityPage{secondDriverKind, "north", "shared"}
	t.Run("stopped", func(t *testing.T) {
		h := openIdentityHost(t, identityPage{firstDriverKind, "south", "shared"}, other)
		h.decide(t, 0, life.MethodStop)
		h.follow(t)
		h.served(t, map[int]string{1: other.qualifiedName()})
		h.decide(t, 0, life.MethodStart)
		h.served(t, map[int]string{0: "shared", 1: other.qualifiedName()})
	})
	t.Run("without a description", func(t *testing.T) {
		h := openIdentityHost(t, identityPage{firstDriverKind, "shared", ""}, other)
		h.follow(t)
		h.served(t, map[int]string{1: other.qualifiedName()})
		h.drivers[firstDriverKind].describe("shared", identityDocument(t, 0, "shared"))
		h.decide(t, 0, life.MethodRestart)
		h.served(t, map[int]string{0: "shared", 1: other.qualifiedName()})
	})
}

// TestHostedPageThatDescribesItsGeneratedNameKeepsIt: an instance that is
// first published after it describes the name the host had generated for it
// holds that name. A third instance that describes it later gets another one.
func TestHostedPageThatDescribesItsGeneratedNameKeepsIt(t *testing.T) {
	south, north := identityPage{firstDriverKind, "south", "shared"}, identityPage{secondDriverKind, "north", "shared"}
	third := identityPage{firstDriverKind, "third", "third"}
	h := openIdentityHost(t, south, north, third)
	h.decide(t, 1, life.MethodStop)
	h.decide(t, 2, life.MethodStop)
	h.follow(t)
	h.served(t, map[int]string{0: "shared"})
	h.drivers[north.kind].describe("north", identityDocument(t, 1, north.qualifiedName()))
	h.decide(t, 1, life.MethodStart)
	h.served(t, map[int]string{0: "shared", 1: north.qualifiedName()})
	kept := h.published(north.qualifiedName())
	h.drivers[third.kind].describe("third", identityDocument(t, 2, north.qualifiedName()))
	h.decide(t, 2, life.MethodStart)
	h.served(t, map[int]string{0: "shared", 1: north.qualifiedName(), 2: third.qualifiedName()})
	if after := h.published(north.qualifiedName()); after.Generation != kept.Generation || after.Digest != kept.Digest {
		t.Errorf("the page has generation %d, was %d", after.Generation, kept.Generation)
	}
}

// TestHostedPageThatChangesItsDescriptionPassesItsNameOn: an instance that
// describes another name at its first publication gives up the one it was
// assigned, also where that is its key. The page that still describes the name
// moves to it.
func TestHostedPageThatChangesItsDescriptionPassesItsNameOn(t *testing.T) {
	north := identityPage{secondDriverKind, "north", "shared"}
	for name, holder := range map[string]identityPage{
		"described name":            {firstDriverKind, "south", "shared"},
		"key":                       {firstDriverKind, "shared", "shared"},
		"key without a description": {firstDriverKind, "shared", ""},
	} {
		t.Run(name, func(t *testing.T) {
			h := openIdentityHost(t, holder, north)
			h.decide(t, 0, life.MethodStop)
			h.follow(t)
			h.served(t, map[int]string{1: north.qualifiedName()})
			h.drivers[holder.kind].describe(holder.ref().Instance, identityDocument(t, 0, "later"))
			h.decide(t, 0, life.MethodStart)
			h.served(t, map[int]string{0: "later", 1: "shared"})
			h.decide(t, 0, life.MethodRestart)
			h.served(t, map[int]string{0: "later", 1: "shared"})
		})
	}
	t.Run("remaining literal key before derived name", func(t *testing.T) {
		holder := identityPage{firstDriverKind, "shared", "shared"}
		literal := identityPage{secondDriverKind, "shared", "shared"}
		h := openIdentityHost(t, north, holder, literal)
		h.decide(t, 1, life.MethodStop)
		h.follow(t)
		h.served(t, map[int]string{0: north.qualifiedName(), 2: literal.qualifiedName()})
		kept := h.published(north.qualifiedName())
		h.drivers[holder.kind].describe(holder.ref().Instance, identityDocument(t, 1, "later"))
		h.decide(t, 1, life.MethodStart)
		m06Wait(t, func() bool { return h.published("shared").Generation != 0 })
		if got := h.published("shared").Manifest.Groups[0].ResourceContext; got != identityContext(2) {
			t.Fatalf("shared names %q, want the remaining literal page %q", got, identityContext(2))
		}
		h.served(t, map[int]string{0: north.qualifiedName(), 1: "later", 2: "shared"})
		if after := h.published(north.qualifiedName()); after.Generation != kept.Generation || after.Digest != kept.Digest {
			t.Errorf("the derived page changed from generation %d to %d", kept.Generation, after.Generation)
		}
	})
}

// TestHostedPageWithAnInvalidContributorIsRefused: the host does not repair an
// identifier the contract refuses, also where two instances describe it, and
// the page of another instance stays.
func TestHostedPageWithAnInvalidContributorIsRefused(t *testing.T) {
	logged := capturePageLog(t)
	invalid := strings.Repeat("k", 129)
	h := openIdentityHost(t, identityPage{firstDriverKind, invalid, invalid}, identityPage{secondDriverKind, invalid, invalid}, identityPage{secondDriverKind, "north", "north"})
	h.follow(t)
	h.served(t, map[int]string{2: "north"})
	m06Wait(t, func() bool { return strings.Count(logged.String(), "invalid contributor.driver_id") == 2 })
	h.served(t, map[int]string{2: "north"})
}

// TestHostedPageWithARefusedDescriptionTakesNoContributor: a manifest the
// contract refuses gives its instance no name that another page describes,
// neither before the first publication nor as a replacement.
func TestHostedPageWithARefusedDescriptionTakesNoContributor(t *testing.T) {
	logged := capturePageLog(t)
	south, north := identityPage{firstDriverKind, "south", "shared"}, identityPage{secondDriverKind, "north", "shared"}
	h := openIdentityHost(t, south, north)
	first, second := h.drivers[firstDriverKind], h.drivers[secondDriverKind]
	first.describe("south", changedDocument(t, identityDocument(t, 0, "shared"), unsupportedContract))
	h.follow(t)
	h.served(t, map[int]string{1: "shared"})
	m06Wait(t, func() bool { return strings.Contains(logged.String(), "unsupported contract") })

	first.describe("south", changedDocument(t, identityDocument(t, 0, "later"), unsupportedContract))
	h.decide(t, 0, life.MethodRestart)
	m06Wait(t, func() bool { return strings.Count(logged.String(), "unsupported contract") == 2 })
	second.describe("north", identityDocument(t, 1, "later"))
	h.decide(t, 1, life.MethodRestart)
	h.served(t, map[int]string{1: "later"})

	first.describe("south", identityDocument(t, 0, "later"))
	h.decide(t, 0, life.MethodRestart)
	h.served(t, map[int]string{0: south.qualifiedName(), 1: "later"})
}

// TestHostedPagesOfTheLargestSizeShareAContributor: a collision does not cost
// a page of the largest admitted size its publication.
func TestHostedPagesOfTheLargestSizeShareAContributor(t *testing.T) {
	h := openIdentityHost(t, identityPage{firstDriverKind, "south", "shared"}, identityPage{secondDriverKind, "north", "shared"})
	for place, page := range h.pages {
		h.drivers[page.kind].describe(page.ref().Instance, fullDocument(t, identityDocument(t, place, "shared")))
	}
	h.follow(t)
	m06Wait(t, func() bool { return len(h.contributions.snapshot().Accepted) == 2 })
	names := map[int]string{0: "shared"}
	for _, accepted := range h.contributions.snapshot().Accepted {
		if accepted.Key.DriverID != "shared" {
			names[1] = accepted.Key.DriverID
		}
	}
	h.served(t, names)
	h.decide(t, 0, life.MethodStop)
	h.served(t, map[int]string{1: names[1]})
	h.decide(t, 0, life.MethodStart)
	h.served(t, names)
}

// danglingMember adds a diagnostic of a native member that no instance
// registers. This is known only once the instance runs.
func danglingMember(manifest *contributionv1.Manifest) {
	manifest.Diagnostics = append(manifest.Diagnostics, contributionv1.Diagnostic{ID: "absent", Group: manifest.Groups[0].ID,
		Label: contributionv1.Label{Key: "absent", Default: "Absent"}, MemberID: "absent", Kind: "field", Order: contributionv1.MaxOrder})
}

// TestHostedPageRefusedAtPublicationPassesItsNameOn: a page that is refused for
// a member its running instance does not register does not keep the described
// name from the page that can be admitted, in either order of the starts.
func TestHostedPageRefusedAtPublicationPassesItsNameOn(t *testing.T) {
	south, north := identityPage{firstDriverKind, "south", "shared"}, identityPage{secondDriverKind, "north", "shared"}
	for _, late := range []bool{false, true} {
		t.Run(fmt.Sprintf("refused page starts late %t", late), func(t *testing.T) {
			logged := capturePageLog(t)
			h := openIdentityHost(t, south, north)
			first := h.drivers[firstDriverKind]
			first.describe("south", changedDocument(t, identityDocument(t, 0, "shared"), danglingMember))
			if late {
				h.decide(t, 0, life.MethodStop)
			}
			h.follow(t)
			if late {
				h.served(t, map[int]string{1: north.qualifiedName()})
				h.decide(t, 0, life.MethodStart)
			}
			m06Wait(t, func() bool { return strings.Contains(logged.String(), "dangling native diagnostic") })
			h.served(t, map[int]string{1: "shared"})

			// The name now belongs to the page that published it.
			kept := h.published("shared")
			first.describe("south", identityDocument(t, 0, "shared"))
			h.decide(t, 0, life.MethodRestart)
			h.served(t, map[int]string{0: south.qualifiedName(), 1: "shared"})
			if after := h.published("shared"); after.Generation != kept.Generation || after.Digest != kept.Digest {
				t.Errorf("the other page has generation %d, was %d", after.Generation, kept.Generation)
			}
		})
	}
}

// TestHostedPageRefusedAsAReplacementKeepsItsName: a name that was published
// does not pass on when a replacement is refused.
func TestHostedPageRefusedAsAReplacementKeepsItsName(t *testing.T) {
	logged := capturePageLog(t)
	south, north := identityPage{firstDriverKind, "south", "shared"}, identityPage{secondDriverKind, "north", "shared"}
	h := openIdentityHost(t, south, north)
	h.follow(t)
	h.served(t, map[int]string{0: "shared", 1: north.qualifiedName()})
	first := h.drivers[firstDriverKind]
	first.describe("south", changedDocument(t, identityDocument(t, 0, "shared"), danglingMember))
	h.decide(t, 0, life.MethodRestart)
	m06Wait(t, func() bool { return strings.Contains(logged.String(), "dangling native diagnostic") })
	h.served(t, map[int]string{1: north.qualifiedName()})
	first.describe("south", identityDocument(t, 0, "shared"))
	h.decide(t, 0, life.MethodRestart)
	h.served(t, map[int]string{0: "shared", 1: north.qualifiedName()})
}

// TestHostedPageOfOneVersionKeepsItsContributor: a replacement that changes the
// content but not the version is not admitted under another generated name, also
// where its size asks for a shorter name or allows a longer one. A new version
// is admitted.
func TestHostedPageOfOneVersionKeepsItsContributor(t *testing.T) {
	south, north := identityPage{firstDriverKind, "south", "shared"}, identityPage{secondDriverKind, "north", "shared"}
	small := identityDocument(t, 1, "shared")
	full := fullDocument(t, small)
	for name, tc := range map[string]struct {
		before, after []byte
		refusal       string
	}{
		"larger":  {small, full, "manifest exceeds"},
		"smaller": {full, small, "manifest digest conflicts"},
	} {
		t.Run(name, func(t *testing.T) {
			logged := capturePageLog(t)
			h := openIdentityHost(t, south, north)
			second := h.drivers[secondDriverKind]
			second.describe("north", tc.before)
			h.follow(t)
			m06Wait(t, func() bool { return len(h.contributions.snapshot().Accepted) == 2 })
			second.describe("north", tc.after)
			h.decide(t, 1, life.MethodRestart)
			m06Wait(t, func() bool { return strings.Contains(logged.String(), tc.refusal) })
			if accepted := h.contributions.snapshot().Accepted; len(accepted) != 1 || accepted[0].Key.DriverID != "shared" {
				t.Fatalf("%d pages are accepted beside the refused one", len(accepted)-1)
			}
			// The version keeps its length, and so does the document.
			second.describe("north", changedDocument(t, tc.after, func(manifest *contributionv1.Manifest) {
				last := len(manifest.ManifestVersion) - 1
				manifest.ManifestVersion = manifest.ManifestVersion[:last] + string(manifest.ManifestVersion[last]+1)
			}))
			h.decide(t, 1, life.MethodRestart)
			m06Wait(t, func() bool { return len(h.contributions.snapshot().Accepted) == 2 })
		})
	}
}

// TestHostedPageRefusedWhileAnotherIsStoppedPassesItsNameOn: the page that
// inherits the described name was published under a generated one and is stopped
// at the refusal. It takes the described name at its next start. Changed content
// of the published version is still refused.
func TestHostedPageRefusedWhileAnotherIsStoppedPassesItsNameOn(t *testing.T) {
	south, north := identityPage{firstDriverKind, "south", "shared"}, identityPage{secondDriverKind, "north", "shared"}
	open := func(t *testing.T) (*identityHost, *pageLog) {
		logged := capturePageLog(t)
		h := openIdentityHost(t, south, north)
		h.drivers[firstDriverKind].describe("south", changedDocument(t, identityDocument(t, 0, "shared"), danglingMember))
		h.decide(t, 0, life.MethodStop)
		h.follow(t)
		h.served(t, map[int]string{1: north.qualifiedName()})
		h.decide(t, 1, life.MethodStop)
		h.served(t, nil)
		h.decide(t, 0, life.MethodStart)
		m06Wait(t, func() bool { return strings.Contains(logged.String(), "dangling native diagnostic") })
		return h, logged
	}
	t.Run("same content", func(t *testing.T) {
		h, _ := open(t)
		h.decide(t, 1, life.MethodStart)
		h.served(t, map[int]string{1: "shared"})
		h.decide(t, 1, life.MethodRestart)
		h.served(t, map[int]string{1: "shared"})
		h.drivers[firstDriverKind].describe("south", identityDocument(t, 0, "shared"))
		h.decide(t, 0, life.MethodRestart)
		h.served(t, map[int]string{0: south.qualifiedName(), 1: "shared"})
	})
	t.Run("the refused page returns first", func(t *testing.T) {
		h, _ := open(t)
		h.drivers[firstDriverKind].describe("south", identityDocument(t, 0, "shared"))
		h.decide(t, 0, life.MethodRestart)
		h.served(t, map[int]string{0: south.qualifiedName()})
		h.decide(t, 1, life.MethodStart)
		h.served(t, map[int]string{0: south.qualifiedName(), 1: "shared"})
	})
	t.Run("changed content", func(t *testing.T) {
		h, logged := open(t)
		changed := changedDocument(t, identityDocument(t, 1, "shared"), func(manifest *contributionv1.Manifest) {
			manifest.Groups[0].Label.Default += " changed"
		})
		h.drivers[secondDriverKind].describe("north", changed)
		h.decide(t, 1, life.MethodStart)
		m06Wait(t, func() bool { return strings.Contains(logged.String(), "manifest digest conflicts") })
		quarantined := []contributionv1.DescriptorKey{{DriverID: north.qualifiedName(), ManifestID: h.manifest(t, 1).ManifestID, ManifestVersion: h.manifest(t, 1).ManifestVersion}}
		if snapshot := h.contributions.snapshot(); len(snapshot.Accepted) != 0 || !slices.Equal(snapshot.Quarantined, quarantined) {
			t.Fatalf("%d pages are accepted and %v are quarantined, want %v", len(snapshot.Accepted), snapshot.Quarantined, quarantined)
		}
		h.drivers[secondDriverKind].describe("north", changedDocument(t, changed, func(manifest *contributionv1.Manifest) {
			manifest.ManifestVersion += "1"
		}))
		h.decide(t, 1, life.MethodRestart)
		m06Wait(t, func() bool { return h.published("shared").Generation != 0 })
		// The quarantine ends with the generation that was refused.
		h.served(t, map[int]string{1: "shared"})
	})
}

// TestHostedPageQuarantineEndsWithItsInstance: the quarantine of a refused
// replacement lasts until the instance stops, or until the host stops following
// the pages. The page of the other instance stays.
func TestHostedPageQuarantineEndsWithItsInstance(t *testing.T) {
	logged := capturePageLog(t)
	h := openIdentityHost(t, identityPage{firstDriverKind, "south", "south"}, identityPage{secondDriverKind, "north", "north"})
	h.follow(t)
	h.served(t, map[int]string{0: "south", 1: "north"})
	kept := h.published("south")
	h.drivers[secondDriverKind].describe("north", changedDocument(t, identityDocument(t, 1, "north"), func(manifest *contributionv1.Manifest) {
		manifest.Groups[0].Label.Default += " changed"
	}))
	conflicts := func(count int) {
		t.Helper()
		m06Wait(t, func() bool { return strings.Count(logged.String(), "manifest digest conflicts") == count })
		if quarantined := h.contributions.snapshot().Quarantined; len(quarantined) != 1 || quarantined[0].DriverID != "north" {
			t.Fatalf("%v are quarantined", quarantined)
		}
	}
	h.decide(t, 1, life.MethodRestart)
	conflicts(1)
	h.decide(t, 1, life.MethodStop)
	h.served(t, map[int]string{0: "south"})
	if after := h.published("south"); after.Generation != kept.Generation || after.Digest != kept.Digest {
		t.Errorf("the other page has generation %d, was %d", after.Generation, kept.Generation)
	}
	h.decide(t, 1, life.MethodStart)
	conflicts(2)
	h.stop()
	h.served(t, nil)
}

func TestHostedPagePublicationRefusalLeavesDirectContribution(t *testing.T) {
	logged := capturePageLog(t)
	page := identityPage{firstDriverKind, "south", "south"}
	h := openIdentityHost(t, page)
	var err error
	h.contributions, err = newGatewayPortalCatalogContributions()
	if err != nil {
		t.Fatal(err)
	}
	h.contributions.bindHostTree(h.host.site.Tree())
	h.contributions.bindDrivers(h.factories())
	status, err := h.host.site.Snapshot(page.ref())
	if err != nil {
		t.Fatal(err)
	}
	direct := h.manifest(t, 0)
	direct.ManifestID += ".direct"
	owner := contributionv1.DriverGeneration{DriverID: page.contributor, Generation: uint64(status.Generation)}
	if err := h.contributions.PublishGeneration(owner, []contributionv1.Manifest{direct}); err != nil {
		t.Fatal(err)
	}
	kept := h.published(owner.DriverID)
	ctx, cancel := context.WithCancel(t.Context())
	done := h.host.followDriverPages(ctx, h.contributions, h.factories())
	t.Cleanup(func() { cancel(); <-done })
	m06Wait(t, func() bool { return strings.Contains(logged.String(), "descriptor generation replay differs") })
	claim := catalogv1.Claims{DriverID: owner.DriverID, ManifestID: direct.ManifestID, ManifestVersion: direct.ManifestVersion, Digest: kept.Digest}
	if binding, live := h.contributions.actionOwner(claim); !live || binding.ref.Instance != "" {
		t.Errorf("direct action after refused publication: owner=%+v live=%t", binding, live)
	}
	h.decide(t, 0, life.MethodStop)
	cancel()
	<-done
	if after := h.published(owner.DriverID); after.Generation != kept.Generation || after.Key != kept.Key || after.Digest != kept.Digest {
		t.Errorf("the direct contribution changed after hosted stop: got %v at generation %d, want %v at %d", after.Key, after.Generation, kept.Key, kept.Generation)
	}
}

// TestHostedPageWithoutANameIsPublishedAfterARefusal: all short names are held
// when the last page is first tried. A page that is then refused at its first
// publication, with the described name or with a generated one, makes room for
// it without a restart.
func TestHostedPageWithoutANameIsPublishedAfterARefusal(t *testing.T) {
	alphabets := shortAlphabets
	t.Cleanup(func() { shortAlphabets = alphabets })
	shortAlphabets = slices.Clone(alphabets[:1])
	shortAlphabets[0].characters, shortAlphabets[0].digits = "ab", 1
	for _, refused := range []int{0, 1} {
		t.Run(fmt.Sprintf("page %d", refused), func(t *testing.T) {
			logged := capturePageLog(t)
			var pages []identityPage
			for place := range 4 {
				pages = append(pages, identityPage{firstDriverKind, fmt.Sprintf("page-%d", place), "s"})
			}
			h := openIdentityHost(t, pages...)
			for place, page := range pages {
				document := identityDocument(t, place, "s")
				if place == refused {
					document = changedDocument(t, document, danglingMember)
				}
				h.drivers[page.kind].describe(page.ref().Instance, fullDocument(t, document))
			}
			h.decide(t, refused, life.MethodStop)
			h.follow(t)
			m06Wait(t, func() bool {
				return strings.Contains(logged.String(), "manifest exceeds") && len(h.contributions.snapshot().Accepted) == 2
			})
			h.decide(t, refused, life.MethodStart)
			m06Wait(t, func() bool { return len(h.contributions.snapshot().Accepted) == 3 })
			names := map[int]string{}
			for _, accepted := range h.contributions.snapshot().Accepted {
				for place := range pages {
					if accepted.Manifest.Groups[0].ResourceContext == identityContext(place) {
						names[place] = accepted.Key.DriverID
					}
				}
			}
			if slices.Contains(slices.Collect(maps.Keys(names)), refused) || len(names) != 3 {
				t.Fatalf("the pages are published as %v", names)
			}
			h.served(t, names)
		})
	}
}

// TestHostedPageWithoutANameIsPublishedAfterAChange: all short names are held
// when the last page is first tried. A stopped page that then describes another
// name at its first publication makes room for it without a restart, whether it
// held the described name, a generated one or its key.
func TestHostedPageWithoutANameIsPublishedAfterAChange(t *testing.T) {
	alphabets := shortAlphabets
	t.Cleanup(func() { shortAlphabets = alphabets })
	shortAlphabets = slices.Clone(alphabets[:1])
	shortAlphabets[0].characters, shortAlphabets[0].digits = "ab", 1
	for name, tc := range map[string]struct {
		key     string
		changed int
	}{
		"described name": {"page-0", 0},
		"generated name": {"page-0", 1},
		"key":            {"s", 0},
	} {
		t.Run(name, func(t *testing.T) {
			logged := capturePageLog(t)
			pages := []identityPage{{firstDriverKind, tc.key, "s"}}
			for place := 1; place < 4; place++ {
				pages = append(pages, identityPage{firstDriverKind, fmt.Sprintf("page-%d", place), "s"})
			}
			h := openIdentityHost(t, pages...)
			drivers := h.drivers[firstDriverKind]
			for place, page := range pages {
				drivers.describe(page.ref().Instance, fullDocument(t, identityDocument(t, place, "s")))
			}
			h.decide(t, tc.changed, life.MethodStop)
			h.follow(t)
			m06Wait(t, func() bool {
				return strings.Contains(logged.String(), "manifest exceeds") && len(h.contributions.snapshot().Accepted) == 2
			})
			drivers.describe(pages[tc.changed].ref().Instance, fullDocument(t, identityDocument(t, tc.changed, "z")))
			h.decide(t, tc.changed, life.MethodStart)
			m06Wait(t, func() bool { return len(h.contributions.snapshot().Accepted) == len(pages) })
			names := map[int]string{}
			for _, accepted := range h.contributions.snapshot().Accepted {
				for place := range pages {
					if accepted.Manifest.Groups[0].ResourceContext == identityContext(place) {
						names[place] = accepted.Key.DriverID
					}
				}
			}
			if names[tc.changed] != "z" {
				t.Errorf("the pages are published as %v", names)
			}
			h.served(t, names)
		})
	}
}

// identityActionDocument is a page description that only offers the native
// action "pairing" on the resource of its instance.
func identityActionDocument(t *testing.T, place int, page identityPage) []byte {
	t.Helper()
	return changedDocument(t, identityDocument(t, place, page.contributor), func(manifest *contributionv1.Manifest) {
		field := manifest.Fields[0]
		manifest.Fields = []contributionv1.Field{}
		for i := range manifest.Views {
			manifest.Views[i].FieldIDs = []string{}
		}
		manifest.Contributor.NativeContract = contributionv1.NativeContractRef{Owner: string(page.kind), Contract: "schema.test", Version: "1.0.0"}
		manifest.Actions = []contributionv1.Action{{ID: "pairing", Group: field.Group, Label: contributionv1.Label{Key: "page.pairing", Default: "Pairing"},
			NativeMemberID: "pairing", ServiceRef: field.ServiceRef, CapabilityRef: field.CapabilityRef, Order: 1}}
	})
}

// openActionHost starts instances that each register the method "pairing", which
// answers with the reference of its instance. taken returns the instances called
// since it was last used.
func openActionHost(t *testing.T, asset string, pages ...identityPage) (h *identityHost, taken func() []string) {
	t.Helper()
	h = openIdentityHostOn(t, asset, pages...)
	var mu sync.Mutex
	var called []string
	for place, page := range pages {
		drivers := h.drivers[page.kind]
		if drivers.methods == nil {
			drivers.methods = map[runtimecontrol.DriverID]map[string]scriptedMethod{}
		}
		drivers.methods[runtimecontrol.DriverID(page.key)] = map[string]scriptedMethod{"pairing": func(context.Context, driver.Session, []byte) ([]byte, error) {
			mu.Lock()
			defer mu.Unlock()
			called = append(called, page.qualifiedName())
			return []byte(page.qualifiedName()), nil
		}}
		if page.contributor != "" {
			drivers.describe(page.ref().Instance, identityActionDocument(t, place, page))
		}
		// The method is registered at the next start.
		h.decide(t, place, life.MethodRestart)
	}
	return h, func() []string {
		mu.Lock()
		defer mu.Unlock()
		defer func() { called = nil }()
		return called
	}
}

// action reads the catalog and returns the action of one page with a claim on it.
func (h *identityHost) action(t *testing.T, place int, key string) (catalogv1.Action, catalogv1.Claims) {
	t.Helper()
	recorder := httptest.NewRecorder()
	h.catalog.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/graphql/portal/v1", strings.NewReader(`{"operationName":"PortalCatalogV1","variables":{}}`)))
	catalog := portalDecodeCatalog(t, recorder.Body.Bytes())
	action, digest := portalSurfaceActionFor(t, catalog, identityContext(place))
	return action, portalSurfaceClaim(catalog, action, digest, key)
}

// TestHostedActionReachesTheInstanceOfItsPage: a native action runs the method
// of the instance behind the page, whatever contributor the page has, and no
// method of another instance. An instance that contributes under its driver kind
// without a followed page is reached as before.
func TestHostedActionReachesTheInstanceOfItsPage(t *testing.T) {
	name := string(secondDriverKind)
	north := identityPage{secondDriverKind, "north", name}
	reserved := identityPage{firstDriverKind, name, name}
	for label, tc := range map[string]struct {
		asset string
		pages []identityPage
		// stopped is the place of an instance that does not run, or -1.
		stopped int
		// want are the contributors by place. A place without one has no action.
		want map[int]string
		// direct publishes the last page without following it.
		direct bool
	}{
		"name of its driver kind":    {"", []identityPage{{firstDriverKind, "south", "south"}, north}, -1, map[int]string{0: "south", 1: name}, false},
		"reserved by a stopped page": {"", []identityPage{reserved, north}, 0, map[int]string{1: north.qualifiedName()}, false},
		"held by another driver":     {"", []identityPage{reserved, north}, -1, map[int]string{0: name, 1: north.qualifiedName()}, false},
		"held on the same asset":     {"asset:shared", []identityPage{reserved, north}, -1, map[int]string{0: name, 1: north.qualifiedName()}, false},
		"instances of one driver":    {"asset:shared", []identityPage{{secondDriverKind, "south", name}, north}, -1, map[int]string{0: name, 1: `["test.second","north"]`}, false},
		"contributor without a page": {"", []identityPage{{firstDriverKind, "south", "south"}, {secondDriverKind, "north", ""}}, -1, map[int]string{0: "south", 1: name}, true},
	} {
		t.Run(label, func(t *testing.T) {
			h, taken := openActionHost(t, tc.asset, tc.pages...)
			if tc.stopped >= 0 {
				h.decide(t, tc.stopped, life.MethodStop)
			}
			h.follow(t)
			if tc.direct {
				manifest, err := contributionv1.Decode(identityActionDocument(t, 1, north))
				if err != nil {
					t.Fatal(err)
				}
				if err := h.contributions.PublishGeneration(contributionv1.DriverGeneration{DriverID: name, Generation: 1}, []contributionv1.Manifest{manifest}); err != nil {
					t.Fatal(err)
				}
			}
			m06Wait(t, func() bool { return len(h.contributions.snapshot().Accepted) == len(tc.want) })
			for place, contributor := range tc.want {
				action, claim := h.action(t, place, "once")
				if action.ContributionDriverID != contributor {
					t.Errorf("page %d is published as %q, want %q", place, action.ContributionDriverID, contributor)
				}
				request, err := json.Marshal(map[string]any{"operationName": "PortalActionInvokeV1", "variables": map[string]any{"claim": claim}})
				if err != nil {
					t.Fatal(err)
				}
				recorder := httptest.NewRecorder()
				h.catalog.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/graphql/portal/v1", strings.NewReader(string(request))))
				if called, want := taken(), []string{tc.pages[place].qualifiedName()}; !slices.Equal(called, want) || strings.Contains(recorder.Body.String(), `"errors"`) {
					t.Errorf("the action of page %d called %q, want %q: %s", place, called, want, recorder.Body)
				}
			}
		})
	}
}

// TestHostedActionBesideAFieldReachesItsInstance: the row of a page with a field
// and a native action carries the cut that it was read from, so that a claim on
// the action runs until another publication replaces that cut.
func TestHostedActionBesideAFieldReachesItsInstance(t *testing.T) {
	page := identityPage{firstDriverKind, "south", "south"}
	h, taken := openActionHost(t, "", page)
	h.drivers[page.kind].describe(page.ref().Instance, changedDocument(t, identityActionDocument(t, 0, page), func(manifest *contributionv1.Manifest) {
		var described contributionv1.Manifest
		if err := json.Unmarshal(identityDocument(t, 0, page.contributor), &described); err != nil {
			t.Fatal(err)
		}
		manifest.Fields, manifest.Views = described.Fields, described.Views
		manifest.Actions[0].ServiceRef, manifest.Actions[0].CapabilityRef = described.Fields[0].ServiceRef, described.Fields[0].CapabilityRef
	}))
	h.follow(t)
	h.served(t, map[int]string{0: "south"})
	cut := func() string {
		captured, err := h.host.site.Tree().SemanticInput(driver.Filter{}).Capture(t.Context(), driver.Filter{})
		if err != nil {
			t.Fatal(err)
		}
		return string(captured.Ref.CutID)
	}
	invoke := func(claim catalogv1.Claims) string {
		request, err := json.Marshal(map[string]any{"operationName": "PortalActionInvokeV1", "variables": map[string]any{"claim": claim}})
		if err != nil {
			t.Fatal(err)
		}
		recorder := httptest.NewRecorder()
		h.catalog.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/graphql/portal/v1", strings.NewReader(string(request))))
		return recorder.Body.String()
	}
	action, claim := h.action(t, 0, "live")
	if !action.Enabled || claim.Revision != cut() {
		t.Fatalf("enabled=%t with revision %q, want the cut %q", action.Enabled, claim.Revision, cut())
	}
	body := invoke(claim)
	if called := taken(); !slices.Equal(called, []string{page.qualifiedName()}) || strings.Contains(body, `"errors"`) {
		t.Fatalf("the action called %q: %s", called, body)
	}
	_, claim = h.action(t, 0, "superseded")
	h.decide(t, 0, life.MethodRestart)
	if body := invoke(claim); !strings.Contains(body, `"errors"`) || len(taken()) != 0 {
		t.Fatalf("a claim of a superseded cut ran: %s", body)
	}
}

// TestHostedActionNeedsTheLivePageOfItsInstance: a claim on an action runs
// nothing once the page is withdrawn, also while the instance still runs and
// its driver kind is the contributor, nor once another instance or another
// generation is behind the contributor.
func TestHostedActionNeedsTheLivePageOfItsInstance(t *testing.T) {
	name := string(secondDriverKind)
	own, other := identityPage{secondDriverKind, "north", name}, identityPage{firstDriverKind, "south", name}
	h, taken := openActionHost(t, "asset:shared", own, other)
	h.follow(t)
	m06Wait(t, func() bool { return len(h.contributions.snapshot().Accepted) == 2 })
	names := []string{name, other.qualifiedName()}
	invoker, _ := h.contributions.actionAdmission()
	refused := func(what string, action catalogv1.Action, claim catalogv1.Claims) {
		t.Helper()
		claim.IdempotencyKey = what
		if _, err := invoker.Invoke(action, claim); !errors.Is(err, catalogv1.ErrStale) {
			t.Errorf("%s: %v", what, err)
		}
		if called := taken(); len(called) != 0 {
			t.Errorf("%s called %q", what, called)
		}
	}
	runs := func(place int, action catalogv1.Action, claim catalogv1.Claims) {
		t.Helper()
		if _, err := invoker.Invoke(action, claim); err != nil {
			t.Errorf("the live page %d: %v", place, err)
		}
		if called := taken(); !slices.Equal(called, []string{h.pages[place].qualifiedName()}) {
			t.Errorf("the live page %d called %q", place, called)
		}
	}
	binding := func(place int) driverPageInstance {
		h.contributions.pagesMu.RLock()
		defer h.contributions.pagesMu.RUnlock()
		return h.contributions.pages[names[place]]
	}
	bind := func(contributor string, page driverPageInstance) {
		h.contributions.pagesMu.Lock()
		defer h.contributions.pagesMu.Unlock()
		h.contributions.pages[contributor] = page
	}
	for place, contributor := range names {
		action, claim := h.action(t, place, "live")
		page := binding(place)
		generation, epoch := page, page
		generation.generation++
		epoch.epoch += "-changed"
		for what, changed := range map[string]driverPageInstance{"another instance": binding(1 - place), "another generation": generation, "another epoch": epoch} {
			bind(contributor, changed)
			refused(what, action, claim)
		}
		bind(contributor, page)
		runs(place, action, claim)

		before := h.published(contributor).Generation
		h.decide(t, place, life.MethodRestart)
		m06Wait(t, func() bool { return h.published(contributor).Generation > before })
		refused("a replaced instance", action, claim)
		action, claim = h.action(t, place, "replacement")
		runs(place, action, claim)
	}
	var actions []catalogv1.Action
	var claims []catalogv1.Claims
	for place := range names {
		action, claim := h.action(t, place, "withdrawn")
		actions, claims = append(actions, action), append(claims, claim)
	}
	h.stop()
	for place := range names {
		refused("a withdrawn page", actions[place], claims[place])
	}
}

func TestHostedActionNeedsItsPublicationAtDispatch(t *testing.T) {
	for _, change := range []string{"live", "withdrawal", "replacement"} {
		t.Run(change, func(t *testing.T) {
			page := identityPage{firstDriverKind, "south", string(firstDriverKind)}
			h, taken := openActionHost(t, "", page)
			h.follow(t)
			m06Wait(t, func() bool { return h.published(page.contributor).Generation != 0 })
			publication := h.published(page.contributor)
			action, claim := h.action(t, 0, "at-dispatch")
			before, err := h.host.site.Snapshot(page.ref())
			if err != nil {
				t.Fatal(err)
			}
			reached := false
			gatewayNativeDispatchBarrier = func() {
				reached = true
				owner := contributionv1.DriverGeneration{DriverID: page.contributor, Generation: publication.Generation}
				switch change {
				case "withdrawal":
					if !h.contributions.WithdrawGeneration(owner) {
						t.Fatal("could not withdraw the hosted page at dispatch")
					}
				case "replacement":
					owner.Generation++
					if err := h.contributions.PublishGeneration(owner, []contributionv1.Manifest{publication.Manifest}); err != nil {
						t.Fatal(err)
					}
				}
			}
			t.Cleanup(func() { gatewayNativeDispatchBarrier = nil })
			invoker, _ := h.contributions.actionAdmission()
			_, err = invoker.Invoke(action, claim)
			calls := taken()
			if !reached {
				t.Fatal("invocation did not reach the dispatch barrier")
			}
			if change == "live" {
				if err != nil || !slices.Equal(calls, []string{page.qualifiedName()}) {
					t.Errorf("live invocation: error=%v calls=%q", err, calls)
				}
			} else if !errors.Is(err, catalogv1.ErrStale) || len(calls) != 0 {
				t.Errorf("%s at dispatch: error=%v calls=%q, want stale with no calls", change, err, calls)
			}
			after, err := h.host.site.Snapshot(page.ref())
			if err != nil || after.ObservedState != life.ObservedRunning || after.Epoch != before.Epoch || after.Generation != before.Generation {
				t.Errorf("instance changed during dispatch: before=%+v after=%+v err=%v", before, after, err)
			}
			h.stop()
			if change == "replacement" {
				if got := h.published(page.contributor); got.Generation != publication.Generation+1 || got.Digest != publication.Digest {
					t.Errorf("host cleanup changed the direct replacement: generation=%d digest=%q", got.Generation, got.Digest)
				}
			}
		})
	}
}
