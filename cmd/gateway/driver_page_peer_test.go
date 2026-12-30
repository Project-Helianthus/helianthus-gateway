package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"flag"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/portal/catalogv1"
	"github.com/Project-Helianthus/helianthus-gateway/portal/contributionv1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

// Use the registered peer factory's description with scripted publications so
// the contributor collision and both withdrawal orders can run without sockets.
func TestPortalPeerPageAndLiteralContributorCollision(t *testing.T) {
	for _, dropPeer := range []bool{true, false} {
		name := "withdraw literal"
		if dropPeer {
			name = "withdraw bounded"
		}
		t.Run(name, func(t *testing.T) {
			served, east, west := openPortalPeerPageCollision(t, false, time.Now)
			before := portalReadServedFixture(t, served.catalog)
			initial := requirePortalPeerReadings(t, served, time.Now, append(slices.Clone(east), west...), false)
			drop, kept := west, east
			if dropPeer {
				drop, kept = east, west
			}
			served.stop(drop[0].ref)
			m06Wait(t, func() bool { return len(served.contributions.snapshot().Accepted) == 1 })
			after := portalReadServedFixture(t, served.catalog)
			for id, source := range requirePortalPeerReadings(t, served, time.Now, kept, false) {
				if source != initial[id] {
					t.Errorf("withdrawing %s changed the surviving source for %s", drop[0].ref, id)
				}
			}
			if !slices.Contains(before.Contributions, after.Descriptors[0].Identity) {
				t.Fatalf("withdrawing %s changed the surviving contribution", drop[0].ref)
			}
			t.Log("both contributor IDs were served; withdrawal preserved the surviving descriptor identity and digest")
		})
	}
}

func openPortalPeerPageCollision(t *testing.T, namedLens bool, now func() time.Time) (*portalResourceHost, []portalPeerReading, []portalPeerReading) {
	t.Helper()
	key := strings.Repeat("peer", 33)
	literal := fmt.Sprintf("%s.sha256.%x", peerRef.Driver, sha256.Sum256([]byte(key)))
	peer := life.Ref{Driver: peerRef.Driver, Instance: driver.InstanceKey(key)}
	other := life.Ref{Driver: secondDriverKind, Instance: driver.InstanceKey(literal)}
	assigned := string(declaredHostStatusID(peer))
	document, manifest := plannedPortalPeerPage(t, peer.Instance)
	if manifest.Contributor.DriverID != literal || assigned == literal {
		t.Fatalf("the peer describes %q, want the other driver's literal key %q with a distinct host assignment", manifest.Contributor.DriverID, literal)
	}
	if namedLens {
		document = changedDocument(t, document, func(page *contributionv1.Manifest) {
			for i := range page.Views {
				page.Views[i].Lens = "lens.energy_flow"
			}
		})
	}
	first := &scriptedDrivers{surfaceDriverFactory: newSurfaceDriverFactory(false)}
	second := &scriptedDrivers{surfaceDriverFactory: newSurfaceDriverFactory(false)}
	first.starts = map[runtimecontrol.DriverID]func(context.Context, driver.Session) error{
		runtimecontrol.DriverID(peer.Instance): publishPortalPeerFixture(t, manifest, "east", "3", "1", ""),
	}
	second.starts = map[runtimecontrol.DriverID]func(context.Context, driver.Session) error{
		runtimecontrol.DriverID(other.Instance): publishPortalPeerFixture(t, manifest, "west", "2"),
	}
	literalDocument := changedDocument(t, document, func(page *contributionv1.Manifest) {
		page.Contributor.NativeContract.Owner = string(other.Driver)
	})
	factories := []driver.Factory{
		portalPeerPageFixture{describingDrivers{first, map[driver.InstanceKey]describedPage{peer.Instance: {document: document}}}},
		secondKindDrivers{describingDrivers{second, map[driver.InstanceKey]describedPage{other.Instance: {document: literalDocument}}}},
	}
	records := []gatewayHostInstance{
		{Kind: string(peer.Driver), Instance: string(peer.Instance), Enabled: true, statusID: declaredHostStatusID(peer)},
		{Kind: string(other.Driver), Instance: string(other.Instance), Enabled: true, statusID: declaredHostStatusID(other)},
	}
	host := openPlannedHostForTest(t, records, factories...)
	energyPeerRequire(t, host.Start(t.Context()))
	energyPeerRequire(t, host.site.WaitInitial(t.Context()))
	for _, ref := range []life.Ref{peer, other} {
		status, err := host.site.Snapshot(ref)
		if err != nil || status.ObservedState != life.ObservedRunning {
			t.Fatalf("%s did not start: %+v, %v", ref, status, err)
		}
	}
	served := servePortalPeerResources(t, host, 2, now, factories...)
	east := []portalPeerReading{
		portalPeerConnector(assigned, peer, "east", 1, "3"),
		portalPeerConnector(assigned, peer, "east", 2, "1"),
		portalPeerConnector(assigned, peer, "east", 3, ""),
	}
	west := []portalPeerReading{portalPeerConnector(literal, other, "west", 1, "2")}
	return served, east, west
}

type portalPeerPageFixture struct{ describingDrivers }

func (portalPeerPageFixture) Descriptor() driver.Descriptor {
	return driver.Descriptor{Kinds: []driver.DriverKind{peerRef.Driver}}
}

func (portalPeerPageFixture) Plan(config driver.Config) ([]driver.InstancePlan, error) {
	return []driver.InstancePlan{{Driver: peerRef.Driver, Instance: driver.InstanceKey(config.Instance)}}, nil
}

func plannedPortalPeerPage(t *testing.T, key driver.InstanceKey) ([]byte, contributionv1.Manifest) {
	t.Helper()
	flags := flag.NewFlagSet("portal-peer", flag.ContinueOnError)
	registered := bindPeerDriver(flags)
	_, config := registered.configured()
	config.Instance = string(key)
	plans, err := registered.factory.Plan(config)
	if err != nil || len(plans) != 1 || plans[0].Instance != key {
		t.Fatalf("peer plan for %q: %v, %v", key, plans, err)
	}
	document, err := registered.factory.PortalContribution(key)
	energyPeerRequire(t, err)
	var page contributionv1.Manifest
	energyPeerRequire(t, json.Unmarshal(document, &page))
	return document, page
}

func requirePeerPageDescriptors(t *testing.T, catalog catalogv1.Catalog, readings []portalPeerReading) {
	t.Helper()
	_, manifest := plannedPortalPeerPage(t, readings[0].ref.Instance)
	var want, got []string
	for _, reading := range readings {
		if !slices.Contains(want, reading.contributor) {
			want = append(want, reading.contributor)
		}
	}
	for _, page := range catalog.Descriptors {
		if page.ManifestID != manifest.ManifestID || page.ManifestVersion != manifest.ManifestVersion {
			t.Errorf("peer manifest %s@%s, want %s@%s", page.ManifestID, page.ManifestVersion, manifest.ManifestID, manifest.ManifestVersion)
		}
		got = append(got, page.DriverID)
	}
	slices.Sort(want)
	slices.Sort(got)
	if !slices.Equal(got, want) || len(catalog.Quarantines) != 0 || len(catalog.Actions) != 0 {
		t.Fatalf("descriptors %v, want %v; quarantines %v; actions %v", got, want, catalog.Quarantines, catalog.Actions)
	}
}
