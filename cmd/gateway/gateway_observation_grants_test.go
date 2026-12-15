package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/Project-Helianthus/helianthus-gateway/internal/portalconfig"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

func TestTrustedObservationGrantReachesHostPlanning(t *testing.T) {
	root := t.TempDir()
	grant := `[{
		"owner":{"driver":"fixture-owner","instance":"owner"},
		"observer":{"driver":"fixture-observer","instance":"observer"},
		"resource":"resource.fixture.vehicle",
		"keys":[{"pack_id":"helianthus.pack.evse","pack_version":"1.0.0","fact_id":"evse.coordination.peer.counter","dimensions":[
			{"id":"evse.dimension.coordination_peer_role","value":{"kind":"symbol","symbol":{"namespace":"evse.dimension.coordination_peer_role","token":"cem","known":true}}},
			{"id":"evse.dimension.vehicle","value":{"kind":"text","text":"resource.fixture.vehicle"}}
		]}],
		"priority":3,
		"freshness":{"policy_id":"policy.fixture.peer","version":"1.0.0","fresh_for_ns":"1","retain_for_ns":"2","max_wall_uncertainty_ns":"0"}
	}]`
	path := filepath.Join(root, portalconfig.ObservationGrantsFile)
	if err := os.WriteFile(path, []byte(grant), 0o600); err != nil {
		t.Fatal(err)
	}
	bindGatewayTrustedHost(root)
	t.Cleanup(clearGatewayTrustedHost)
	ctx := context.Background()
	opened, err := openGatewayHost(ctx, filepath.Join(t.TempDir(), "state.json"), nil)
	if opened != nil {
		t.Cleanup(func() { _ = opened.Close(ctx) })
	}
	if err == nil || !strings.Contains(err.Error(), "observation owner is not a planned instance") {
		t.Fatalf("host planning error = %v, want the trusted observation owner checked", err)
	}
	instances := []gatewayHostInstance{
		{Kind: "fixture-owner", Instance: "owner", Enabled: true},
		{Kind: "fixture-observer", Instance: "observer", Enabled: true},
	}
	owner := gatewayHostTestFactory{kind: "fixture-owner"}
	observer := gatewayHostTestFactory{kind: "fixture-observer"}
	ready, err := openGatewayHost(ctx, filepath.Join(t.TempDir(), "state.json"), instances, owner, observer)
	if err != nil {
		t.Fatalf("configured grant rejected: %v", err)
	}
	if err := ready.Close(ctx); err != nil {
		t.Fatal(err)
	}

	wrong := strings.Replace(grant, `"text":"resource.fixture.vehicle"`, `"text":"resource.fixture.other"`, 1)
	if err := os.WriteFile(path, []byte(wrong), 0o600); err != nil {
		t.Fatal(err)
	}
	bindGatewayTrustedHost(root)
	rejected, err := openGatewayHost(ctx, filepath.Join(t.TempDir(), "state.json"), instances, owner, observer)
	if rejected != nil {
		t.Cleanup(func() { _ = rejected.Close(ctx) })
	}
	if err == nil || !strings.Contains(err.Error(), "observation fact does not resolve to the granted resource") {
		t.Fatalf("host planning error = %v, want mismatched vehicle rejected", err)
	}

	t.Run("malformed grant stops host planning", func(t *testing.T) {
		duplicate := strings.Replace(grant, `"priority":3`, `"priority":3,"priority":9`, 1)
		if err := os.WriteFile(path, []byte(duplicate), 0o600); err != nil {
			t.Fatal(err)
		}
		bindGatewayTrustedHost(root)
		opened, err := openGatewayHost(ctx, filepath.Join(t.TempDir(), "state.json"), instances, owner, observer)
		if opened != nil {
			t.Cleanup(func() { _ = opened.Close(ctx) })
		}
		if err == nil || portalconfig.SafeOperatorRecordError(err).Field != "observation_grants" {
			t.Fatalf("host planning error = %v, want malformed grant rejected", err)
		}
	})

	ordinary := `{"format":"` + portalconfig.OperatorRecordsFormat + `","revision":"0","records":[],"observation_grants":` + grant + `}`
	if _, err := portalconfig.DecodeOperatorRecords([]byte(ordinary)); err == nil {
		t.Fatal("operator-record requests accepted host-local grants")
	}
}

func TestTrustedObservationGrantsPlanTwoPeerVehicles(t *testing.T) {
	const peerKind = "ee" + "bus-inbound"
	const ownerKind = "fixture-owner"
	root := t.TempDir()
	var instances []gatewayHostInstance
	var grants []portalconfig.ObservationGrant
	var want []string
	for index, fixture := range []struct {
		name, role, ski string
		entity          uint
	}{
		{name: "first", role: "energy_guard", ski: strings.Repeat("01", 20), entity: 7},
		{name: "second", role: "energy_broker", ski: strings.Repeat("02", 20), entity: 8},
	} {
		vehicle := "resource.fixture.vehicle." + fixture.name
		owner := "owner-" + fixture.name
		observer := "peer-" + fixture.name
		options := fmt.Sprintf(`{
			"Enabled":true,"StateRoot":%q,"Interface":"fixture-interface",
			"ListenAddress":%q,"PairingPolicy":"closed",
			"OutputVehiclePeers":[{"Vehicle":%q,"Role":%q,"RemoteSKI":%q,"RemoteEntity":[%d]}]
		}`, filepath.Join(root, observer), fmt.Sprintf("192.0.2.%d:4711", index+1), vehicle, fixture.role, fixture.ski, fixture.entity)
		instances = append(instances,
			gatewayHostInstance{Kind: ownerKind, Instance: owner, Enabled: true},
			gatewayHostInstance{Kind: peerKind, Instance: observer, Enabled: true, Options: json.RawMessage(options)},
		)
		const roleDimension = "evse.dimension.coordination_peer_role"
		grants = append(grants, portalconfig.ObservationGrant{
			Owner:    portalconfig.ObservationGrantInstance{Driver: ownerKind, Instance: driver.InstanceKey(owner)},
			Observer: portalconfig.ObservationGrantInstance{Driver: peerKind, Instance: driver.InstanceKey(observer)},
			Resource: semreg.ResourceID(vehicle),
			Keys: []semreg.FactKey{{
				PackID: "helianthus.pack.evse", PackVersion: "1.0.0", FactID: "evse.coordination.peer.counter",
				Dimensions: []semreg.Dimension{
					{ID: roleDimension, Value: semreg.Value{Kind: semreg.ValueSymbol, Symbol: &semreg.Symbol{Namespace: roleDimension, Token: fixture.role, Known: true}}},
					{ID: "evse.dimension.vehicle", Value: semreg.Value{Kind: semreg.ValueText, Text: &vehicle}},
				},
			}},
			Priority: 3,
			Freshness: semreg.FreshnessPolicy{
				PolicyID: "policy.fixture.peer", Version: "1.0.0", FreshForNS: "1", RetainForNS: "2", MaxWallUncertaintyNS: "0",
			},
		})
		want = append(want, ownerKind+"/"+owner, peerKind+"/"+observer)
	}
	slices.Sort(want)
	document, err := json.Marshal(grants)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, portalconfig.ObservationGrantsFile), document, 0o600); err != nil {
		t.Fatal(err)
	}
	bindGatewayTrustedHost(root)
	t.Cleanup(clearGatewayTrustedHost)

	factories := append(gatewayDriverFactories(), gatewayHostTestFactory{kind: ownerKind})
	opened := openPlannedHostForTest(t, instances, factories...)
	got := enabledHostRefs(opened)
	slices.Sort(got)
	if unmatched := opened.Unmatched(); !slices.Equal(got, want) || len(unmatched) != 0 {
		t.Fatalf("enabled plan = %v, unmatched = %v, want %v and no unmatched", got, unmatched, want)
	}
	for _, grant := range grants {
		if _, err := os.Stat(filepath.Join(root, string(grant.Observer.Instance))); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("planning touched peer state for %s: %v", grant.Observer.Instance, err)
		}
	}
	t.Logf("enabled plan = %v, unmatched = %v", got, opened.Unmatched())

	for _, grant := range grants {
		t.Run("missing "+string(grant.Observer.Instance), func(t *testing.T) {
			withoutObserver := slices.DeleteFunc(slices.Clone(instances), func(instance gatewayHostInstance) bool {
				return instance.Kind == peerKind && instance.Instance == string(grant.Observer.Instance)
			})
			ctx := context.Background()
			rejected, err := openGatewayHost(ctx, filepath.Join(t.TempDir(), "state.json"), withoutObserver, factories...)
			if rejected != nil {
				t.Cleanup(func() { _ = rejected.Close(ctx) })
			}
			if !errors.Is(err, life.ErrInvalidConfig) || !strings.Contains(err.Error(), "invalid observation grant") {
				t.Fatalf("host planning error = %v, want missing observer rejection", err)
			}
			t.Log(err)
		})
	}
}
