package main

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Project-Helianthus/helianthus-gateway/internal/portalconfig"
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
