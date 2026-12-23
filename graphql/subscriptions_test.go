package graphql

import (
	"context"
	"testing"
	"time"
)

func TestBroadcastHub_SemanticUpdates(t *testing.T) {
	hub := NewBroadcastHub(nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	zoneCh, err := hub.SubscribeZones(ctx)
	if err != nil {
		t.Fatalf("SubscribeZones error = %v", err)
	}

	dhwCh, err := hub.SubscribeDHW(ctx)
	if err != nil {
		t.Fatalf("SubscribeDHW error = %v", err)
	}

	energyCh, err := hub.SubscribeEnergy(ctx)
	if err != nil {
		t.Fatalf("SubscribeEnergy error = %v", err)
	}

	radioCh, err := hub.SubscribeRadioDevices(ctx)
	if err != nil {
		t.Fatalf("SubscribeRadioDevices error = %v", err)
	}

	hub.PublishZoneUpdate(Zone{ID: "zone-1", Name: "zone 1"})
	hub.PublishDHWUpdate(&DhwStatus{Config: DhwConfig{OperatingMode: "auto"}})
	hub.PublishEnergyUpdate(&EnergyTotals{})
	hub.PublishRadioDevicesUpdate([]RadioDevice{{Group: 0x09, Instance: 0x01}})

	select {
	case value := <-zoneCh:
		zone, ok := value.(Zone)
		if !ok || zone.ID != "zone-1" {
			t.Fatalf("zone = %#v; want zone-1", value)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for zone update")
	}

	select {
	case value := <-dhwCh:
		status, ok := value.(*DhwStatus)
		if !ok || status.Config.OperatingMode != "auto" {
			t.Fatalf("dhw = %#v; want operating_mode=auto", value)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for dhw update")
	}

	select {
	case value := <-energyCh:
		if _, ok := value.(*EnergyTotals); !ok {
			t.Fatalf("energy = %#v; want energy_totals", value)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for energy update")
	}

	select {
	case value := <-radioCh:
		devices, ok := value.([]RadioDevice)
		if !ok || len(devices) != 1 || devices[0].Group != 0x09 || devices[0].Instance != 0x01 {
			t.Fatalf("radio devices = %#v; want one entry group=0x09 instance=0x01", value)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for radio devices update")
	}
}
