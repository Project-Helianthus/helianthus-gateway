package ebusgateway

import (
	"testing"

	"github.com/Project-Helianthus/helianthus-ebusreg/registry"
)

func TestTargetAddressForRouting_AliasedPair(t *testing.T) {
	t.Parallel()

	reg := registry.NewDeviceRegistry(nil)
	reg.Register(registry.DeviceInfo{Address: 0x10, SerialNumber: "SN-X"})
	reg.Register(registry.DeviceInfo{Address: 0x15, SerialNumber: "SN-Y"})
	if err := reg.AliasAddresses(0x10, 0x15); err != nil {
		t.Fatalf("AliasAddresses error = %v", err)
	}

	entry, _ := reg.Lookup(0x10)
	got := TargetAddressForRouting(entry)
	// The result must be one of the entry's addresses.
	addrs := entry.Addresses()
	found := false
	for _, a := range addrs {
		if a == got {
			found = true
		}
	}
	if !found {
		t.Errorf("TargetAddressForRouting returned 0x%02X but Addresses=%v", got, addrs)
	}
}

func TestEntryContainsAddress_AliasedPair(t *testing.T) {
	t.Parallel()

	reg := registry.NewDeviceRegistry(nil)
	reg.Register(registry.DeviceInfo{Address: 0x10, SerialNumber: "SN-X"})
	reg.Register(registry.DeviceInfo{Address: 0x15, SerialNumber: "SN-Y"})
	if err := reg.AliasAddresses(0x10, 0x15); err != nil {
		t.Fatalf("AliasAddresses error = %v", err)
	}

	entry, entryOK := reg.Lookup(0x10)
	if !entryOK {
		t.Fatalf("Lookup(0x10) ok=false")
	}

	cases := []struct {
		addr byte
		want bool
		desc string
	}{
		{0x10, true, "primary"},
		{0x15, true, "alias"},
		{0x42, false, "miss"},
	}
	for _, tc := range cases {
		if got := EntryContainsAddress(entry, tc.addr); got != tc.want {
			t.Errorf("%s: EntryContainsAddress(entry, 0x%02X) = %v; want %v", tc.desc, tc.addr, got, tc.want)
		}
	}
}
