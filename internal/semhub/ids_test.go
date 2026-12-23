package semhub

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"regexp"
	"strings"
	"sync"
	"testing"

	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
)

func TestNativeIDFormatIsDomainSeparatedAndDeterministic(t *testing.T) {
	id, err := NativeID(KindBinding, "heat_pump", "asset-1", "source-1", "profile", "epoch-1", "1")
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.New()
	digest.Write([]byte("helianthus.semhub.id.v1/binding/heat_pump"))
	for _, field := range []string{"asset-1", "source-1", "profile", "epoch-1", "1"} {
		digest.Write([]byte{0})
		digest.Write([]byte(field))
	}
	if want := "binding:heat_pump:" + hex.EncodeToString(digest.Sum(nil))[:32]; id != want {
		t.Fatalf("id=%q want %q", id, want)
	}
	if !regexp.MustCompile(`^binding:heat_pump:[0-9a-f]{32}$`).MatchString(id) || ValidateOpaque(id) != nil {
		t.Fatalf("format=%q", id)
	}
	again, _ := NativeID(KindBinding, "heat_pump", "asset-1", "source-1", "profile", "epoch-1", "1")
	swapped, _ := NativeID(KindBinding, "heat_pump", "source-1", "asset-1", "profile", "epoch-1", "1")
	service, _ := NativeID(KindService, "heat_pump", "asset-1", "source-1", "epoch-1", "1")
	joined, _ := NativeID(KindAsset, "heat_pump", "ab", "c")
	split, _ := NativeID(KindAsset, "heat_pump", "a", "bc")
	if again != id || swapped == id || strings.TrimPrefix(service, "service:") == strings.TrimPrefix(id, "binding:") || joined == split {
		t.Fatal("native identity is not a deterministic, ordered, domain-separated function of its material")
	}
}

func TestNativeIDRejectsInvalidMaterial(t *testing.T) {
	for name, mint := range map[string]func() (string, error){
		"nul field":       func() (string, error) { return NativeID(KindAsset, "pv", "serial\x00x") },
		"unknown kind":    func() (string, error) { return NativeID("epoch", "pv", "x") },
		"family case":     func() (string, error) { return NativeID(KindAsset, "PV", "x") },
		"family space":    func() (string, error) { return NativeID(KindAsset, "p v", "x") },
		"empty material":  func() (string, error) { return NativeID(KindSource, "pv") },
		"binding arity":   func() (string, error) { return NativeID(KindBinding, "pv", "a", "s", "p", "e") },
		"service arity":   func() (string, error) { return NativeID(KindService, "pv", "a", "d", "e") },
		"overlong family": func() (string, error) { return NativeID(KindAsset, strings.Repeat("a", 65), "x") },
	} {
		if _, err := mint(); !errors.Is(err, ErrInvalidIdentity) {
			t.Fatalf("%s accepted: %v", name, err)
		}
	}
	for _, value := range []string{"", " asset", "asset ", "!asset", "asset#x", strings.Repeat("a", 257)} {
		if ValidateOpaque(value) == nil {
			t.Fatalf("opaque value %q accepted", value)
		}
	}
	if ValidateOpaque(strings.Repeat("a", 256)) != nil {
		t.Fatal("256-byte opaque boundary rejected")
	}
}

func TestSyntheticFamiliesRegisterConcurrentlyWithDistinctIdentities(t *testing.T) {
	hub := newTestHub(t)
	families := []string{"heat_pump", "battery", "meter", "vehicle"}
	var group sync.WaitGroup
	errs := make(chan error, len(families))
	handles := make([]*Handle, len(families))
	for index, family := range families {
		group.Add(1)
		go func(index int, family string) {
			defer group.Done()
			asset, _ := NativeID(KindAsset, family, "material-"+family)
			src, _ := NativeID(KindSource, family, "resource-"+family)
			if _, err := hub.Declare(AssetSpec{AssetID: semreg.AssetID(asset), SourceID: semreg.SourceID(src), Driver: family, Validators: []semreg.PackValidator{newTestValidator()}}); err != nil {
				errs <- err
				return
			}
			handle, err := hub.AdmitSource(Admission{Source: semreg.SourceID(src), Driver: family})
			if err != nil {
				errs <- err
				return
			}
			handles[index] = handle
			for at := int64(1); at <= 5; at++ {
				if _, err := publish(t, hub, handle, semreg.AssetID(asset), family, at, at); err != nil {
					errs <- err
					return
				}
			}
		}(index, family)
	}
	group.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, info := range hub.Sources() {
		if seen[string(info.Epoch)] || info.Generation != 1 {
			t.Fatalf("epoch or generation not distinct: %+v", info)
		}
		seen[string(info.Epoch)] = true
	}
	for index, family := range families {
		asset, _ := NativeID(KindAsset, family, "material-"+family)
		view, _ := hub.Inspect(semreg.AssetID(asset))
		if view.Snapshot.Cursors[0].LastSequence != "5" || view.Snapshot.Sources[0].SourceEpochID != handles[index].Epoch() {
			t.Fatalf("%s view=%+v", family, view.Snapshot.Cursors)
		}
		for _, binding := range view.Snapshot.Bindings {
			if seen[string(binding.BindingID)] {
				t.Fatal("binding identity collided")
			}
			seen[string(binding.BindingID)] = true
		}
	}
}
