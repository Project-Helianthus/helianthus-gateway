package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/portal/contributionv1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/tree"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

// recordedDriverPages holds the descriptions the hosted driver gives for the
// instances of the recorded device data, by manifest identifier and by instance
// key.
var recordedDriverPages struct {
	sync.Mutex
	manifests map[string][]byte
	instances map[driver.InstanceKey][]byte
}

// registeredInstanceFactory is the factory the gateway registers for the
// instances of its options, without any wrapper.
func registeredInstanceFactory(t *testing.T) driver.Factory {
	t.Helper()
	for _, factory := range gatewayDriverFactories() {
		if slices.Contains(factory.Descriptor().Kinds, driver.DriverKind(managedHostKind())) {
			return factory
		}
	}
	t.Fatal("no factory is registered for the instances of the options")
	return nil
}

func planRecordedDriverPages(t *testing.T) {
	t.Helper()
	recordedDriverPages.Lock()
	defer recordedDriverPages.Unlock()
	if recordedDriverPages.manifests != nil {
		return
	}
	var device recordedDeviceData
	if err := json.Unmarshal(recordedFile(t, "m2m/device-data.json"), &device); err != nil {
		t.Fatal(err)
	}
	flags := slices.Clone(device.GatewayFlags)
	for i := range flags {
		// Planning dials nothing.
		flags[i] = strings.ReplaceAll(flags[i], "{endpoint}", "tcp://127.0.0.1:1")
	}
	cfg, fs := parseGatewayFlagSet(t, flags...)
	previous := flag.CommandLine
	flag.CommandLine = fs
	sidecars := prepareManagedSidecars(context.Background(), cfg, newTestSemanticHub(t), rctlGUID, nil)
	flag.CommandLine = previous

	factory := registeredInstanceFactory(t)
	describer, ok := factory.(driverPageDescriber)
	if !ok {
		t.Fatalf("%T describes no page", factory)
	}
	manifests, instances := map[string][]byte{}, map[driver.InstanceKey][]byte{}
	for _, record := range h08HostRecords(sidecars) {
		if _, err := factory.Plan(driver.Config{Instance: record.Instance, Enabled: true, Transport: record.Transport, Options: record.Options}); err != nil {
			t.Fatal(err)
		}
		raw, err := describer.PortalContribution(driver.InstanceKey(record.Instance))
		if err != nil {
			t.Fatal(errors.Join(errors.New(record.Instance), err))
		}
		manifest, err := contributionv1.Decode(raw)
		if err != nil {
			t.Fatal(err)
		}
		manifests[manifest.ManifestID], instances[driver.InstanceKey(record.Instance)] = raw, raw
	}
	recordedDriverPages.manifests, recordedDriverPages.instances = manifests, instances
}

func recordedDriverPageDocument(t *testing.T, key runtimecontrol.DriverID) []byte {
	t.Helper()
	planRecordedDriverPages(t)
	raw := recordedDriverPages.instances[driver.InstanceKey(key)]
	if raw == nil {
		t.Fatalf("the driver describes no page for %s", key)
	}
	return raw
}

func recordedDriverPage(t *testing.T, manifestID string) contributionv1.Manifest {
	t.Helper()
	planRecordedDriverPages(t)
	manifest, err := contributionv1.Decode(recordedDriverPages.manifests[manifestID])
	if err != nil {
		t.Fatal(err)
	}
	return manifest
}

func driverPVPage(t *testing.T) contributionv1.Manifest {
	t.Helper()
	return recordedDriverPage(t, "portal.pv")
}

func driverStoragePage(t *testing.T) contributionv1.Manifest {
	t.Helper()
	return recordedDriverPage(t, "portal.storage")
}

func driverEVSEPage(t *testing.T) contributionv1.Manifest {
	t.Helper()
	return recordedDriverPage(t, "portal.evse")
}

// publishRecordedPage publishes the description of one instance the way the
// host does for a running instance.
func publishRecordedPage(t *testing.T, contributions *gatewayPortalCatalogContributions, key runtimecontrol.DriverID) {
	t.Helper()
	page := &driverPage{describer: describedPage{document: recordedDriverPageDocument(t, key)},
		kind: driver.DriverKind(managedHostKind()), key: driver.InstanceKey(key), generation: 1}
	if _, err := publishDriverPage(gatewayPortalSurface{contributions: contributions}, page, map[string]uint64{}); err != nil {
		t.Fatal(err)
	}
}

// nativeRead calls one native method of an instance through the host tree and
// decodes its answer. A call that ran and failed returns the driver's own text.
func (b *managedSidecarBindings) nativeRead(ctx context.Context, id runtimecontrol.DriverID, method string, input, out any) error {
	arg, err := json.Marshal(input)
	if err != nil {
		return err
	}
	graph := b.hostTree()
	cut, err := captureHookTree(ctx, graph)
	if err != nil {
		return err
	}
	node, err := tree.ParseNodePath("/" + string(cut.InstallationRoot().ID))
	_ = cut.Close()
	if err != nil {
		return err
	}
	kind := managedHostKind()
	node.Driver, node.Instance = driver.DriverKind(kind), driver.InstanceKey(id)
	outcome, err := gatewaySetupSurface{tree: graph}.Dispatch(ctx, driver.MemberKey{
		Namespace: driver.NamespaceID(kind), Instance: node.Instance, Node: driver.NodeID(node.NodeID()), Local: driver.MemberID(method),
	}, arg)
	if err != nil {
		return err
	}
	if outcome.Error != "" {
		return errors.New(outcome.Error)
	}
	return json.Unmarshal(outcome.Native, out)
}
