package main

import (
	"bytes"
	"context"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"net"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/drivermanager"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/internal/semanticview"
	"github.com/Project-Helianthus/helianthus-gateway/m2mgraphql"
	"github.com/Project-Helianthus/helianthus-gateway/portal"
	"github.com/Project-Helianthus/helianthus-gateway/portal/contributionv1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/graph"
)

// assetOptions are the synthetic gateway arguments with every option that names
// an asset, in the forms in which the add-on passes them, and the charger's
// connection declaration.
type assetOptions struct {
	Arguments    []string        `json:"arguments"`
	Declarations json.RawMessage `json:"declarations"`
	Battery      struct {
		Asset         string `json:"asset"`
		TypedTool     string `json:"typed_tool"`
		ObserveMethod string `json:"observe_method"`
	} `json:"battery"`
	Charger struct {
		Asset     string `json:"asset"`
		TypedTool string `json:"typed_tool"`
	} `json:"charger"`
}

func readAssetOptions(t *testing.T) assetOptions {
	t.Helper()
	raw, err := os.ReadFile("testdata/host-declarations/asset-options.json")
	if err != nil {
		t.Fatal(err)
	}
	var options assetOptions
	if err := json.Unmarshal(raw, &options); err != nil {
		t.Fatal(err)
	}
	return options
}

// composeAssetOptions parses the arguments and composes the instances as the
// process does.
func composeAssetOptions(t *testing.T, options assetOptions, args []string, contributions *gatewayPortalCatalogContributions) (ebusgateway.Config, *managedSidecars) {
	t.Helper()
	cfg, fs := parseGatewayFlagSet(t, append(slices.Clone(args), "-host-instances="+string(options.Declarations))...)
	previous := flag.CommandLine
	flag.CommandLine = fs
	t.Cleanup(func() { flag.CommandLine = previous })
	return cfg, prepareManagedSidecars(context.Background(), cfg, newTestSemanticHub(t), "", contributions, nil)
}

func managedRecords(sidecars *managedSidecars) []gatewayHostInstance {
	return slices.DeleteFunc(slices.Clone(sidecars.hostInstances), func(record gatewayHostInstance) bool {
		return record.Kind != managedHostKind()
	})
}

// recordOf is the one record that names the asset.
func recordOf(t *testing.T, records []gatewayHostInstance, asset string) runtimecontrol.DriverID {
	t.Helper()
	position := slices.IndexFunc(records, func(record gatewayHostInstance) bool { return record.asset == asset })
	if position < 0 {
		t.Fatalf("no record names %q: %+v", asset, records)
	}
	return records[position].statusID
}

// publishPack publishes one resource with the service and read capability of a
// Portal descriptor.
func publishPack(ctx context.Context, session driver.Session, kind semreg.DefinitionID, field contributionv1.Field) error {
	catalog, err := graph.Embedded()
	if err != nil {
		return err
	}
	class, ok := catalog.ResourceKindClass(kind)
	if !ok {
		class = semreg.AnchorEquipment
	}
	tx, err := session.Publisher().Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Abort(ctx) }()
	slot, resource := "synthetic", semreg.ResourceID("resource:synthetic:"+string(kind))
	basis, binding := []semreg.EvidenceRef{surfaceEvidence(string(kind))}, semreg.NativeBindingID("binding:synthetic")
	batch := semreg.PublicationBatch{
		SourceUpserts: []semreg.SourceDescriptor{{ProtocolID: "protocol.test", ProfileID: "profile.test", ProfileVersion: "1", RegistryEvidence: basis[0],
			StartedAt: surfaceTime(time.Now().Add(-time.Second)), State: semreg.SourceCurrent, Revision: "1"}},
		BindingUpserts:      []semreg.NativeBinding{{BindingID: binding, NativeResource: basis[0], State: semreg.BindingCurrent, Revision: "1"}},
		IdentityLinkUpserts: []semreg.IdentityLink{{BindingID: binding, Resource: &resource, State: semreg.LinkQualified, Basis: basis, Revision: "1"}},
		ResourceUpserts: []semreg.Resource{{ResourceID: resource, Kind: kind, State: semreg.ResourceCurrent, Revision: "1",
			Anchor: semreg.ResourceAnchor{Class: class, Basis: semreg.AnchorOperatorSlot, Slot: &slot, Evidence: basis},
			Origin: semreg.OriginRef{Kind: semreg.OriginOperator, OriginID: "origin:operator:synthetic", Evidence: basis}}},
	}
	surfacePublishCapability(&batch, resource, binding, field, basis[0])
	if err := tx.Stage(batch); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// publishingDrivers publishes the battery pack at the first observation, the
// photovoltaic system at the start of the TCP instance and, for every other
// instance, the charger publication of the surface driver.
func publishingDrivers(battery, tcp runtimecontrol.DriverID, observe string) *scriptedDrivers {
	var once sync.Once
	return &scriptedDrivers{
		surfaceDriverFactory: newSurfaceDriverFactory(false),
		silent:               map[runtimecontrol.DriverID]bool{battery: true},
		starts: map[runtimecontrol.DriverID]func(context.Context, driver.Session) error{
			tcp: func(ctx context.Context, session driver.Session) error {
				return publishPack(ctx, session, "resource.inverter", gatewayPortalPVDescriptor().Fields[0])
			},
		},
		methods: map[runtimecontrol.DriverID]map[string]scriptedMethod{battery: {
			observe: func(ctx context.Context, session driver.Session, _ []byte) (answer []byte, err error) {
				once.Do(func() { err = publishBatteryPack(ctx, session) })
				return []byte(batteryObservation(true)), err
			},
		}},
	}
}

func resourceAssets(t *testing.T, raw []byte) []string {
	t.Helper()
	var page struct {
		Resources []struct {
			AssetID string `json:"asset_id"`
		} `json:"resources"`
	}
	if err := json.Unmarshal(raw, &page); err != nil {
		t.Fatalf("resource page %s: %v", raw, err)
	}
	var assets []string
	for _, resource := range page.Resources {
		assets = append(assets, resource.AssetID)
	}
	slices.Sort(assets)
	return slices.Compact(assets)
}

// TestConfiguredAssetsNameThePublishedResources configures every option that
// names an asset through the gateway's flags, composes the instances as the
// process does and reads each asset in what the host publishes.
func TestConfiguredAssetsNameThePublishedResources(t *testing.T) {
	ctx := context.Background()
	options := readAssetOptions(t)
	batteryAsset, chargerAsset := options.Battery.Asset, options.Charger.Asset
	certs, dir := newM2MTLSCertificates(t), t.TempDir()
	reserved, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := reserved.Addr().String()
	if err := reserved.Close(); err != nil {
		t.Fatal(err)
	}
	clientCert := writeM2MPEM(t, dir, "client.pem", "CERTIFICATE", certs.goodClient.Certificate[0])
	clientKey := writeM2MPEM(t, dir, "client-key.pem", "RSA PRIVATE KEY", x509.MarshalPKCS1PrivateKey(certs.goodClient.PrivateKey.(*rsa.PrivateKey)))
	url := "https://" + address + "/graphql/m2m/v1"
	contributions, err := newGatewayPortalCatalogContributions()
	if err != nil {
		t.Fatal(err)
	}
	// No option names the asset of the TCP instance: it keeps the derived one.
	_, plain := composeAssetOptions(t, options, options.Arguments, nil)
	pvAsset := string(managedInstanceAsset(recordOf(t, managedRecords(plain), "")))
	args := append(slices.Clone(options.Arguments),
		"-m2m-graphql-listen", address,
		"-m2m-graphql-server-name", "m2m.gateway.test",
		"-m2m-graphql-server-cert", certs.serverCertFile,
		"-m2m-graphql-server-key", certs.serverKeyFile,
		"-m2m-graphql-allowed-assets", strings.Join([]string{batteryAsset, chargerAsset, pvAsset}, ","),
	)
	for prefix, asset := range map[string]string{"-portal-pv-": pvAsset, "-portal-storage-": batteryAsset} {
		args = append(args, prefix+"semantic-enabled=true", prefix+"m2m-url", url, prefix+"m2m-server-name", "m2m.gateway.test",
			prefix+"m2m-ca", certs.caFile, prefix+"m2m-client-cert", clientCert, prefix+"m2m-client-key", clientKey, prefix+"asset-ref", asset)
	}
	cfg, sidecars := composeAssetOptions(t, options, args, contributions)
	if err := cfg.ValidatePortalPV(); err != nil {
		t.Fatal(err)
	}
	if err := cfg.ValidatePortalStorage(); err != nil {
		t.Fatal(err)
	}
	records := managedRecords(sidecars)
	if len(records) != 3 {
		t.Fatalf("records = %+v", records)
	}
	drivers := publishingDrivers(recordOf(t, records, batteryAsset), recordOf(t, records, ""), options.Battery.ObserveMethod)
	host := openPlannedHostForTest(t, records, drivers)
	if err := host.Start(ctx); err != nil {
		t.Fatal(err)
	}
	bindings := &managedSidecarBindings{host: host, sidecars: sidecars}
	m06Wait(t, func() bool {
		return !slices.ContainsFunc(records, func(record gatewayHostInstance) bool {
			return bindings.declarations().status(record.statusID, hostInstanceRef(record), 0).ObservedState != drivermanager.ObservedRunning
		})
	})

	// The typed reads of the battery and of the charger.
	served := recordedHost{bindings: bindings, cfg: cfg}
	// The Portal references name the fixed listener; these reads use their own.
	served.cfg.PortalPV, served.cfg.PortalStorage = ebusgateway.PortalPVConfig{}, ebusgateway.PortalStorageConfig{}
	for asset, read := range map[string]func(*m2mgraphql.Client, context.Context) (m2mgraphql.Response, error){
		batteryAsset: (*m2mgraphql.Client).StorageCurrent, chargerAsset: (*m2mgraphql.Client).EVSECurrent,
	} {
		if got := served.machine(t, certs, asset, read).Snapshot.AssetID; got != semreg.AssetID(asset) {
			t.Fatalf("typed read published under %s, want %s", got, asset)
		}
	}

	source := newGatewayPortalCatalogSource(contributions)
	t.Cleanup(resetGatewayComposedSurfaces)
	bindGatewayComposedSurfaces(host, source)
	want := []string{batteryAsset, chargerAsset, pvAsset}
	slices.Sort(want)

	// The Portal catalog panels.
	rows, _, diagnostics, err := source.(*gatewayPortalCatalogSource).CaptureDiagnostics(time.Now)
	if err != nil {
		t.Fatal(err)
	}
	var panels []string
	for _, row := range rows {
		panels = append(panels, row.Source.AssetID)
	}
	slices.Sort(panels)
	if got := slices.Compact(panels); !slices.Equal(got, want) {
		t.Fatalf("Portal panels name %v, want %v (diagnostics %+v)", got, want, diagnostics)
	}

	// The shared semantic snapshot and operation provider.
	shared := &hubSemanticSnapshotProvider{hub: newTestSemanticHub(t), now: time.Now}
	serveManagedInstanceAssets(shared, gatewayComposedSurfaceState.Load())
	managed, ok := shared.hub.(*managedInstanceCapture)
	if !ok {
		t.Fatalf("provider hub = %T", shared.hub)
	}
	for _, asset := range want {
		if !managed.serves(semreg.AssetID(asset)) || !slices.Contains(managed.AssetIDs(), semreg.AssetID(asset)) {
			t.Fatalf("the provider does not serve %s: %v", asset, managed.AssetIDs())
		}
	}
	_, inputs, err := shared.Capture(ctx, []semreg.AssetID{semreg.AssetID(batteryAsset), semreg.AssetID(chargerAsset)})
	if err != nil || len(inputs) != 2 || inputs[0].Snapshot == nil || inputs[1].Snapshot == nil {
		t.Fatalf("shared capture = %+v, %v", inputs, err)
	}

	// The input of the northbound bridge is unfiltered; a filter on a configured
	// asset selects its resources alone.
	input := host.site.Tree().SemanticInput(driver.Filter{})
	for _, filter := range []driver.Filter{{}, {Assets: []semreg.AssetID{semreg.AssetID(batteryAsset)}}, {Assets: []semreg.AssetID{semreg.AssetID(chargerAsset)}}} {
		cut, err := input.Capture(ctx, filter)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, snapshot := range cut.Snapshots {
			if len(snapshot.Resources) == 0 {
				t.Fatalf("%s holds no resource", snapshot.AssetID)
			}
			got = append(got, string(snapshot.AssetID))
		}
		slices.Sort(got)
		selected := append([]string{"asset:installation"}, want...)
		slices.Sort(selected)
		if len(filter.Assets) != 0 {
			selected = []string{string(filter.Assets[0])}
		}
		if !slices.Equal(got, selected) {
			t.Fatalf("filter %v selects %v, want %v", filter.Assets, got, selected)
		}
	}

	// The Portal references, through the machine route.
	runtime, err := newM2MGraphQLRuntimeWithRoutes(cfg, bindings, nil)
	if err != nil {
		t.Fatal(err)
	}
	for name, read := range map[string]struct {
		asset  string
		client func() (func(context.Context) (portal.ForwardedResponse, error), error)
	}{
		"portal-pv-asset-ref": {pvAsset, func() (func(context.Context) (portal.ForwardedResponse, error), error) {
			return newPortalPVClient(cfg.PortalPV)
		}},
		"portal-storage-asset-ref": {batteryAsset, func() (func(context.Context) (portal.ForwardedResponse, error), error) {
			return newPortalStorageClient(cfg.PortalStorage)
		}},
	} {
		client, err := read.client()
		if err != nil {
			t.Fatal(err)
		}
		response, err := client(ctx)
		if err != nil || bytes.Contains(response.Body, []byte(`"errors"`)) || !bytes.Contains(response.Body, []byte(read.asset)) {
			t.Fatalf("%s: %s, %v", name, response.Body, err)
		}
	}
	if err := runtime.Close(); err != nil {
		t.Fatal(err)
	}

	// An allow-list that names one configured asset selects its resource and
	// its typed read, and no other.
	pool := x509.NewCertPool()
	ca, err := os.ReadFile(certs.caFile)
	if err != nil || !pool.AppendCertsFromPEM(ca) {
		t.Fatalf("CA: %v", err)
	}
	transport := &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: pool, ServerName: "m2m.gateway.test"}}
	defer transport.CloseIdleConnections()
	for _, asset := range []string{batteryAsset, chargerAsset} {
		selected := cfg
		selected.M2MGraphQL = parseGatewayFlags(t,
			"-m2m-graphql-listen", "127.0.0.1:0", "-m2m-graphql-server-name", "m2m.gateway.test",
			"-m2m-graphql-server-cert", certs.serverCertFile, "-m2m-graphql-server-key", certs.serverKeyFile,
			"-m2m-graphql-allowed-assets", asset).M2MGraphQL
		selected.PortalStorage = ebusgateway.PortalStorageConfig{}
		runtime, err := newM2MGraphQLRuntimeWithRoutes(selected, bindings, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = runtime.Close() })
		body, err := json.Marshal(map[string]any{"operationName": "SemanticResources", "query": surfaceResourcesQuery, "variables": map[string]any{"page_size": 64}})
		if err != nil {
			t.Fatal(err)
		}
		httpResponse, err := (&http.Client{Transport: transport}).Post("https://"+runtime.Addr()+"/graphql/m2m/v1", "application/json", bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		var listed struct {
			Data struct {
				Resources string `json:"semantic_resources"`
			} `json:"data"`
			Errors json.RawMessage `json:"errors"`
		}
		raw, err := io.ReadAll(httpResponse.Body)
		_ = httpResponse.Body.Close()
		if err != nil || json.Unmarshal(raw, &listed) != nil || len(listed.Errors) != 0 {
			t.Fatalf("%s: resource list %s, %v", asset, raw, err)
		}
		if got := resourceAssets(t, []byte(listed.Data.Resources)); !slices.Equal(got, []string{asset}) {
			t.Fatalf("allow-list %s lists %v", asset, got)
		}
		for _, other := range []string{batteryAsset, chargerAsset} {
			client, err := m2mgraphql.NewClient(m2mgraphql.ClientConfig{
				URL: "https://" + runtime.Addr() + "/graphql/m2m/v1", ServerName: "m2m.gateway.test", CAFile: certs.caFile,
				ClientCertFile: clientCert, ClientKeyFile: clientKey, AssetRef: other,
			})
			if err != nil {
				t.Fatal(err)
			}
			read := client.StorageCurrent
			if other == chargerAsset {
				read = client.EVSECurrent
			}
			response, err := read(ctx)
			served := err == nil && !bytes.Contains(response.Body, []byte(`"errors"`)) && bytes.Contains(response.Body, []byte(other))
			if served != (other == asset) {
				t.Fatalf("allow-list %s: read of %s = %s, %v", asset, other, response.Body, err)
			}
		}
	}
}

// TestInstancesThatNameOneAssetAreServedWhileOneIsEnabled: the battery and the
// charger may name the same asset; either one keeps it selected.
func TestInstancesThatNameOneAssetAreServedWhileOneIsEnabled(t *testing.T) {
	const asset = "asset:operator:shared"
	composed, _ := serialRecords()
	if len(composed) != 2 {
		t.Fatalf("records = %+v", composed)
	}
	for disabled := range composed {
		records := slices.Clone(composed)
		for i := range records {
			records[i].asset, records[i].Enabled = asset, i != disabled
		}
		host := openPlannedHostForTest(t, records, publishingDrivers(records[0].statusID, "", "observe"))
		if err := host.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		// The references are collected from a map, so the order varies per build.
		for range 32 {
			provider := &hubSemanticSnapshotProvider{hub: newTestSemanticHub(t)}
			serveManagedInstanceAssets(provider, &gatewayComposedSurface{tree: host.site.Tree(), declarations: host.declarations})
			managed, ok := provider.hub.(*managedInstanceCapture)
			if !ok || !slices.Equal(managed.AssetIDs(), []semreg.AssetID{asset}) {
				t.Fatalf("disabled %s: provider %T", records[disabled].Instance, provider.hub)
			}
		}
	}
}

// TestRefusedAssetIdentifierRefusesOnlyItsRecord: the host refuses a whole
// instance set for one identifier it does not accept, so the record that names
// it is refused alone and every other record starts.
func TestRefusedAssetIdentifierRefusesOnlyItsRecord(t *testing.T) {
	options := readAssetOptions(t)
	_, plain := composeAssetOptions(t, options, options.Arguments, nil)
	for _, asset := range []string{options.Battery.Asset, options.Charger.Asset} {
		refused := recordOf(t, managedRecords(plain), asset)
		args := slices.Clone(options.Arguments)
		args[slices.Index(args, asset)] = "not an identifier"
		_, sidecars := composeAssetOptions(t, options, args, nil)
		records := managedRecords(sidecars)
		if len(records) != 2 || slices.ContainsFunc(records, func(record gatewayHostInstance) bool { return record.statusID == refused }) {
			t.Fatalf("%s: records %+v", refused, records)
		}
		entry := (&managedSidecarBindings{sidecars: sidecars}).entry(refused)
		var failure *managedSidecarStartError
		if entry == nil || !errors.As(entry.withheld, &failure) || failure.reason != drivermanager.ReasonConfigInvalid {
			t.Fatalf("%s: entry %+v", refused, entry)
		}
		host := openPlannedHostForTest(t, records, publishingDrivers("", "", "observe"))
		if err := host.Start(context.Background()); err != nil {
			t.Fatalf("%s: %v", refused, err)
		}
	}
}

// TestInstanceAssetsKeyTheWholeInstance varies the kind, the key and the asset
// of a record.
func TestInstanceAssetsKeyTheWholeInstance(t *testing.T) {
	assets := configuredInstanceAssets([]gatewayHostInstance{
		{Kind: "kind.a", Instance: "one", asset: "asset:one"},
		{Kind: "kind.a", Instance: "two", asset: "asset:two"},
		{Kind: "kind.b", Instance: "one", asset: "asset:three"},
		{Kind: "kind.b", Instance: "two"},
	})
	for ref, want := range map[life.Ref]semreg.AssetID{
		{Driver: "kind.a", Instance: "one"}: "asset:one",
		{Driver: "kind.a", Instance: "two"}: "asset:two",
		{Driver: "kind.b", Instance: "one"}: "asset:three",
		{Driver: "kind.b", Instance: "two"}: gatewayInstanceAsset("kind.b", "two"),
		{Driver: "kind.c", Instance: "one"}: gatewayInstanceAsset("kind.c", "one"),
	} {
		if got := assets.of(ref); got != want {
			t.Fatalf("%v: %s, want %s", ref, got, want)
		}
	}
}

// TestPortalActionResolvesAConfiguredAsset: an action of a resource that is
// published under a configured asset still reaches the instance.
func TestPortalActionResolvesAConfiguredAsset(t *testing.T) {
	ctx := context.Background()
	t.Cleanup(resetGatewayComposedSurfaces)
	instances := surfaceHostInstances()
	for i := range instances {
		instances[i].statusID = runtimecontrol.DriverID(instances[i].Instance)
	}
	instances[0].asset = "asset:operator:surface"
	factory := newSurfaceDriverFactory(false)
	opened := openPlannedHostForTest(t, instances, factory)
	if err := opened.Start(ctx); err != nil {
		t.Fatal(err)
	}
	factory.waitRunning(t, opened)
	contributions, err := newGatewayPortalCatalogContributions()
	if err != nil {
		t.Fatal(err)
	}
	source := newGatewayPortalCatalogSource(contributions)
	bindGatewayComposedSurfaces(opened, source)
	publishSurfaceManifests(t, contributions)
	mux := http.NewServeMux()
	registerHTTPPortalRoutes(mux, "/portal", portal.Options{SharedSemanticView: func(context.Context) (semanticview.View, error) {
		return semanticview.View{}, nil
	}}, source)
	catalog := portalDecodeCatalog(t, portalMuxPost(t, mux, "/graphql/portal/v1", `{"operationName":"PortalCatalogV1","variables":{}}`))
	action, digest := portalSurfaceActionFor(t, catalog, "resource:surface:surface.one")
	if action.Source.AssetID != instances[0].asset {
		t.Fatalf("action names asset %s", action.Source.AssetID)
	}
	claim := portalSurfaceClaim(catalog, action, digest, "marker-configured")
	if got := portalInvokeNative(t, mux, "/graphql/portal/v1", claim); got != "surface.one:" {
		t.Fatalf("native = %q", got)
	}
}
