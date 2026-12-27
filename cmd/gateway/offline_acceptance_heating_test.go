package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math/big"
	"net/http"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gatewaycore "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/drivermanager"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/tree"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

var composedHeatingFamilies = []struct {
	name       string
	controller bool
}{
	{"controller-capable", true},
	{"boiler-only", false},
}

func composedHeatingWire(controller bool) *pf02Wire {
	wire := &pf02Wire{connectedBarrierWire: connectedBarrierWire{connectedCountingWire: newConnectedPublicationWire()}}
	if !controller {
		clear(wire.site.b524)
	}
	for i := byte(2); i <= 0x0a && controller; i++ {
		wire.site.local(0x02, i, 0x0002, siteU16(0))
	}
	return wire
}

type composedHeatingHTTP struct {
	client *http.Client
	base   string
}

// pf02CallTool uses a fixed synthetic host. Rewrite only the HTTP authority
// when the lifecycle fixture supplies the ordinary loopback HTTP listener.
func (h composedHeatingHTTP) mcpClient() *http.Client {
	client := *h.client
	client.Transport = composedHeatingTransport{base: strings.TrimPrefix(h.base, "http://"), next: http.DefaultTransport}
	return &client
}

type composedHeatingTransport struct {
	base string
	next http.RoundTripper
}

func (transport composedHeatingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	out := req.Clone(req.Context())
	out.URL.Host = transport.base
	out.Host = transport.base
	return transport.next.RoundTrip(out)
}

func (h composedHeatingHTTP) graph(ctx context.Context, instance, selection string) (map[string]any, error) {
	var view map[string]any
	err := h.query(ctx, fmt.Sprintf(`{ owned: %s(instance:%q) { %s } }`, busViewField, instance, selection), &view)
	return view, err
}

// query posts one GraphQL document and decodes its "owned" field.
func (h composedHeatingHTTP) query(ctx context.Context, query string, out any) error {
	body, err := json.Marshal(map[string]string{"query": query})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.base+"/graphql", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := h.client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	var result struct {
		Data   struct{ Owned json.RawMessage }
		Errors []json.RawMessage
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK || len(result.Errors) != 0 {
		return fmt.Errorf("GraphQL status %d, errors %s", resp.StatusCode, result.Errors)
	}
	return json.Unmarshal(result.Data.Owned, out)
}

// The two served semantic surfaces: the MCP snapshot tool and the GraphQL
// snapshot field.
var composedHeatingSurfaces = []string{"semantic_mcp", "graphql"}

type composedHeatingAsset struct {
	AssetID  string `json:"asset_id"`
	Reason   string `json:"unavailable_reason"`
	Snapshot *struct {
		Sources []struct {
			ID      string `json:"source_id"`
			Epoch   string `json:"source_epoch_id"`
			Proto   string `json:"protocol_id"`
			Profile string `json:"profile_id"`
			State   string `json:"state"`
		} `json:"sources"`
		Resources []struct {
			ID     string `json:"resource_id"`
			Kind   string `json:"kind"`
			Anchor struct {
				Slot string `json:"slot"`
			} `json:"anchor"`
		} `json:"resources"`
		Facts []struct {
			Key struct {
				Fact       string `json:"fact_id"`
				Dimensions []struct {
					Value struct {
						Text string `json:"text"`
					} `json:"value"`
				} `json:"dimensions"`
			} `json:"key"`
			Candidates []struct {
				Epoch  string `json:"source_epoch_id"`
				Origin struct {
					Source string `json:"source_id"`
					Epoch  string `json:"source_epoch_id"`
				} `json:"origin"`
				Quality struct {
					Validity     string `json:"validity"`
					Availability string `json:"availability"`
					Freshness    string `json:"freshness"`
				} `json:"quality"`
				Times struct {
					Received struct {
						Nanos string `json:"unix_nanoseconds"`
					} `json:"received_at"`
				} `json:"times"`
				Value struct {
					Quantity *struct {
						Number struct {
							Coefficient string `json:"coefficient"`
							Exponent    int    `json:"exponent10"`
						} `json:"number"`
						Unit string `json:"unit"`
					} `json:"quantity"`
				} `json:"value"`
			} `json:"candidates"`
		} `json:"facts"`
	} `json:"snapshot"`
}

const composedHeatingSnapshotSelection = `assets { asset_id unavailable_reason snapshot {
	sources { source_id source_epoch_id protocol_id profile_id state }
	resources { resource_id kind anchor { slot } }
	facts { key { fact_id dimensions { value { text } } } candidates {
		source_epoch_id origin { source_id source_epoch_id }
		quality { validity availability freshness }
		times { received_at { unix_nanoseconds } }
		value { quantity { number { coefficient exponent10 } unit } }
	} }
} }`

// composedHeatingAssetID is the asset the host assigns to the configured instance.
func composedHeatingAssetID(t *testing.T, instance string) semreg.AssetID {
	t.Helper()
	surface := gatewayComposedSurfaceState.Load()
	if surface == nil || surface.declarations == nil {
		t.Fatal("the gateway composed no configured instances")
	}
	ref := heatingRef
	ref.Instance = driver.InstanceKey(instance)
	return surface.declarations.assets.of(ref)
}

func (h composedHeatingHTTP) semantic(ctx context.Context, surface string, asset semreg.AssetID) (composedHeatingAsset, error) {
	var view struct {
		Assets []composedHeatingAsset `json:"assets"`
	}
	var err error
	if surface == "graphql" {
		err = h.query(ctx, fmt.Sprintf(`{ owned: semantic_snapshot(asset_ids:[%q]) { %s } }`, asset, composedHeatingSnapshotSelection), &view)
	} else {
		err = pf02CallTool(ctx, h.mcpClient(), "semantic_v1_snapshot_get", map[string]any{"asset_ids": []semreg.AssetID{asset}}, &view)
	}
	if err != nil {
		return composedHeatingAsset{}, fmt.Errorf("%s: %w", surface, err)
	}
	if len(view.Assets) != 1 || view.Assets[0].AssetID != string(asset) {
		return composedHeatingAsset{}, fmt.Errorf("%s: response does not name asset %s: %+v", surface, asset, view.Assets)
	}
	return view.Assets[0], nil
}

// composedHeatingFact is one expected observation: the fact, the kind and native
// slot of its resource, and the exact value in the served unit. The values are
// the fixture register values converted by hand.
type composedHeatingFact struct{ fact, kind, slot, value, unit string }

// composedHeatingFacts lists the boiler observations of either profile and, with
// a controller, its own observations.
func composedHeatingFacts(t *testing.T, controller bool, heatingLimit, firstZone string) []composedHeatingFact {
	t.Helper()
	boiler := controllerlessSerial(controllerlessCatalogPart(t, "Boiler"))
	var facts []composedHeatingFact
	if heatingLimit != "" {
		facts = append(facts, composedHeatingFact{"thermal.limit.heat_generator_heating_flow_temperature_maximum",
			"resource.heat_generator", boiler, heatingLimit, "unit.kelvin"})
	}
	if controller {
		facts = append(facts,
			composedHeatingFact{"thermal.measurement.air_temperature", "resource.zone", "02/03/00", firstZone, "unit.kelvin"},
			composedHeatingFact{"thermal.measurement.air_temperature", "resource.zone", "02/03/01", "294.65", "unit.kelvin"},
			composedHeatingFact{"thermal.measurement.system_water_pressure", "resource.thermal_system", "02/00/00", "162500", "unit.pascal"},
			composedHeatingFact{"thermal.measurement.dhw_temperature", "resource.domestic_hot_water", "02/01/00", "321.65", "unit.kelvin"})
	}
	return facts
}

// composedHeatingPublished identifies the publication a semantic read served.
type composedHeatingPublished struct{ source, epoch string }

// checkComposedHeatingSemantic requires every expected fact from the asset's one
// current source, on its native resource, observed after notBefore.
func checkComposedHeatingSemantic(served composedHeatingAsset, controller bool, want []composedHeatingFact, notBefore time.Time) (composedHeatingPublished, error) {
	var published composedHeatingPublished
	snapshot := served.Snapshot
	if served.Reason != "" || snapshot == nil {
		return published, fmt.Errorf("no publication: %q", served.Reason)
	}
	if len(snapshot.Sources) != 1 {
		return published, fmt.Errorf("%d sources, want one", len(snapshot.Sources))
	}
	source := snapshot.Sources[0]
	for _, fact := range snapshot.Facts {
		for _, candidate := range fact.Candidates {
			if candidate.Origin.Source != source.ID || candidate.Origin.Epoch != source.Epoch || candidate.Epoch != source.Epoch {
				return published, fmt.Errorf("%s: origin %+v is not the current source %+v", fact.Key.Fact, candidate.Origin, source)
			}
		}
	}
	// The protocol and profile names belong to the driver. The profile must be
	// one of the configured driver kind.
	if source.ID == "" || source.Epoch == "" || source.State != "current" ||
		source.Proto == "" || !strings.HasPrefix(source.Profile, heatingKind+".") {
		return published, fmt.Errorf("unexpected source %+v", source)
	}
	published = composedHeatingPublished{source.ID, source.Epoch}
	type resource struct{ kind, slot string }
	resources := make(map[string]resource)
	kinds := make(map[string]int)
	for _, r := range snapshot.Resources {
		resources[r.ID] = resource{r.Kind, r.Anchor.Slot}
		kinds[r.Kind]++
	}
	if !controller && (kinds["resource.zone"] != 0 || kinds["resource.equipment"] != 0 || kinds["resource.domestic_hot_water"] != 0) {
		return published, fmt.Errorf("controller resources without a controller: %v", kinds)
	}
	if controller {
		identified := slices.ContainsFunc(snapshot.Resources, func(r struct {
			ID     string `json:"resource_id"`
			Kind   string `json:"kind"`
			Anchor struct {
				Slot string `json:"slot"`
			} `json:"anchor"`
		}) bool {
			return r.Kind == "resource.equipment" && r.Anchor.Slot == controllerlessSerial("0000000001")
		})
		if kinds["resource.zone"] != 2 || !identified {
			return published, fmt.Errorf("controller resources missing: %v (identified %t)", kinds, identified)
		}
	}
	for _, expected := range want {
		matches := 0
		for _, fact := range snapshot.Facts {
			if fact.Key.Fact != expected.fact || len(fact.Key.Dimensions) != 1 {
				continue
			}
			if got := resources[fact.Key.Dimensions[0].Value.Text]; got != (resource{expected.kind, expected.slot}) {
				continue
			}
			matches++
			if len(fact.Candidates) != 1 {
				return published, fmt.Errorf("%s: %d candidates", expected.fact, len(fact.Candidates))
			}
			candidate := fact.Candidates[0]
			quantity := candidate.Value.Quantity
			if quantity == nil || quantity.Unit != expected.unit {
				return published, fmt.Errorf("%s: value %+v, want %s %s", expected.fact, quantity, expected.value, expected.unit)
			}
			got, ok := new(big.Rat).SetString(quantity.Number.Coefficient + "e" + strconv.Itoa(quantity.Number.Exponent))
			exact, valid := new(big.Rat).SetString(expected.value)
			if !ok || !valid || got.Cmp(exact) != 0 {
				return published, fmt.Errorf("%s at %s: %v, want %s", expected.fact, expected.slot, got, expected.value)
			}
			if q := candidate.Quality; q.Validity != "good" || q.Availability != "available" || q.Freshness != "fresh" {
				return published, fmt.Errorf("%s: quality %+v", expected.fact, q)
			}
			nanos, err := strconv.ParseInt(candidate.Times.Received.Nanos, 10, 64)
			if at := time.Unix(0, nanos); err != nil || at.Before(notBefore) || at.After(time.Now()) {
				return published, fmt.Errorf("%s: observation time %s outside this acquisition", expected.fact, at)
			}
		}
		if matches != 1 {
			return published, fmt.Errorf("%s on %s %s: %d facts, want one", expected.fact, expected.kind, expected.slot, matches)
		}
	}
	return published, nil
}

// waitSemantic waits until both semantic surfaces serve the expected facts of one
// publication and returns it.
func (h composedHeatingHTTP) waitSemantic(t *testing.T, ctx context.Context, asset semreg.AssetID, controller bool, want []composedHeatingFact, notBefore time.Time) composedHeatingPublished {
	t.Helper()
	var published [2]composedHeatingPublished
	for i, surface := range composedHeatingSurfaces {
		tick := time.NewTicker(100 * time.Millisecond)
		defer tick.Stop()
		for {
			served, err := h.semantic(ctx, surface, asset)
			if err == nil {
				published[i], err = checkComposedHeatingSemantic(served, controller, want, notBefore)
			}
			if err == nil {
				break
			}
			select {
			case <-ctx.Done():
				t.Fatalf("%s publication of %s: %v: %v", surface, asset, err, ctx.Err())
			case <-tick.C:
			}
		}
	}
	if published[0] != published[1] {
		t.Fatalf("semantic surfaces serve different publications: %+v", published)
	}
	return published[0]
}

const composedHeatingSelection = `
	boiler_status { state { water_pressure flame_active flow_temperature } }
	zones { id state { zone_room_temperature } }
	solar { collector_temperature_c pump_active }
	fm5_semantic_mode
`

func composedHeatingPressure(view map[string]any) any {
	return controllerlessPath(view, "boiler_status", "state", "water_pressure")
}

func composedHeatingFamilyReady(view map[string]any, controller bool, pressure, firstTemp float64) bool {
	if composedHeatingPressure(view) != pressure ||
		controllerlessPath(view, "boiler_status", "state", "flame_active") != true {
		return false
	}
	zones, _ := view["zones"].([]any)
	if !controller {
		return len(zones) == 0 && view["fm5_semantic_mode"] == "ABSENT" &&
			controllerlessPath(view, "solar", "collector_temperature_c") == nil &&
			controllerlessPath(view, "boiler_status", "state", "flow_temperature") == nil
	}
	if len(zones) != 2 || controllerlessPath(view, "solar", "collector_temperature_c") != 55.5 ||
		controllerlessPath(view, "solar", "pump_active") != true {
		return false
	}
	for i, want := range []float64{firstTemp, 21.5} {
		zone, _ := zones[i].(map[string]any)
		if zone["id"] != fmt.Sprintf("zone-%d", i+1) || controllerlessPath(zone, "state", "zone_room_temperature") != want {
			return false
		}
	}
	return true
}

func requireComposedHeatingValues(t *testing.T, view map[string]any, controller bool, pressure, firstTemp float64) {
	t.Helper()
	if !composedHeatingFamilyReady(view, controller, pressure, firstTemp) {
		t.Fatalf("incomplete heating observation (controller=%t, pressure=%g, first zone=%g): %v", controller, pressure, firstTemp, view)
	}
}

// Poll the served view at a lower rate than the adapter runs. Retain the last
// response or error so a timeout identifies the missing part of the cut.
func awaitComposedHeatingView(t *testing.T, ctx context.Context, label string, read func() (map[string]any, error), ready func(map[string]any) bool) {
	t.Helper()
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		view, err := read()
		if err == nil && ready(view) {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("%s: last response %v, error %v: %v", label, view, err, ctx.Err())
		case <-tick.C:
		}
	}
}

func (h composedHeatingHTTP) waitFamily(t *testing.T, ctx context.Context, controller bool, pressure, firstTemp float64) {
	t.Helper()
	awaitComposedHeatingView(t, ctx, "family GraphQL publication", func() (map[string]any, error) {
		return h.graph(ctx, heatingInstanceKey, composedHeatingSelection)
	}, func(view map[string]any) bool {
		return composedHeatingFamilyReady(view, controller, pressure, firstTemp)
	})
}

// waitSemanticRetired waits until both semantic surfaces show the publication's
// source retired with no fact left.
func (h composedHeatingHTTP) waitSemanticRetired(t *testing.T, ctx context.Context, asset semreg.AssetID, published composedHeatingPublished) {
	t.Helper()
	for _, surface := range composedHeatingSurfaces {
		awaitConnectedCondition(t, ctx, surface+" retirement of "+string(asset), func() bool {
			served, err := h.semantic(ctx, surface, asset)
			if err != nil || served.Snapshot == nil || len(served.Snapshot.Sources) != 1 {
				return false
			}
			source := served.Snapshot.Sources[0]
			return source.ID == published.source && source.Epoch == published.epoch &&
				source.State == "retired" && len(served.Snapshot.Facts) == 0
		})
	}
}

func TestComposedHeatingReads(t *testing.T) {
	for _, family := range composedHeatingFamilies {
		t.Run(family.name, func(t *testing.T) {
			t.Run("native-mcp-scopes", func(t *testing.T) {
				wire := composedHeatingWire(family.controller)
				wire.flight = &pf02Flight{entered: make(chan struct{}), release: make(chan struct{})}
				ctx, client, before := pf02StartGateway(t, wire, family.controller)
				devices, modules := 1, 0
				if family.controller {
					devices, modules = 3, 1
				}
				_, keys := pf02WaitForMethods(t, ctx, client, devices)
				if got := pf02FunctionModules(t, keys); len(got) != modules {
					t.Fatalf("function module keys = %v, want %d: %v", got, modules, keys)
				}
				for _, point := range composedHeatingExpectedTemperatures(family.controller) {
					observation, err := composedHeatingPoint(ctx, client, heatingInstanceKey, point.kind)
					if err != nil {
						t.Fatal(err)
					}
					checkComposedHeatingScope(t, observation, point.kind)
					// A slow sweep can age a point past its freshness bound, or not
					// have observed it, before this read. Such a point keeps its
					// identity and omits its value.
					switch observation.Value.Status {
					case tree.StatusStale, tree.StatusAbsent:
						if len(observation.Value.Encoded) != 0 || len(observation.Value.Raw) != 0 {
							t.Fatalf("%s native %s temperature still serves a value: %+v", observation.Value.Status, point.kind, observation.Value)
						}
					case tree.StatusCurrent, tree.StatusLiveOnly:
						if string(observation.Value.Encoded) != point.value {
							t.Fatalf("retained native %s temperature: %s, want %s", point.kind, observation.Value.Encoded, point.value)
						}
					default:
						t.Fatalf("retained native %s temperature has status %q", point.kind, observation.Value.Status)
					}
				}
				if got := wire.sent(); got != before || before.symbols == 0 || before.arbitrations == 0 {
					t.Fatalf("retained scope reads changed wire activity: %+v -> %+v", before, got)
				}
			})
			t.Run("native-mcp-fresh", func(t *testing.T) {
				started := time.Now()
				fixture := newComposedHeatingEndpoint(t, family.controller, false, false)
				_, h := startComposedHeating(t, fixture, nil, nil)
				// Finding a controller point lists hundreds of retained nodes.
				ctx, cancel := context.WithTimeout(t.Context(), composedHeatingAcquisitionBound)
				defer cancel()
				client := h.mcpClient()
				for _, point := range composedHeatingExpectedTemperatures(family.controller) {
					checkComposedHeatingNative(t, ctx, client, started, point.kind, point.value)
				}
			})
			t.Run("semantic-mcp-and-graphql", func(t *testing.T) {
				started := time.Now()
				fixture := newComposedHeatingEndpoint(t, family.controller, false, false)
				// Startup fills everything but the measured temperatures, which
				// arrive on the first state tick. The request timeout outlasts
				// the reads made while one exchange is held.
				_, h := startComposedHeating(t, fixture, nil, func(cfg *gatewaycore.Config) {
					cfg.SemanticStateInterval = composedHeatingReadInterval
					cfg.SemanticConfigInterval = time.Hour
					cfg.ScanRequestTimeout = composedHeatingHeldTimeout
					cfg.SemanticRequestTimeout = composedHeatingHeldTimeout
				})
				ctx, cancel := context.WithTimeout(t.Context(), composedHeatingAcquisitionBound)
				defer cancel()
				// The family views carry what the semantic pack does not: the
				// boiler status and the admitted module.
				h.waitFamily(t, ctx, family.controller, 1.5, 20.5)
				client := h.mcpClient()
				awaitComposedHeatingView(t, ctx, "family MCP publication", func() (map[string]any, error) {
					return composedHeatingMCPView(ctx, client)
				}, func(view map[string]any) bool {
					return composedHeatingFamilyReady(view, family.controller, 1.5, 20.5)
				})
				asset := composedHeatingAssetID(t, heatingInstanceKey)
				want := composedHeatingFacts(t, family.controller, "348.15", "293.65")
				published := h.waitSemantic(t, ctx, asset, family.controller, want, started)

				// Hold the next scheduled exchange. Acquisition has one bus and
				// one exchange on it, so a read that needed the wire could not
				// finish while the reply is withheld.
				wire := fixture.initial
				fixture.holdNext.Store(true)
				select {
				case <-fixture.entered:
				case <-ctx.Done():
					t.Fatalf("no scheduled exchange reached the wire: %v", ctx.Err())
				}
				before := wire.sent()
				if before.arbitrations == 0 || before.symbols == 0 {
					t.Fatalf("no configured acquisition traffic: %+v", before)
				}
				readCtx, cancelRead := context.WithTimeout(ctx, composedHeatingHeldTimeout/2)
				defer cancelRead()
				for _, surface := range composedHeatingSurfaces {
					served, err := h.semantic(readCtx, surface, asset)
					if err != nil {
						t.Fatal(err)
					}
					if got, err := checkComposedHeatingSemantic(served, family.controller, want, started); err != nil || got != published {
						t.Fatalf("%s read: publication %+v, want %+v: %v", surface, got, published, err)
					}
				}
				mcpView, err := composedHeatingMCPView(readCtx, client)
				if err != nil {
					t.Fatal(err)
				}
				requireComposedHeatingValues(t, mcpView, family.controller, 1.5, 20.5)
				gqlView, err := h.graph(readCtx, heatingInstanceKey, composedHeatingSelection)
				if err != nil {
					t.Fatal(err)
				}
				requireComposedHeatingValues(t, gqlView, family.controller, 1.5, 20.5)
				if after := wire.sent(); after != before {
					t.Fatalf("semantic reads changed wire activity: %+v -> %+v", before, after)
				}
				fixture.releaseReply()
				awaitConnectedCondition(t, ctx, "acquisition continues after the held reply", func() bool {
					return wire.sent().arbitrations > before.arbitrations
				})
			})
		})
	}
	t.Run("controllerless-discovery", testComposedHeatingDiscovery)
}

// composedHeatingAcquisitionBound stops a hung wait that spans an acquisition.
// An instrumented controller acquisition on a loaded host takes minutes; a
// passing run returns as soon as its condition holds.
const composedHeatingAcquisitionBound = 8 * pf02PhaseTimeout

// composedHeatingReadInterval spaces the state ticks of the read case, so a
// publication stays fresh while it is read. composedHeatingHeldTimeout bounds
// the exchange held during those reads. The controllerless case discovers at
// composedHeatingDiscoveryInterval and takes composedHeatingQuiet of silence
// before a probe to mean that the probe is a periodic one.
const (
	composedHeatingReadInterval      = 20 * time.Second
	composedHeatingHeldTimeout       = 2 * pf02PhaseTimeout
	composedHeatingDiscoveryInterval = 20 * time.Second
	composedHeatingQuiet             = 10 * time.Second
)

type composedHeatingTemperature struct{ kind, value string }

func composedHeatingExpectedTemperatures(controller bool) []composedHeatingTemperature {
	points := []composedHeatingTemperature{{"boiler", "40"}}
	if controller {
		points = append(points, composedHeatingTemperature{"controller", "42.5"})
	}
	return points
}

func checkComposedHeatingNative(t *testing.T, ctx context.Context, client *http.Client, started time.Time, kind, want string) {
	t.Helper()
	observation := waitComposedHeatingNative(t, ctx, client, kind, want)
	checkComposedHeatingScope(t, observation, kind)
	switch {
	case observation.Value.ReceivedAt != nil:
		ns, err := strconv.ParseInt(string(observation.Value.ReceivedAt.UnixNanoseconds), 10, 64)
		if at := time.Unix(0, ns); err != nil || at.Before(started) || at.After(time.Now()) {
			t.Fatalf("native %s observation time outside acquisition: %s (%v)", kind, at, err)
		}
	case observation.Value.Age != nil:
		age, err := strconv.ParseUint(string(*observation.Value.Age), 10, 64)
		if err != nil || age > uint64(time.Since(started)) {
			t.Fatalf("native %s observation age outside acquisition: %s (%v)", kind, *observation.Value.Age, err)
		}
	default:
		t.Fatalf("native %s temperature has no observation time or age", kind)
	}

	parent := observation.Parent
	if parent == "" || parent == observation.Key.Node {
		t.Fatalf("native %s device has no distinct parent node: %+v", kind, observation)
	}
	for _, mutation := range []struct {
		name, code string
		change     func(*driver.MemberKey)
	}{
		{"namespace", "dangling_reference", func(key *driver.MemberKey) { key.Namespace = "fixture.other" }},
		{"instance", "invalid_value", func(key *driver.MemberKey) { key.Instance = "different-instance" }},
		{"node", "dangling_reference", func(key *driver.MemberKey) { key.Node = parent }},
		{"local", "dangling_reference", func(key *driver.MemberKey) { key.Local = "different_point" }},
	} {
		invalid := observation.Key
		mutation.change(&invalid)
		err := pf02CallTool(ctx, client, "driver_member_get", map[string]any{"key": invalid}, &composedHeatingNative{})
		var refusal *pf02ToolError
		if !errors.As(err, &refusal) || refusal.Code != mutation.code {
			t.Errorf("altered %s = %v, want %s", mutation.name, err, mutation.code)
		}
	}
}

func checkComposedHeatingScope(t *testing.T, observation composedHeatingNative, kind string) {
	t.Helper()
	if observation.Descriptor.Namespace != heatingKind || observation.Descriptor.Instance.Instance != heatingInstanceKey ||
		observation.Descriptor.Ref == "" || observation.Descriptor.Ref != observation.Value.Ref ||
		observation.Descriptor.Unit != "unit.celsius" {
		t.Fatalf("scoped native %s observation: %+v", kind, observation)
	}
}

func waitComposedHeatingNative(t *testing.T, ctx context.Context, client *http.Client, kind, want string) composedHeatingNative {
	t.Helper()
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	var key driver.MemberKey
	var parent driver.NodeID
	for {
		var observation composedHeatingNative
		var err error
		if key.Node == "" {
			observation, err = composedHeatingPoint(ctx, client, heatingInstanceKey, kind)
			key, parent = observation.Key, observation.Parent
		} else {
			observation.Key, observation.Parent = key, parent
			err = pf02CallTool(ctx, client, "driver_member_get", map[string]any{"key": key}, &observation)
		}
		if err != nil && !errors.Is(err, errComposedHeatingPointMissing) {
			var refusal *pf02ToolError
			if !errors.As(err, &refusal) || refusal.Code != "dangling_reference" {
				t.Fatalf("lookup of native %s temperature: %v", kind, err)
			}
			key = driver.MemberKey{}
		}
		if err == nil && string(observation.Value.Encoded) == want && observation.Value.Freshness == semreg.FreshnessFresh &&
			(observation.Value.Status == tree.StatusLiveOnly || observation.Value.Status == tree.StatusCurrent) {
			return observation
		}
		select {
		case <-ctx.Done():
			t.Fatalf("fresh native %s temperature %s: last status %v, freshness %v, value %s, error %v: %v",
				kind, want, observation.Value.Status, observation.Value.Freshness, observation.Value.Encoded, err, ctx.Err())
		case <-tick.C:
		}
	}
}

func composedHeatingMCPView(ctx context.Context, client *http.Client) (map[string]any, error) {
	return composedHeatingMCPMembers(ctx, client, "boiler_status", "zones", "solar", "fm5_semantic_mode")
}

// composedHeatingMCPMembers reads the named query members of the primary.
func composedHeatingMCPMembers(ctx context.Context, client *http.Client, names ...string) (map[string]any, error) {
	root, err := composedHeatingRoot(ctx, client)
	if err != nil {
		return nil, err
	}
	node, err := tree.ParseNodePath("/" + string(root))
	if err != nil {
		return nil, err
	}
	node.Driver, node.Instance = heatingRef.Driver, heatingRef.Instance
	view := make(map[string]any)
	for _, name := range names {
		key := driver.MemberKey{
			Namespace: heatingKind, Instance: heatingRef.Instance,
			Node: driver.NodeID(node.NodeID()), Local: driver.MemberID("query." + name),
		}
		var reply composedHeatingNative
		if err := pf02CallTool(ctx, client, "driver_member_get", map[string]any{"key": key}, &reply); err != nil {
			return nil, fmt.Errorf("read %s: %w", name, err)
		}
		if reply.Descriptor.Namespace != key.Namespace || reply.Descriptor.Instance.Instance != key.Instance ||
			reply.Descriptor.Local != string(key.Local) || reply.Descriptor.Ref == "" || reply.Descriptor.Ref != reply.Value.Ref {
			return nil, fmt.Errorf("semantic member %v returned a different identity: %+v", key, reply.Descriptor)
		}
		var value any
		if err := json.Unmarshal(reply.Value.Encoded, &value); err != nil {
			return nil, fmt.Errorf("decode semantic member %v: %w", key, err)
		}
		view[name] = value
	}
	return view, nil
}

func composedHeatingRoot(ctx context.Context, client *http.Client) (driver.NodeID, error) {
	var root struct{ Root driver.NodeID }
	err := pf02CallTool(ctx, client, "driver_namespaces_list", map[string]any{}, &root)
	return root.Root, err
}

var errComposedHeatingPointMissing = errors.New("retained temperature member is absent")

type composedHeatingNative struct {
	Key        driver.MemberKey `json:"-"`
	Parent     driver.NodeID    `json:"-"`
	Descriptor tree.Descriptor
	Value      tree.Value
}

func composedHeatingPoint(ctx context.Context, client *http.Client, instance, kind string) (composedHeatingNative, error) {
	root, err := composedHeatingRoot(ctx, client)
	if err != nil {
		return composedHeatingNative{}, err
	}
	type point struct {
		node, parent driver.NodeID
	}
	var points []point
	queue := []driver.NodeID{root}
	for len(queue) != 0 {
		node := queue[0]
		queue = queue[1:]
		members, err := composedHeatingMembers(ctx, client, instance, node)
		if err != nil {
			return composedHeatingNative{}, err
		}
		for _, member := range members {
			switch {
			case member.Node == "":
			case member.Descriptor.Contract != retainedPointContract:
				queue = append(queue, member.Node)
			case string(member.Descriptor.NodeKind) == "native.device."+kind:
				points = append(points, point{member.Node, node})
			}
		}
	}

	// A controller retains hundreds of points, one node each. Search them side
	// by side so that a value is still fresh when it is found.
	search, stop := context.WithCancel(ctx)
	defer stop()
	var (
		mu      sync.Mutex
		found   *composedHeatingNative
		failure error
		workers sync.WaitGroup
	)
	next := make(chan point)
	for range 4 {
		workers.Go(func() {
			for candidate := range next {
				members, err := composedHeatingMembers(search, client, instance, candidate.node)
				mu.Lock()
				if err != nil && search.Err() == nil {
					failure = err
					stop()
				}
				for _, member := range members {
					if member.Key.Local == "flow_temperature" && found == nil {
						found = &composedHeatingNative{Key: member.Key, Parent: candidate.parent}
						stop()
					}
				}
				mu.Unlock()
			}
		})
	}
feed:
	for _, candidate := range points {
		select {
		case next <- candidate:
		case <-search.Done():
			break feed
		}
	}
	close(next)
	workers.Wait()
	switch {
	case failure != nil:
		return composedHeatingNative{}, failure
	case found == nil && ctx.Err() != nil:
		return composedHeatingNative{}, ctx.Err()
	case found == nil:
		return composedHeatingNative{}, fmt.Errorf("%s/%s: %w", instance, kind, errComposedHeatingPointMissing)
	}
	result := *found
	err = pf02CallTool(ctx, client, "driver_member_get", map[string]any{"key": result.Key}, &result)
	return result, err
}

// composedHeatingMembers reads every page of one node from one tree cut.
func composedHeatingMembers(ctx context.Context, client *http.Client, instance string, node driver.NodeID) ([]pf02Member, error) {
	args := map[string]any{"namespace": heatingKind, "instance": instance, "node": node, "page_size": 100}
	var members []pf02Member
	for {
		var page struct {
			Members []pf02Member
			Cut     tree.CutID
			Next    string
		}
		if err := pf02CallTool(ctx, client, "driver_members_list", args, &page); err != nil {
			return nil, err
		}
		members = append(members, page.Members...)
		if page.Next == "" {
			return members, nil
		}
		args["cut"], args["page_token"] = page.Cut, page.Next
	}
}

type composedHeatingEndpoint struct {
	endpoint     *scriptedEndpoint
	initial      *pf02Wire
	next         *pf02Wire
	roots        atomic.Int64
	pressures    atomic.Int64
	hold         atomic.Bool
	holdNext     atomic.Bool // holds whichever exchange comes next
	entered      chan struct{}
	release      chan struct{}
	releaseReply func()
	ended        chan int
}

func newComposedHeatingEndpoint(t *testing.T, controller, heatPump, sibling bool) *composedHeatingEndpoint {
	t.Helper()
	fixture := &composedHeatingEndpoint{
		endpoint: newScriptedEndpoint(t, false),
		initial:  composedHeatingWire(controller),
		next:     composedHeatingWire(controller),
		entered:  make(chan struct{}), release: make(chan struct{}), ended: make(chan int, 16),
	}
	boiler := controllerlessDevice{
		deviceID: "BAI00", serialRaw: controllerlessSerialRaw(controllerlessCatalogPart(t, "Boiler")),
	}
	if heatPump {
		// Without a serial number the heat pump cannot root the thermal graph.
		boiler = controllerlessDevice{deviceID: "EHP00"}
	}
	for _, wire := range []*pf02Wire{fixture.initial, fixture.next} {
		wire.flight = &pf02Flight{}
		wire.flight.once.Do(func() {}) // count reserved drain reads without arming PF02 withdrawal
		wire.identities = map[byte]controllerlessDevice{connectedSiteAddresses.heatSource: boiler}
		if controller {
			wire.identities[connectedSiteAddresses.controller] = controllerlessDevice{
				deviceID: "CTLV2", serialRaw: controllerlessSerialRaw("0000000001"),
			}
		}
	}
	limit := composedHeatingLimitRegister(t, fixture.initial)
	if sibling {
		fixture.initial.site.b509[connectedPressureRegister] = siteU16(704) // 2.75 bar in 1/256 bar steps
		fixture.initial.site.b509[limit] = siteU16(65 * 16)
	}
	fixture.next.site.b509[connectedPressureRegister] = siteU16(832) // 3.25 bar
	fixture.next.site.b509[limit] = siteU16(70 * 16)
	if controller {
		fixture.next.site.local(0x03, 0, 0x000F, siteF32(23.5))
	}
	// The held read feeds a semantic fact: the first zone temperature with a
	// controller, the heating flow limit without one.
	heldTarget, heldSecondary := connectedSiteAddresses.heatSource, byte(pf02ReadSecondary)
	heldData := []byte{connectedSiteCommands.read, byte(limit >> 8), byte(limit & 0xff)}
	if controller {
		heldTarget, heldSecondary = connectedSiteAddresses.controller, 0x24
		heldData = []byte{0x02, 0x00, 0x03, 0x00, 0x0F, 0x00}
	}
	fixture.releaseReply = sync.OnceFunc(func() { close(fixture.release) })
	t.Cleanup(fixture.releaseReply)
	fixture.endpoint.mu.Lock()
	fixture.endpoint.onClose = func(index int) {
		select {
		case fixture.ended <- index:
		default:
		}
	}
	fixture.endpoint.busReply = func(session *scriptedSession) func(byte, byte) error {
		wire := fixture.initial
		if session.index != 1 {
			wire = fixture.next
		}
		return func(command, data byte) error {
			if command == scriptRequestStart {
				_ = wire.StartArbitration(data)
				return session.write(scriptEncode(scriptReplyStarted, data))
			}
			wire.mu.Lock()
			wasAnswered := wire.answered
			wire.mu.Unlock()
			reply := wire.adapterSend(data)
			wire.mu.Lock()
			var request []byte
			if !wasAnswered && wire.answered && len(wire.telegram) >= 6 {
				request = bytes.Clone(wire.telegram)
			}
			wire.mu.Unlock()
			if len(request) >= 6 {
				switch {
				case request[1] == connectedSiteAddresses.controller && request[2] == pf02ReadPrimary && request[3] == 0x24 && !controller:
					fixture.roots.Add(1)
				case request[1] == connectedSiteAddresses.heatSource && request[2] == pf02ReadPrimary && request[3] == pf02ReadSecondary &&
					bytes.Equal(request[5:len(request)-1], []byte{connectedSiteCommands.read, 0x02, 0x00}):
					fixture.pressures.Add(1)
				}
			}
			held := len(request) >= 6 && request[1] == heldTarget && request[2] == pf02ReadPrimary &&
				request[3] == heldSecondary && bytes.Equal(request[5:len(request)-1], heldData)
			if session.index == 1 && len(request) >= 6 && len(reply) > 2 &&
				((held && fixture.hold.CompareAndSwap(true, false)) || fixture.holdNext.CompareAndSwap(true, false)) {
				// Echo the last request symbol normally. Hold only the
				// predecessor's response behind the release barrier.
				if err := session.writeRaw(reply[:2]); err != nil {
					return err
				}
				reply = reply[2:]
				close(fixture.entered)
				<-fixture.release
			}
			return session.writeRaw(reply)
		}
	}
	fixture.endpoint.mu.Unlock()
	return fixture
}

func composedHeatingConfig(cfg *gatewaycore.Config, address string, controller bool) {
	cfg.TransportConfig.Protocol = gatewaycore.TransportENH
	cfg.TransportConfig.Network = "tcp"
	cfg.TransportConfig.Address = address
	cfg.TransportConfig.Dial = nil
	cfg.TransportConfig.DialTimeout = time.Second
	cfg.ScanOnStart = true
	cfg.ScanInterval = time.Hour
	cfg.ScanSource = connectedSiteAddresses.initiator
	cfg.ScanSourceAuto = false
	cfg.StartupSource.Source = &cfg.ScanSource
	cfg.StartupProbeTargets = []byte{connectedSiteAddresses.heatSource}
	if controller {
		cfg.StartupProbeTargets = append(cfg.StartupProbeTargets, connectedSiteAddresses.controller)
	}
	// Race instrumentation pushes a synthetic exchange past 100 ms, which would
	// leave a value unobserved.
	cfg.ScanRequestTimeout = time.Second
	cfg.EnableStaticSeedTable = false
	cfg.BroadcastListen = false
	cfg.ObserveFirstEnabled = false
	cfg.BackgroundScanInterval = 0
	cfg.SemanticDiscoveryInterval = time.Hour
	// Discovery publishes zone presence. The recurring state task fills
	// the temperatures, and the system task refreshes controller flow. The
	// ticks leave the bus free for the low-priority boiler tiers.
	cfg.SemanticStateInterval = 5 * time.Second
	cfg.SemanticConfigInterval = time.Minute
	cfg.SemanticEnergyInterval = time.Hour
	cfg.SemanticRegulatorRecheckInterval = time.Hour
	cfg.SemanticRequestTimeout = time.Second
}

const composedHeatingSibling = "heating-sibling"

// composedHeatingLimitRegister finds the heating flow limit of an unchanged
// synthetic site by its seeded 75 °C, in 1/16 °C.
func composedHeatingLimitRegister(t *testing.T, wire *pf02Wire) uint16 {
	t.Helper()
	var found []uint16
	for register, value := range wire.site.b509 {
		if bytes.Equal(value, siteU16(75*16)) {
			found = append(found, register)
		}
	}
	if len(found) != 1 {
		t.Fatalf("synthetic site registers holding 75 °C: %v, want one", found)
	}
	return found[0]
}

// A declared instance carries its own cache path; the default one would be
// written beside the test sources.
func composedHeatingDeclaration(t *testing.T, address, instance string) map[string]any {
	t.Helper()
	cfg, _ := parseGatewayFlagSet(t, "-semantic-cache-path="+filepath.Join(t.TempDir(), "semantic.json"))
	composedHeatingConfig(&cfg, address, false)
	record := heatingHostInstance(cfg, true)
	return map[string]any{
		"kind": record.Kind, "instance": instance, "transport": record.Transport, "options": record.Options,
	}
}

func startComposedHeating(t *testing.T, fixture *composedHeatingEndpoint, declarations []map[string]any, configure func(*gatewaycore.Config)) (*rctlProcess, composedHeatingHTTP) {
	t.Helper()
	options := rctlProcessOptions{mcp: true, startBound: pf02PhaseTimeout, config: func(cfg *gatewaycore.Config) {
		_, controller := fixture.initial.identities[connectedSiteAddresses.controller]
		composedHeatingConfig(cfg, fixture.endpoint.bound(), controller)
		if configure != nil {
			configure(cfg)
		}
	}}
	if len(declarations) > 0 {
		raw, err := json.Marshal(declarations)
		if err != nil {
			t.Fatal(err)
		}
		_, fs := parseGatewayFlagSet(t, "-host-instances="+string(raw))
		prior := flag.CommandLine
		flag.CommandLine = fs
		t.Cleanup(func() { flag.CommandLine = prior })
	}
	process := newRCtlEnv(t).start(options)
	return process, composedHeatingHTTP{
		client: &http.Client{Timeout: pf02PhaseTimeout},
		base:   strings.TrimSuffix(process.mcpURL, "/mcp"),
	}
}

func (h composedHeatingHTTP) waitPressure(t *testing.T, ctx context.Context, instance string, want float64) {
	t.Helper()
	var got any
	var err error
	defer func() {
		if t.Failed() {
			t.Logf("%s last pressure %v, request error %v", instance, got, err)
		}
	}()
	awaitConnectedCondition(t, ctx, instance+" pressure publication", func() bool {
		var view map[string]any
		view, err = h.graph(ctx, instance, "boiler_status { state { water_pressure } }")
		got = composedHeatingPressure(view)
		return err == nil && got == want
	})
}

func testComposedHeatingDiscovery(t *testing.T) {
	t.Run("absent-controller-cadence", func(t *testing.T) {
		logs := captureProcessLogs(t)
		fixture := newComposedHeatingEndpoint(t, false, false, false)
		_, h := startComposedHeating(t, fixture, nil, func(cfg *gatewaycore.Config) {
			cfg.SemanticRegulatorAbsenceGrace = 3 * time.Second
			cfg.SemanticRegulatorRecheckInterval = time.Second
			cfg.SemanticStateInterval = 2 * time.Second
			cfg.SemanticConfigInterval = 4 * time.Second
			cfg.SemanticDiscoveryInterval = composedHeatingDiscoveryInterval
		})
		ctx, cancel := context.WithTimeout(t.Context(), composedHeatingAcquisitionBound)
		defer cancel()
		h.waitPressure(t, ctx, heatingInstanceKey, 1.5)
		awaitConnectedCondition(t, ctx, "fallback suspended at ABSENT", func() bool {
			lines := logs.text()
			return strings.Contains(lines, "semantic_regulator_absence state=ABSENT capability=ControllerNone") &&
				strings.Contains(lines, "semantic_discovery_fallback_suspended regulator_state=ABSENT")
		})
		roots := fixture.roots.Load()
		if roots == 0 {
			t.Fatal("wire saw no controller probe before ABSENT")
		}
		// Probes queued before ABSENT are a few seconds apart. A probe that
		// follows a longer silence is a periodic discovery.
		periodicDiscovery := func() (int64, time.Time) {
			t.Helper()
			last, since := fixture.roots.Load(), time.Now()
			for {
				select {
				case <-time.After(100 * time.Millisecond):
				case <-ctx.Done():
					t.Fatalf("no periodic discovery while absent: %v", ctx.Err())
				}
				got := fixture.roots.Load()
				if got == last {
					continue
				}
				silent := time.Since(since)
				last, since = got, time.Now()
				if silent >= composedHeatingQuiet {
					return got, since
				}
			}
		}
		roots, first := periodicDiscovery()
		// The window spans a configured state tick and a configuration tick.
		// None of them may probe the absent controller.
		select {
		case <-time.After(5 * time.Second):
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		if got := fixture.roots.Load(); got != roots {
			t.Fatalf("fallback sent controller probes during absence: %d -> %d", roots, got)
		}
		_, second := periodicDiscovery()
		if gap := second.Sub(first); gap < composedHeatingDiscoveryInterval-5*time.Second || gap > composedHeatingDiscoveryInterval+10*time.Second {
			t.Fatalf("absent controller probed after %s, want the %s discovery interval", gap, composedHeatingDiscoveryInterval)
		}
		view, err := h.graph(ctx, heatingInstanceKey, composedHeatingSelection)
		if err != nil {
			t.Fatal(err)
		}
		requireComposedHeatingValues(t, view, false, 1.5, 20.5)
		// The controller begins answering wire requests after ABSENT without
		// a seeded registry entry or a test-triggered discovery.
		wire := fixture.initial
		wire.site.mu.Lock()
		wire.site.addRegulatorRegisters()
		wire.site.addZoneRegisters()
		wire.site.addCircuitRegisters()
		for i := byte(2); i <= 0x0a; i++ {
			wire.site.local(0x02, i, 0x0002, siteU16(0))
		}
		wire.site.addModuleRegisters()
		wire.site.addSlotRegisters()
		wire.site.mu.Unlock()
		h.waitFamily(t, ctx, true, 1.5, 20.5)
	})

	t.Run("unsupported-heat-source", func(t *testing.T) {
		fixture := newComposedHeatingEndpoint(t, false, true, false)
		_, h := startComposedHeating(t, fixture, nil, func(cfg *gatewaycore.Config) {
			cfg.BootLiveTimeout = 3 * time.Second
			// The install default. An unclassified identity leaves a configured
			// source unadmitted, so polling would never start.
			cfg.ScanSourceAuto = true
			cfg.StartupSource.Source = nil
		})
		ctx, cancel := context.WithTimeout(t.Context(), pf02PhaseTimeout)
		defer cancel()
		const selections = "boiler_status { state { water_pressure } } bus_summary { status { startup { phase reason } } }"
		awaitConnectedCondition(t, ctx, "unsupported heat source startup reason", func() bool {
			view, err := h.graph(ctx, heatingInstanceKey, selections)
			return err == nil && view["boiler_status"] == nil &&
				controllerlessPath(view, "bus_summary", "status", "startup", "phase") == "DEGRADED" &&
				controllerlessPath(view, "bus_summary", "status", "startup", "reason") == "no_supported_heat_source_path"
		})
		view, err := composedHeatingMCPMembers(ctx, h.mcpClient(), "bus_summary")
		if err != nil {
			t.Fatal(err)
		}
		if controllerlessPath(view, "bus_summary", "status", "startup", "reason") != "no_supported_heat_source_path" ||
			fixture.pressures.Load() != 0 || fixture.initial.identityProbes.Load() == 0 {
			t.Fatalf("unsupported heat source: startup %+v, identity probes %d, pressure reads %d",
				view, fixture.initial.identityProbes.Load(), fixture.pressures.Load())
		}
	})
}

func TestComposedHeatingLifecycle(t *testing.T) {
	for _, family := range composedHeatingFamilies {
		t.Run(family.name, func(t *testing.T) {
			for _, condition := range []string{"degraded", "reset", "partial-failure", "stale-generation", "identity-conflict", "cleanup"} {
				t.Run(condition, func(t *testing.T) { testComposedHeatingLifecycle(t, family.controller, condition) })
			}
		})
	}
}

func testComposedHeatingLifecycle(t *testing.T, controller bool, condition string) {
	logs := captureProcessLogs(t)
	primary := newComposedHeatingEndpoint(t, controller, false, false)
	var declarations []map[string]any
	var sibling, conflict *composedHeatingEndpoint
	if condition == "partial-failure" || condition == "cleanup" {
		sibling = newComposedHeatingEndpoint(t, false, false, true)
		declarations = append(declarations, composedHeatingDeclaration(t, sibling.endpoint.bound(), composedHeatingSibling))
	}
	if condition == "identity-conflict" {
		conflict = newComposedHeatingEndpoint(t, controller, false, false)
		conflict.initial.site.b509[composedHeatingLimitRegister(t, conflict.initial)] = siteU16(60 * 16)
		if controller {
			conflict.initial.site.local(0x03, 0, 0x000F, siteF32(25.5))
		}
		declarations = append(declarations, composedHeatingDeclaration(t, conflict.endpoint.bound(), heatingInstanceKey))
	}
	// Without a controller the only semantic input is the heating flow limit,
	// which the driver reads again only minutes later. The predecessor's first
	// read of it is therefore the one held.
	heldAtStart := condition == "stale-generation" && !controller
	if heldAtStart {
		primary.initial.site.b509[composedHeatingLimitRegister(t, primary.initial)] = siteU16(60 * 16)
		primary.hold.Store(true)
	}
	started := time.Now()
	process, h := startComposedHeating(t, primary, declarations, nil)
	ctx, cancel := context.WithTimeout(t.Context(), composedHeatingAcquisitionBound)
	defer cancel()
	t.Cleanup(primary.releaseReply)
	h.waitFamily(t, ctx, controller, 1.5, 20.5)
	// The member read live before the fault is the one read after it.
	var live driver.MemberKey
	if condition == "degraded" || condition == "partial-failure" || condition == "cleanup" {
		live = waitComposedHeatingNative(t, ctx, h.mcpClient(), "boiler", "40").Key
	}
	wireBefore := primary.initial.sent()
	if wireBefore.symbols == 0 || wireBefore.arbitrations == 0 {
		t.Fatalf("no primary acquisition: %+v", wireBefore)
	}
	asset := composedHeatingAssetID(t, heatingInstanceKey)
	want := composedHeatingFacts(t, controller, "348.15", "293.65")
	var published composedHeatingPublished
	if !heldAtStart {
		published = h.waitSemantic(t, ctx, asset, controller, want, started)
	}
	var siblingAsset semreg.AssetID
	var siblingPublished composedHeatingPublished
	siblingWant := composedHeatingFacts(t, false, "338.15", "")
	if sibling != nil {
		h.waitPressure(t, ctx, composedHeatingSibling, 2.75)
		if sibling.initial.sent().arbitrations == 0 {
			t.Fatal("sibling did not acquire its own value")
		}
		siblingAsset = composedHeatingAssetID(t, composedHeatingSibling)
		if siblingAsset == asset {
			t.Fatalf("both instances publish asset %s", asset)
		}
		siblingPublished = h.waitSemantic(t, ctx, siblingAsset, false, siblingWant, started)
	}
	// siblingContinues requires the sibling's unchanged publication on both
	// surfaces and further exchanges on its own wire.
	siblingContinues := func() {
		t.Helper()
		before := sibling.initial.sent()
		h.waitPressure(t, ctx, composedHeatingSibling, 2.75)
		if got := h.waitSemantic(t, ctx, siblingAsset, false, siblingWant, started); got != siblingPublished {
			t.Fatalf("sibling publication changed: %+v -> %+v", siblingPublished, got)
		}
		awaitConnectedCondition(t, ctx, "further sibling acquisition", func() bool {
			return sibling.initial.sent().arbitrations > before.arbitrations
		})
		if sibling.endpoint.sessionCount() != 1 {
			t.Fatalf("healthy sibling opened %d sessions", sibling.endpoint.sessionCount())
		}
	}

	// The condition has its own bound, apart from the first acquisition. A
	// restart acquires again.
	var cancelCondition context.CancelFunc
	ctx, cancelCondition = context.WithTimeout(t.Context(), composedHeatingAcquisitionBound)
	defer cancelCondition()

	switch condition {
	case "degraded", "partial-failure":
		primary.endpoint.refuse()
		primary.endpoint.drop()
		logs.waitMatch(t, 0, processRefused)
		awaitConnectedCondition(t, ctx, "failed primary transport with explicit reason", func() bool {
			status := process.mcpGet()
			switch drivermanager.ObservedState(status.ObservedState) {
			case drivermanager.ObservedBackoff, drivermanager.ObservedFailed, drivermanager.ObservedDegraded:
				return status.Reason != "" && status.Reason != string(drivermanager.ReasonNone)
			default:
				return false
			}
		})
		awaitComposedHeatingClose(t, ctx, primary, 1)
		assertComposedHeatingWithdrawn(t, ctx, h, live)
		h.waitSemanticRetired(t, ctx, asset, published)
		if sibling != nil {
			siblingContinues()
		}
	case "identity-conflict":
		id := declaredHostStatusID(heatingRef)
		awaitConnectedCondition(t, ctx, "duplicate instance admission refusal", func() bool {
			return slices.ContainsFunc(process.mcpList().Drivers, func(status rctlWireDriver) bool {
				return status.DriverID == string(id) && status.Reason == string(drivermanager.ReasonConfigInvalid)
			})
		})
		if conflict.endpoint.sessionCount() != 0 || conflict.initial.sent().arbitrations != 0 {
			t.Fatal("duplicate configured identity opened a transport")
		}
		h.waitPressure(t, ctx, heatingInstanceKey, 1.5)
		if got := h.waitSemantic(t, ctx, asset, controller, want, started); got != published {
			t.Fatalf("duplicate changed the admitted publication: %+v -> %+v", published, got)
		}
	case "cleanup":
		process.decide(runtimecontrol.MethodStop)
		stopped := process.waitObservedWithin(drivermanager.ObservedStopped, pf02PhaseTimeout)
		if stopped.Reason != drivermanager.ReasonOperatorStopped {
			t.Fatalf("stop settled with reason %s", stopped.Reason)
		}
		awaitComposedHeatingClose(t, ctx, primary, 1)
		assertComposedHeatingWithdrawn(t, ctx, h, live)
		h.waitSemanticRetired(t, ctx, asset, published)
		siblingContinues()
		if primary.endpoint.sessionCount() != 1 {
			t.Fatal("cleanup reopened the stopped endpoint")
		}
	case "reset", "stale-generation":
		old := composedHeatingStart(t, process)
		var held pf02WireActivity
		if condition == "stale-generation" {
			// The held reply carries a value no publication has served.
			if controller {
				primary.initial.site.mu.Lock()
				primary.initial.site.local(0x03, 0, 0x000F, siteF32(25.5))
				primary.hold.Store(true)
				primary.initial.site.mu.Unlock()
			}
			select {
			case <-primary.entered:
				held = primary.initial.sent()
			case <-ctx.Done():
				t.Fatalf("waiting for the predecessor reply: %v", ctx.Err())
			}
		}
		restarted := time.Now()
		process.decide(runtimecontrol.MethodRestart)
		h.waitFamily(t, ctx, controller, 3.25, 23.5)
		successorWant := composedHeatingFacts(t, controller, "343.15", "296.65")
		successor := h.waitSemantic(t, ctx, asset, controller, successorWant, restarted)
		fresh := composedHeatingStart(t, process)
		// The host generation counts within one epoch; a restarted driver
		// publishes under a new epoch.
		if fresh.Epoch == old.Epoch {
			t.Fatalf("replacement reused predecessor generation: %+v -> %+v", old, fresh)
		}
		if successor.epoch != string(fresh.Epoch) || !heldAtStart &&
			(successor.source != published.source || published.epoch != string(old.Epoch)) {
			t.Fatalf("replacement did not publish a new generation: %+v -> %+v", published, successor)
		}
		if condition == "stale-generation" {
			primary.releaseReply()
		}
		awaitComposedHeatingClose(t, ctx, primary, 1)
		view, err := h.graph(ctx, heatingInstanceKey, composedHeatingSelection)
		if err != nil || !composedHeatingFamilyReady(view, controller, 3.25, 23.5) ||
			primary.endpoint.sessionCount() != 2 || primary.next.sent().arbitrations == 0 {
			t.Fatalf("successor GraphQL read after predecessor close: %v, %v, opens %d", view, err, primary.endpoint.sessionCount())
		}
		view, err = composedHeatingMCPView(ctx, h.mcpClient())
		if err != nil || !composedHeatingFamilyReady(view, controller, 3.25, 23.5) {
			t.Fatalf("successor MCP read after predecessor close: %v, %v", view, err)
		}
		for _, surface := range composedHeatingSurfaces {
			served, err := h.semantic(ctx, surface, asset)
			if err != nil {
				t.Fatal(err)
			}
			if got, err := checkComposedHeatingSemantic(served, controller, successorWant, restarted); err != nil || got != successor {
				t.Fatalf("%s after predecessor close: publication %+v, want %+v: %v", surface, got, successor, err)
			}
		}
		if condition == "stale-generation" && primary.initial.sent().arbitrations != held.arbitrations {
			t.Fatalf("retired wire began another arbitration: %+v -> %+v", held, primary.initial.sent())
		}
	}
}

func composedHeatingStart(t *testing.T, process *rctlProcess) life.NativeStart {
	t.Helper()
	publication := process.control.publication
	publication.mu.Lock()
	defer publication.mu.Unlock()
	if publication.start.Epoch == "" {
		t.Fatal("publication has no admitted epoch")
	}
	return publication.start
}

func awaitComposedHeatingClose(t *testing.T, ctx context.Context, fixture *composedHeatingEndpoint, want int) {
	t.Helper()
	select {
	case closed := <-fixture.ended:
		if closed != want {
			t.Fatalf("closed session %d, want %d", closed, want)
		}
	case <-ctx.Done():
		t.Fatalf("waiting for endpoint close: %v", ctx.Err())
	}
}

func assertComposedHeatingWithdrawn(t *testing.T, ctx context.Context, h composedHeatingHTTP, key driver.MemberKey) {
	t.Helper()
	var value composedHeatingNative
	if err := pf02CallTool(ctx, h.mcpClient(), "driver_member_get", map[string]any{"key": key}, &value); err != nil {
		var refusal *pf02ToolError
		if !errors.As(err, &refusal) || refusal.Code != "dangling_reference" {
			t.Fatalf("reading withdrawn instance: %v", err)
		}
		return
	}
	switch value.Value.Status {
	case tree.StatusCurrent, tree.StatusLiveOnly, tree.StatusChanged:
		t.Fatalf("withdrawn instance retained a live observation: %+v", value.Value)
	}
}
