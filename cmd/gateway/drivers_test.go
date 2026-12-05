package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"os"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/internal/drivermanager"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimestate"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

func parseGatewayFlags(t *testing.T, args ...string) ebusgateway.Config {
	t.Helper()
	cfg := ebusgateway.DefaultConfig()
	fs := flag.NewFlagSet("gateway", flag.ContinueOnError)
	bindFlags(fs, &cfg)
	if err := fs.Parse(args); err != nil {
		t.Fatal(err)
	}
	return cfg
}

func TestDriversComposeThreeConfiguredInstances(t *testing.T) {
	cfg := fieldbusConfigFrom(parseGatewayFlags(t, combinedFieldbusFlags(t, nil)...))
	instances, refused := configuredFieldbusInstances(cfg)
	if len(refused) != 0 {
		t.Fatalf("configurations refused: %v", refused)
	}
	if len(instances) != 3 {
		t.Fatalf("configured instances = %v, want three", instances)
	}
	opened, err := openGatewayHost(context.Background(), t.TempDir()+"/state.json", instances, gatewayDriverFactories()...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := opened.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	var want []string
	for _, instance := range instances {
		want = append(want, instance.Kind+"/"+instance.Instance)
	}
	slices.Sort(want)
	if got := opened.planned(); !slices.Equal(got, want) || len(opened.Unmatched()) != 0 {
		t.Fatalf("planned = %v, unmatched = %v, want %v", got, opened.Unmatched(), want)
	}
}

type fieldbusInstanceDocument struct {
	Name           string                     `json:"name"`
	GatewayOptions map[string]json.RawMessage `json:"gateway_options"`
	Instance       json.RawMessage            `json:"instance"`
}

func fieldbusInstanceDocuments(t *testing.T) []fieldbusInstanceDocument {
	t.Helper()
	raw, err := os.ReadFile("testdata/fieldbus-host-instances-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var docs []fieldbusInstanceDocument
	if err := json.Unmarshal(raw, &docs); err != nil {
		t.Fatal(err)
	}
	return docs
}

func (doc fieldbusInstanceDocument) flags(t *testing.T, overrides map[string]string) []string {
	t.Helper()
	args := make([]string, 0, len(doc.GatewayOptions))
	for name, raw := range doc.GatewayOptions {
		value := string(raw)
		if replacement, ok := overrides[name[strings.LastIndex(name, "-can-")+len("-can-"):]]; ok {
			value = replacement
		} else if len(raw) > 0 && raw[0] == '"' {
			if err := json.Unmarshal(raw, &value); err != nil {
				t.Fatal(err)
			}
		}
		args = append(args, "-"+name+"="+value)
	}
	sort.Strings(args)
	return args
}

func combinedFieldbusFlags(t *testing.T, overrides map[string]map[string]string) []string {
	t.Helper()
	var args []string
	for _, doc := range fieldbusInstanceDocuments(t) {
		if doc.Name != "pcs-extended" {
			args = append(args, doc.flags(t, overrides[doc.Name])...)
		}
	}
	return args
}

func TestDriversHostInstanceDocuments(t *testing.T) {
	for _, tc := range fieldbusInstanceDocuments(t) {
		t.Run(tc.Name, func(t *testing.T) {
			cfg := parseGatewayFlags(t, tc.flags(t, nil)...)
			instances, refused := configuredFieldbusInstances(fieldbusConfigFrom(cfg))
			if len(refused) != 0 {
				t.Fatalf("configurations refused: %v", refused)
			}
			if len(instances) != 1 {
				t.Fatalf("configured instances = %d, want one", len(instances))
			}
			state := t.TempDir() + "/state.json"
			got, err := json.Marshal(gatewayHostConfig(state, instances).Instances[0])
			if err != nil {
				t.Fatal(err)
			}
			decode := func(raw []byte) any {
				var value any
				decoder := json.NewDecoder(bytes.NewReader(raw))
				decoder.UseNumber()
				if err := decoder.Decode(&value); err != nil {
					t.Fatal(err)
				}
				return value
			}
			if !reflect.DeepEqual(decode(got), decode(tc.Instance)) {
				t.Fatalf("host instance document = %s\nwant %s", got, tc.Instance)
			}

			host, err := openGatewayHost(context.Background(), state, instances, gatewayDriverFactories()...)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := host.Close(context.Background()); err != nil {
					t.Error(err)
				}
			})
			want := instances[0].Kind + "/" + instances[0].Instance
			if planned, unmatched := host.planned(), host.Unmatched(); !slices.Equal(planned, []string{want}) || len(unmatched) != 0 {
				t.Fatalf("planned = %v, unmatched = %v, want %s", planned, unmatched, want)
			}
		})
	}
}

func TestDriversConfigurationRefusals(t *testing.T) {
	for _, tc := range []struct {
		name      string
		family    fieldbusFamily
		document  string
		overrides map[string]string
	}{
		{"V1.04 invalid cache age", fieldbusV104, "v104", map[string]string{"stale-after": "0s"}},
		{"PCS unsupported selection", fieldbusPCS, "pcs-standard", map[string]string{"release": "1234"}},
		{"LINK unsupported second selection", fieldbusLINK, "link-two-sources", map[string]string{"source-selectors": `[{"source":1,"project_code":"QAAA","release":"0005","contract":"legacy19"},{"source":2,"project_code":"ZZZZ","release":"9011","contract":"release11"}]`}},
		{"PCS invalid stale age", fieldbusPCS, "pcs-standard", map[string]string{"stale-after": "0s"}},
		{"LINK invalid selector", fieldbusLINK, "link-two-sources", map[string]string{"source-selectors": "[]"}},
		{"disabled V1.04 sharing an interface", fieldbusV104, "v104", map[string]string{"enabled": "false", "interface": "synthetic-pcs"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			env := newRCtlEnv(t)
			cfg := parseGatewayFlags(t, combinedFieldbusFlags(t, nil)...)
			valid, refused := configuredFieldbusInstances(fieldbusConfigFrom(cfg))
			if len(refused) != 0 || len(valid) != len(fieldbusStatusIDs) {
				t.Fatalf("fixture instances = %v, refusals = %v", valid, refused)
			}
			cfg = parseGatewayFlags(t, combinedFieldbusFlags(t, map[string]map[string]string{tc.document: tc.overrides})...)
			id := fieldbusStatusIDs[tc.family]
			hub := newTestSemanticHub(t)
			sidecars := prepareManagedSidecars(ctx, cfg, hub, env.guid, nil, nil)
			entry := (&managedSidecarBindings{sidecars: sidecars}).entry(id)
			if entry == nil || entry.runtime != nil {
				t.Fatalf("refused family %s has missing status entry or a constructed runtime", id)
			}
			for _, sibling := range fieldbusStatusIDs {
				if sibling != id && (&managedSidecarBindings{sidecars: sidecars}).entry(sibling) != nil {
					t.Fatalf("valid family %s received a refusal entry", sibling)
				}
			}

			// Run the host with a factory that records every start and opens
			// no interface. A refused instance must never reach the factory.
			started := make(chan driver.InstanceKey, len(valid))
			host, err := openGatewayHost(ctx, env.statePath, sidecars.hostInstances, fieldbusTestFactory{
				gatewayHostTestFactory{kind: driver.DriverKind(valid[0].Kind)}, started,
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := host.Close(ctx); err != nil {
					t.Error(err)
				}
			})
			var wantPlan []string
			var wantStarts []driver.InstanceKey
			for family, instance := range valid {
				if fieldbusFamily(family) != tc.family {
					wantPlan = append(wantPlan, instance.Kind+"/"+instance.Instance)
					wantStarts = append(wantStarts, driver.InstanceKey(instance.Instance))
				}
			}
			slices.Sort(wantPlan)
			planned := slices.DeleteFunc(host.planned(), func(ref string) bool {
				return !strings.HasPrefix(ref, valid[0].Kind+"/")
			})
			if !slices.Equal(planned, wantPlan) {
				t.Fatalf("fieldbus plan = %v, want %v", planned, wantPlan)
			}
			if err := host.Start(ctx); err != nil {
				t.Fatal(err)
			}
			var gotStarts []driver.InstanceKey
			env.waitFor("valid sibling starts", func() bool {
				for len(started) > 0 {
					gotStarts = append(gotStarts, <-started)
				}
				return len(gotStarts) >= len(wantStarts)
			})
			slices.Sort(gotStarts)
			slices.Sort(wantStarts)
			if !slices.Equal(gotStarts, wantStarts) {
				t.Fatalf("host starts = %v, want %v", gotStarts, wantStarts)
			}

			store := runtimestate.New(runtimestate.Options{Path: env.statePath})
			if _, err := store.Load(ctx); err != nil {
				t.Fatal(err)
			}
			if err := store.EagerPersistInstanceGUID(ctx, env.guid, runtimestate.IdentitySourceCLIOverride); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := store.Stop(ctx); err != nil {
					t.Error(err)
				}
			})
			var failures atomic.Int32
			control := startGatewayRuntimeControl(ctx, gatewayRuntimeControlOptions{
				Sidecars: sidecars, Store: store, Hub: hub, InstanceGUID: env.guid, OnError: func(err error) {
					var failure *runtimecontrol.LifecycleError
					if errors.As(err, &failure) && failure.DriverID == id && failure.Kind == runtimecontrol.KindStart {
						failures.Add(1)
					}
				},
			})
			t.Cleanup(func() {
				if err := control.CloseAdmission(ctx); err != nil {
					t.Error(err)
				}
			})
			service := control.Service()
			if service == nil {
				t.Fatal("runtime control service did not start")
			}
			var status runtimecontrol.DriverStatus
			env.waitFor("refused family status", func() bool {
				status, _ = service.Get(id)
				return status.ObservedState == drivermanager.ObservedFailed
			})
			if status.Reason != drivermanager.ReasonConfigInvalid || failures.Load() != 1 {
				t.Fatalf("status = %+v, failed starts = %d, want CONFIG_INVALID after one attempt", status, failures.Load())
			}
		})
	}
}

type fieldbusTestFactory struct {
	gatewayHostTestFactory
	started chan<- driver.InstanceKey
}

func (f fieldbusTestFactory) Construct(_ context.Context, plan driver.InstancePlan) (driver.Instance, error) {
	return fieldbusTestInstance{key: plan.Instance, started: f.started}, nil
}

type fieldbusTestInstance struct {
	gatewayHostTestInstance
	key     driver.InstanceKey
	started chan<- driver.InstanceKey
}

func (i fieldbusTestInstance) Start(context.Context, driver.Session) error {
	i.started <- i.key
	return nil
}

func TestTCPHostRecordPreservesConfiguredOperands(t *testing.T) {
	endpoint := tcpHostTransport{Endpoint: "tcp://host.example.invalid:502", DialTimeout: 750 * time.Millisecond}
	pacing := &tcpHostPacing{Gap: 200 * time.Millisecond, Settle: time.Second, Cycle: 15 * time.Second, BackoffFloor: 5 * time.Second, BackoffCeiling: 300 * time.Second}
	record, err := tcpHostRecord("test-driver", "site-a", endpoint, "site-a", "test-family", []byte{2, 1}, pacing)
	if err != nil {
		t.Fatal(err)
	}
	if record.Kind != "test-driver" || record.Instance != "site-a" || !record.Enabled {
		t.Fatal("configured host identity changed")
	}
	if string(record.Transport) != `{"endpoint":"tcp://host.example.invalid:502","dial_timeout":750000000}` {
		t.Fatalf("transport changed: %s", record.Transport)
	}
	want := `{"label":"site-a","family":"test-family","units":[2,1],"pacing":{"gap":200000000,"settle":1000000000,"cycle":15000000000,"backoff_floor":5000000000,"backoff_ceiling":300000000000}}`
	if string(record.Options) != want {
		t.Fatalf("configured options changed: %s", record.Options)
	}
}

func TestTCPHostRecordOmitsUnspecifiedPacingAndUnits(t *testing.T) {
	record, err := tcpHostRecord("test-driver", "site-a", tcpHostTransport{}, "site-a", "test-family", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if string(record.Options) != `{"label":"site-a","family":"test-family"}` {
		t.Fatalf("unspecified options entered the host record: %s", record.Options)
	}
}
