package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/graphql"
	"github.com/Project-Helianthus/helianthus-gateway/internal/drivermanager"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimestate"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/tree"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

func parseGatewayFlags(t *testing.T, args ...string) ebusgateway.Config {
	t.Helper()
	cfg, _ := parseGatewayFlagSet(t, args...)
	return cfg
}

func parseGatewayFlagSet(t *testing.T, args ...string) (ebusgateway.Config, *flag.FlagSet) {
	t.Helper()
	cfg := ebusgateway.DefaultConfig()
	fs := flag.NewFlagSet("gateway", flag.ContinueOnError)
	bindFlags(fs, &cfg)
	if err := fs.Parse(args); err != nil {
		t.Fatal(err)
	}
	return cfg, fs
}

func TestDriversHostFlagRequiresStrictJSON(t *testing.T) {
	const valid = `{"kind":"example","instance":"one","transport":{},"options":{}}`
	for _, input := range []string{
		`null`, `{}`, `[`, `[] []`, `[null]`, `[[]]`, strings.Replace(valid, "example", "\xff", 1),
		`[{"instance":"one","transport":{},"options":{}}]`,
		`[{"kind":"example","transport":{},"options":{}}]`,
		`[{"kind":"example","instance":"one","options":{}}]`,
		`[{"kind":"example","instance":"one","transport":{}}]`,
		`[{"Kind":"example","instance":"one","transport":{},"options":{}}]`,
		`[{"kind":null,"instance":"one","transport":{},"options":{}}]`,
		`[{"kind":"example","instance":1,"transport":{},"options":{}}]`,
		`[{"kind":"example","instance":"one","transport":null,"options":{}}]`,
		`[{"kind":"example","instance":"one","transport":{},"options":[]}]`,
		`[` + strings.TrimSuffix(valid, "}") + `,"kind":"other"}]`,
		`[` + strings.TrimSuffix(valid, "}") + `,"enabled":true}]`,
		`[` + valid + `,` + strings.Replace(valid, `"options":{}`, `"options":{"extra":1}`, 1) + `]`,
	} {
		t.Run(input, func(t *testing.T) {
			cfg := ebusgateway.DefaultConfig()
			fs := flag.NewFlagSet("gateway", flag.ContinueOnError)
			fs.SetOutput(io.Discard)
			bindFlags(fs, &cfg)
			if err := fs.Parse([]string{"-host-instances=" + input}); err == nil {
				t.Fatal("invalid declaration accepted")
			}
		})
	}
	for _, args := range [][]string{nil, {"-host-instances="}, {"-host-instances=[]"}} {
		_, fs := parseGatewayFlagSet(t, args...)
		if got := declaredHostInstances(fs); len(got) != 0 {
			t.Fatalf("default declarations = %v", got)
		}
	}
	_, fs := parseGatewayFlagSet(t, `-host-instances=[`+valid+`,`+
		strings.Replace(valid, `"instance":"one"`, `"instance":"two"`, 1)+`,`+
		strings.Replace(valid, `"kind":"example"`, `"kind":"other"`, 1)+`]`)
	if got := declaredHostInstances(fs); len(got) != 3 {
		t.Fatalf("distinct pairs = %v, want three", got)
	}
}

func TestDriversPlanDocumentedHostDeclaration(t *testing.T) {
	raw := readHostDeclarations(t, "read.json")
	page, err := os.ReadFile("../../docs/architecture/managed-sidecar-composition.md")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(page, []byte("gateway -host-instances='"+strings.TrimSpace(string(raw))+"'")) {
		t.Fatal("the operator declaration differs from the planned fixture")
	}
	var example []struct {
		Kind, Instance     string
		Transport, Options json.RawMessage
	}
	if err := json.Unmarshal(raw, &example); err != nil || len(example) != 1 {
		t.Fatalf("expected one declaration: %v", err)
	}
	want := example[0]
	sidecars := composeHostDeclarations(t, string(raw))
	if !slices.ContainsFunc(sidecars.hostInstances, func(instance gatewayHostInstance) bool {
		return instance.Kind == want.Kind && instance.Instance == want.Instance && instance.Enabled &&
			bytes.Equal(instance.Transport, want.Transport) && bytes.Equal(instance.Options, want.Options)
	}) {
		t.Fatal("the host did not receive the exact configured operands")
	}
	host := openPlannedHostForTest(t, sidecars.hostInstances, gatewayDriverFactories()...)
	if got, unmatched := enabledHostRefs(host), host.Unmatched(); !slices.Equal(got, []string{want.Kind + "/" + want.Instance}) || len(unmatched) != 0 {
		t.Fatalf("planned = %v, unmatched = %v, want %s/%s and no unmatched", got, unmatched, want.Kind, want.Instance)
	}
	t.Logf("planned = %v, unmatched = %v", enabledHostRefs(host), host.Unmatched())
}

func TestDriversPlanPeerHostDeclaration(t *testing.T) {
	const kind = "ee" + "busreg"
	const instance = "peer-east"
	factories := gatewayDriverFactories()
	if len(factories) != 3 {
		t.Fatalf("registered factories = %d, want three", len(factories))
	}
	kinds := factories[2].Descriptor().Kinds
	if len(kinds) != 1 || string(kinds[0]) != kind {
		t.Fatalf("peer factory kinds = %v, want only %q", kinds, kind)
	}
	primaryRef := kind + "/" + string(peerStatusID)
	peerRef := kind + "/" + instance
	stateRoot := t.TempDir() + "/peer-state"
	peer := fmt.Sprintf(`{"kind":%q,"instance":%q,"transport":{},"options":{
		"Enabled":true,"StateRoot":%q,"Interface":"test-peer",
		"ListenAddress":"192.0.2.10:4711","PairingPolicy":"closed"}}`, kind, instance, stateRoot)
	var siblings []json.RawMessage
	if err := json.Unmarshal(readHostDeclarations(t, "read.json"), &siblings); err != nil || len(siblings) != 1 {
		t.Fatalf("expected one sibling declaration: %v", err)
	}
	sibling := string(siblings[0])
	refused := strings.Replace(peer, `"PairingPolicy":"closed"`, `"PairingPolicy":"open"`, 1)
	for _, tc := range []struct {
		name            string
		input           string
		want            string
		wantRefusal     bool
		compareBaseline bool
	}{
		{name: "peer only", input: peer, want: peerRef},
		{name: "existing plan", input: sibling, want: "modbusreg/evse-east", compareBaseline: true},
		{name: "refused peer", input: refused + "," + sibling, want: "modbusreg/evse-east", wantRefusal: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sidecars := composeHostDeclarations(t, "["+tc.input+"]")
			if tc.wantRefusal {
				assertHostConfigurationRefusal(t, sidecars, kind, instance)
			}
			host := openPlannedHostForTest(t, sidecars.hostInstances, gatewayDriverFactories()...)
			if got, unmatched := enabledHostRefs(host), host.Unmatched(); !slices.Equal(got, []string{tc.want}) || len(unmatched) != 0 {
				t.Fatalf("enabled plan = %v, unmatched = %v, want only %s enabled", got, unmatched, tc.want)
			}
			if tc.compareBaseline {
				baseline := openPlannedHostForTest(t, sidecars.hostInstances, gatewayDriverFactories()[:2]...)
				if got, want := host.planned(), baseline.planned(); !slices.Equal(got, want) {
					t.Fatalf("planned instances = %v, want baseline %v", got, want)
				}
			}
			// The host always plans the instance of the flags, here disabled.
			wantPeerPlans := []string{primaryRef}
			if tc.want == peerRef {
				wantPeerPlans = []string{primaryRef, peerRef}
			}
			peerPlans := slices.DeleteFunc(host.planned(), func(ref string) bool {
				return !strings.HasPrefix(ref, kind+"/")
			})
			if !slices.Equal(peerPlans, wantPeerPlans) {
				t.Fatalf("peer plan = %v, want %v", peerPlans, wantPeerPlans)
			}
			if _, err := os.Stat(stateRoot); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("planning touched the peer state root: %v", err)
			}
		})
	}
}

func TestDriversHostPlanRefusalsAndUnmatched(t *testing.T) {
	refused := readHostDeclarations(t, "refused.json")
	_, fs := parseGatewayFlagSet(t, "-host-instances="+string(refused))
	declarations := declaredHostInstances(fs)
	reasons := []string{"configuration object", "belongs to the transport operand", "select one configured"}
	if len(declarations) != len(reasons) {
		t.Fatalf("got %d declared refusals, want %d", len(declarations), len(reasons))
	}
	for i, entry := range declarations {
		factory := gatewayDriverFactories()[1]
		_, err := factory.Plan(driver.Config{Instance: entry.Instance, Enabled: true, Transport: entry.Transport, Options: entry.Options})
		if err == nil || !strings.Contains(err.Error(), reasons[i]) {
			t.Fatalf("driver refusal for %s = %v, want %q", entry.Instance, err, reasons[i])
		}
	}
	known := referenceFieldbusInstance(t)
	raw := strings.TrimSpace(string(refused))
	unknown := fmt.Sprintf(`{"kind":"unknown","instance":%q,"transport":{},"options":{}}`, declarations[0].Instance)
	sidecars := composeHostDeclarations(t, strings.TrimSuffix(raw, "]")+","+unknown+"]",
		fmt.Sprintf(`-fieldbus-instances=[{"interface":"test-a","options":%s}]`, known.Options))
	for _, entry := range declarations {
		assertHostConfigurationRefusal(t, sidecars, entry.Kind, entry.Instance)
	}
	started := make(chan driver.InstanceKey, 1)
	host := openPlannedHostForTest(t, sidecars.hostInstances,
		fieldbusTestFactory{gatewayHostTestFactory{kind: driver.DriverKind(known.Kind)}, started}, gatewayDriverFactories()[1])
	if got, unmatched := enabledHostRefs(host), host.Unmatched(); !slices.Equal(got, []string{known.Kind + "/" + known.Instance}) ||
		!slices.Equal(unmatched, []string{"unknown/" + declarations[0].Instance}) {
		t.Fatalf("planned = %v, unmatched = %v", got, unmatched)
	}
	if err := host.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	env := newRCtlEnv(t)
	env.waitFor("the valid sibling starts", func() bool { return len(started) != 0 })
	if got := <-started; got != driver.InstanceKey(known.Instance) {
		t.Fatalf("started %s, want %s", got, known.Instance)
	}
}

func TestDriversHostSharedExclusivePathRefusesBoth(t *testing.T) {
	var document []json.RawMessage
	if err := json.Unmarshal(readHostDeclarations(t, "read.json"), &document); err != nil || len(document) != 1 {
		t.Fatalf("expected one declaration: %v", err)
	}
	_, fs := parseGatewayFlagSet(t, "-host-instances=["+string(document[0])+"]")
	first := declaredHostInstances(fs)[0]
	second := strings.Replace(string(document[0]), fmt.Sprintf(`"instance": %q`, first.Instance), `"instance": "second"`, 1)
	input := fmt.Sprintf("[%s,%s]", document[0], second)
	sidecars := composeHostDeclarations(t, input)
	assertHostConfigurationRefusal(t, sidecars, first.Kind, first.Instance)
	assertHostConfigurationRefusal(t, sidecars, first.Kind, "second")
	host := openPlannedHostForTest(t, sidecars.hostInstances, gatewayDriverFactories()...)
	if len(enabledHostRefs(host)) != 0 || len(host.Unmatched()) != 0 {
		t.Fatalf("conflicting declarations reached the host: planned %v, unmatched %v", enabledHostRefs(host), host.Unmatched())
	}
}

func TestDriversHostDeclarationCannotReplaceExistingIdentity(t *testing.T) {
	known := referenceFieldbusInstance(t)
	input := fmt.Sprintf(`[{"kind":%q,"instance":%q,"transport":{"interface":"test-b"},"options":%s},
		{"kind":%q,"instance":"second","transport":{"interface":"test-c"},"options":%s}]`,
		known.Kind, known.Instance, known.Options, known.Kind, known.Options)
	sidecars := composeHostDeclarations(t, input,
		fmt.Sprintf(`-fieldbus-instances=[{"interface":"test-a","options":%s}]`, known.Options))
	assertHostConfigurationRefusal(t, sidecars, known.Kind, known.Instance)
	host := openPlannedHostForTest(t, sidecars.hostInstances, gatewayDriverFactories()...)
	if got := enabledHostRefs(host); !slices.Equal(got, []string{known.Kind + "/" + known.Instance, known.Kind + "/second"}) {
		t.Fatalf("host plan = %v", got)
	}
	if !slices.ContainsFunc(sidecars.hostInstances, func(instance gatewayHostInstance) bool {
		return instance.Kind == known.Kind && instance.Instance == known.Instance && string(instance.Transport) == `{"interface":"test-a"}`
	}) {
		t.Fatal("existing instance was replaced")
	}
}

func TestDriversHostClaimIdentityAndShare(t *testing.T) {
	base := driver.TransportClaim{Provider: "réseau", ConfigKey: "café", AccessDomain: "région", Share: driver.ShareSerialized, LinkNodeSlot: "one"}
	for _, tc := range []struct {
		name                        string
		provider, key, domain, slot string
		firstShare, secondShare     driver.ShareMode
		conflict                    bool
	}{
		{"provider", "other", "café", "région", "one", driver.ShareExclusive, driver.ShareExclusive, false},
		{"config key", "réseau", "other", "région", "one", driver.ShareExclusive, driver.ShareExclusive, false},
		{"access domain", "réseau", "café", "other", "one", driver.ShareExclusive, driver.ShareExclusive, false},
		{"slot", "réseau", "café", "région", "two", driver.ShareExclusive, driver.ShareExclusive, true},
		{"normalized provider", "re\u0301seau", "café", "région", "one", driver.ShareExclusive, driver.ShareExclusive, true},
		{"normalized config key", "réseau", "cafe\u0301", "région", "one", driver.ShareExclusive, driver.ShareExclusive, true},
		{"normalized access domain", "réseau", "café", "re\u0301gion", "one", driver.ShareExclusive, driver.ShareExclusive, true},
		{"both serialized", "réseau", "café", "région", "one", driver.ShareSerialized, driver.ShareSerialized, false},
		{"first exclusive", "réseau", "café", "région", "one", driver.ShareExclusive, driver.ShareSerialized, true},
		{"second exclusive", "réseau", "café", "région", "one", driver.ShareSerialized, driver.ShareExclusive, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			first := base
			first.Share = tc.firstShare
			second := driver.TransportClaim{Provider: tc.provider, ConfigKey: tc.key, AccessDomain: tc.domain, Share: tc.secondShare, LinkNodeSlot: tc.slot}
			if got := conflictingHostClaims([][]driver.TransportClaim{{first}, {second}}); !slices.Equal(got, []bool{tc.conflict, tc.conflict}) {
				t.Fatalf("conflicts = %v, want %t for both claims", got, tc.conflict)
			}
		})
	}
}

func readHostDeclarations(t *testing.T, name string) []byte {
	t.Helper()
	raw, err := os.ReadFile("testdata/host-declarations/" + name)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func openPlannedHostForTest(t *testing.T, instances []gatewayHostInstance, factories ...driver.Factory) *gatewayHost {
	t.Helper()
	ctx := context.Background()
	host, err := openGatewayHost(ctx, t.TempDir()+"/state.json", instances, factories...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := host.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	return host
}

func enabledHostRefs(host *gatewayHost) []string {
	var refs []string
	for _, entry := range host.site.Runtime().Plan().Instances {
		if entry.Enabled {
			refs = append(refs, entry.Ref.String())
		}
	}
	return refs
}

func composeHostDeclarations(t *testing.T, input string, args ...string) *managedSidecars {
	t.Helper()
	cfg, fs := parseGatewayFlagSet(t, append(args, "-host-instances="+input)...)
	previous := flag.CommandLine
	flag.CommandLine = fs
	t.Cleanup(func() { flag.CommandLine = previous })
	return prepareManagedSidecars(context.Background(), cfg, newTestSemanticHub(t), "", nil, nil)
}

func assertHostConfigurationRefusal(t *testing.T, sidecars *managedSidecars, kind, instance string) {
	t.Helper()
	key, err := json.Marshal([2]string{kind, instance})
	if err != nil {
		t.Fatal(err)
	}
	id := runtimecontrol.DriverID(fmt.Sprintf("host.instance.%x", sha256.Sum256(key)))
	entry := (&managedSidecarBindings{sidecars: sidecars}).entry(id)
	if entry == nil || entry.runtime != nil || !slices.ContainsFunc(sidecars.registry.List().Drivers, func(driver runtimecontrol.DriverEntry) bool {
		return driver.DriverID == id
	}) {
		t.Fatalf("refusal %s/%s must have a registered status with no runtime", kind, instance)
	}
	var failure *managedSidecarStartError
	if !errors.As(entry.withheld, &failure) || failure.reason != drivermanager.ReasonConfigInvalid {
		t.Fatalf("refusal %s/%s = %v, want CONFIG_INVALID", kind, instance, entry.withheld)
	}
}

func TestDriversComposeThreeConfiguredInstances(t *testing.T) {
	instances, refused := flaggedFieldbusInstances(t, combinedFieldbusFlags(t, nil)...)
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

func TestDriversDeclaredOptionsReachThePlan(t *testing.T) {
	instance := referenceFieldbusInstance(t)
	for _, age := range []int{1000000000, 2000000000} {
		options := fmt.Sprintf(`{"cache_age": %d, "profile": %q}`, age, instance.Instance)
		argument := fmt.Sprintf(`[{"options": %s, "interface":"test-alt"}]`, options)
		planned, refused := flaggedFieldbusInstances(t, "-fieldbus-instances="+argument)
		if len(planned) != 1 || len(refused) != 0 {
			t.Fatalf("planned = %v, refused = %v", planned, refused)
		}
		got := planned[0]
		if !got.Enabled || got.Kind != instance.Kind || got.Instance != instance.Instance ||
			string(got.Transport) != `{"interface":"test-alt"}` || string(got.Options) != options {
			t.Fatalf("host instance = %+v, options = %s, transport = %s", got, got.Options, got.Transport)
		}
		plans, err := gatewayDriverFactories()[0].Plan(driver.Config{
			Instance: got.Instance, Enabled: got.Enabled, Transport: got.Transport, Options: got.Options,
		})
		if err != nil || len(plans) != 1 || string(plans[0].Driver) != instance.Kind ||
			string(plans[0].Instance) != instance.Instance || len(plans[0].Transports) != 1 ||
			plans[0].Transports[0].ConfigKey != "test-alt" {
			t.Fatalf("factory planned %v, error %v", plans, err)
		}
	}
}

type fieldbusFamily int

const (
	fieldbusV104 fieldbusFamily = iota
	fieldbusPCS
	fieldbusLINK
)

// fieldbusStatusIDs are the status identifiers of the instances that the family
// flags configure, in the driver's order.
var fieldbusStatusIDs = sync.OnceValue(func() [3]runtimecontrol.DriverID {
	return familyStatusIDs("v104", "pcs-standard", "link-two-sources")
})

// familyStatusIDs names the recorded instances as instances of the family flags.
func familyStatusIDs(names ...string) (ids [3]runtimecontrol.DriverID) {
	raw, err := os.ReadFile("testdata/fieldbus-host-instances-v1.json")
	if err != nil {
		panic(err)
	}
	var docs []fieldbusInstanceDocument
	if err := json.Unmarshal(raw, &docs); err != nil {
		panic(err)
	}
	for i, name := range names {
		for _, doc := range docs {
			var instance gatewayHostInstance
			if doc.Name != name {
				continue
			}
			if err := json.Unmarshal(doc.Instance, &instance); err != nil {
				panic(err)
			}
			ids[i] = runtimecontrol.DriverID("fieldbus.family." + instance.Instance)
		}
	}
	return ids
}

// flaggedFieldbusInstances composes the host instances that the arguments
// configure.
func flaggedFieldbusInstances(t *testing.T, args ...string) ([]gatewayHostInstance, []runtimecontrol.DriverID) {
	t.Helper()
	_, fs := parseGatewayFlagSet(t, args...)
	return configuredFieldbusInstances(declaredFieldbusInstances(fs))
}

// useGatewayFlags parses the arguments and makes their flag set the process's
// for the test, as main does.
func useGatewayFlags(t *testing.T, args ...string) ebusgateway.Config {
	t.Helper()
	cfg, fs := parseGatewayFlagSet(t, args...)
	previous := flag.CommandLine
	flag.CommandLine = fs
	t.Cleanup(func() { flag.CommandLine = previous })
	return cfg
}

// The instance list reaches the host with the same records as the family flags
// of the same selections.
func TestDriversInstanceListDocuments(t *testing.T) {
	var entries []string
	var want []gatewayHostInstance
	for _, doc := range fieldbusInstanceDocuments(t) {
		if doc.Name == "pcs-extended" {
			continue
		}
		var instance gatewayHostInstance
		if err := json.Unmarshal(doc.Instance, &instance); err != nil {
			t.Fatal(err)
		}
		var transport struct {
			Interface string `json:"interface"`
		}
		if err := json.Unmarshal(instance.Transport, &transport); err != nil {
			t.Fatal(err)
		}
		entries = append(entries, fmt.Sprintf(`{"interface":%q,"options":%s}`, transport.Interface, instance.Options))
		want = append(want, instance)
	}
	instances, refused := flaggedFieldbusInstances(t, "-fieldbus-instances=["+strings.Join(entries, ",")+"]")
	if len(refused) != 0 || len(instances) != len(want) || len(want) != 3 {
		t.Fatalf("host instances = %v, refusals = %v", instances, refused)
	}
	for i, instance := range instances {
		got := instance
		if got.statusID != runtimecontrol.DriverID("fieldbus.profile."+want[i].Instance) ||
			got.Kind != want[i].Kind || got.Instance != want[i].Instance || !got.Enabled {
			t.Fatalf("host instance %d = %+v, want %+v", i, got, want[i])
		}
		for _, member := range [][2]json.RawMessage{{got.Transport, want[i].Transport}, {got.Options, want[i].Options}} {
			var a, b any
			if err := json.Unmarshal(member[0], &a); err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal(member[1], &b); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(a, b) {
				t.Fatalf("host instance %d member = %s, want %s", i, member[0], member[1])
			}
		}
	}
}

// A refused instance of the family flags keeps its own status identifier when
// the instance list configures the same profile.
func TestDriversRefusedFamilyBesideListedProfile(t *testing.T) {
	known := referenceFieldbusInstance(t)
	args := []string{}
	for _, doc := range fieldbusInstanceDocuments(t) {
		if doc.Name == "v104" {
			args = doc.flags(t, map[string]string{"stale-after": "0s"})
		}
	}
	args = append(args, fmt.Sprintf(`-fieldbus-instances=[{"interface":"test-a","options":%s}]`, known.Options))
	instances, refused := flaggedFieldbusInstances(t, args...)
	if len(instances) != 1 || instances[0].statusID != runtimecontrol.DriverID("fieldbus.profile."+known.Instance) ||
		!slices.Equal(refused, []runtimecontrol.DriverID{fieldbusStatusIDs()[fieldbusV104]}) {
		t.Fatalf("host instances = %v, refusals = %v", instances, refused)
	}
}

func documentedFieldbusDeclaration(t *testing.T) string {
	t.Helper()
	page, err := os.ReadFile("../../docs/architecture/managed-sidecar-composition.md")
	if err != nil {
		t.Fatal(err)
	}
	_, rest, found := strings.Cut(string(page), "\ngateway -fieldbus-instances='")
	if !found {
		t.Fatal("operator page is missing the fieldbus declaration")
	}
	raw, _, found := strings.Cut(rest, "'\n```\n")
	if !found {
		t.Fatal("operator page has an unterminated fieldbus declaration")
	}
	return raw
}

func TestDriversPlanDocumentedDeclaration(t *testing.T) {
	raw := documentedFieldbusDeclaration(t)
	var example []struct {
		Options struct {
			Profile string `json:"profile"`
		} `json:"options"`
	}
	if err := json.Unmarshal([]byte(raw), &example); err != nil || len(example) != 1 || example[0].Options.Profile == "" {
		t.Fatalf("expected one named example, got %v, %v", example, err)
	}
	cfg, fs := parseGatewayFlagSet(t, "-fieldbus-instances="+raw)
	// Use the process's flag set to exercise the production composition entry.
	previous := flag.CommandLine
	flag.CommandLine = fs
	t.Cleanup(func() { flag.CommandLine = previous })
	ctx := context.Background()
	sidecars := prepareManagedSidecars(ctx, cfg, newTestSemanticHub(t), "", nil, nil)
	host, err := openGatewayHost(ctx, t.TempDir()+"/state.json", sidecars.hostInstances, gatewayDriverFactories()...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := host.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	kind := referenceFieldbusInstance(t).Kind
	want := kind + "/" + example[0].Options.Profile
	planned, unmatched := plannedFieldbusInstances(host, kind), host.Unmatched()
	if !slices.Equal(planned, []string{want}) || len(unmatched) != 0 {
		t.Fatalf("planned = %v, unmatched = %v, want %s", planned, unmatched, want)
	}
	t.Logf("planned = %v, unmatched = %v", planned, unmatched)
}

func TestDriversFieldbusFlagRequiresStrictJSON(t *testing.T) {
	for _, tc := range []struct{ name, input string }{
		{"non-array", `{}`},
		{"null", `null`},
		{"non-object entry", `[null]`},
		{"unknown key", `[{"interface":"a","options":{},"extra":0}]`},
		{"mis-cased interface", `[{"Interface":"a","options":{}}]`},
		{"mis-cased options", `[{"interface":"a","Options":{}}]`},
		{"duplicate interface", `[{"interface":"a","interface":"b","options":{}}]`},
		{"duplicate options", `[{"interface":"a","options":{},"options":{"profile":"b"}}]`},
		{"missing interface", `[{"options":{}}]`},
		{"missing options", `[{"interface":"a"}]`},
		{"null interface", `[{"interface":null,"options":{}}]`},
		{"non-string interface", `[{"interface":1,"options":{}}]`},
		{"non-object options", `[{"interface":"a","options":[]}]`},
		{"null options", `[{"interface":"a","options":null}]`},
		{"trailing data", `[{"interface":"a","options":{}}] []`},
		{"malformed array", `[{"interface":"a","options":{}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := ebusgateway.DefaultConfig()
			fs := flag.NewFlagSet("gateway", flag.ContinueOnError)
			fs.SetOutput(&bytes.Buffer{})
			bindFlags(fs, &cfg)
			if err := fs.Parse([]string{"-fieldbus-instances=" + tc.input}); err == nil {
				t.Fatal("invalid flag value was accepted")
			}
		})
	}
	for _, args := range [][]string{nil, {"-fieldbus-instances="}, {"-fieldbus-instances=[]"}} {
		planned, refused := flaggedFieldbusInstances(t, args...)
		if len(planned) != 0 || len(refused) != 0 {
			t.Fatalf("%v: planned = %v, refused = %v", args, planned, refused)
		}
	}
}

func TestDriversDeclaredInterfaceOwnership(t *testing.T) {
	first := referenceFieldbusInstance(t)
	for _, tc := range []struct {
		iface  string
		family fieldbusFamily
	}{
		{"synthetic-v104", fieldbusV104},
		{"synthetic-pcs", fieldbusPCS},
		{"synthetic-link", fieldbusLINK},
	} {
		t.Run(tc.iface, func(t *testing.T) {
			argument := fmt.Sprintf(`[{"interface":%q,"options":%s}]`, tc.iface, first.Options)
			args := append(combinedFieldbusFlags(t, nil), "-fieldbus-instances="+argument)
			planned, refused := flaggedFieldbusInstances(t, args...)
			want := []runtimecontrol.DriverID{fieldbusStatusIDs()[tc.family], runtimecontrol.DriverID("fieldbus.profile." + first.Instance)}
			if len(planned) != 2 || !slices.Equal(refused, want) {
				t.Fatalf("planned = %v, refused = %v, want two siblings and refusals %v", planned, refused, want)
			}
		})
	}

	var second gatewayHostInstance
	for _, fixture := range fieldbusInstanceDocuments(t) {
		if fixture.Name == "pcs-standard" {
			if err := json.Unmarshal(fixture.Instance, &second); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, iface := range []string{"test-a", "test-b"} {
		argument := fmt.Sprintf(`[{"interface":"test-a","options":%s},{"interface":%q,"options":%s}]`, first.Options, iface, second.Options)
		planned, refused := flaggedFieldbusInstances(t, "-fieldbus-instances="+argument)
		if iface == "test-a" {
			want := []runtimecontrol.DriverID{
				runtimecontrol.DriverID("fieldbus.profile." + first.Instance),
				runtimecontrol.DriverID("fieldbus.profile." + second.Instance),
			}
			if len(planned) != 0 || !slices.Equal(refused, want) {
				t.Fatalf("shared interface: planned = %v, refusals = %v, want %v", planned, refused, want)
			}
		} else if len(refused) != 0 || len(planned) != 2 || planned[0].Instance != first.Instance || planned[1].Instance != second.Instance {
			t.Fatalf("distinct interfaces: planned = %v, refusals = %v", planned, refused)
		}
	}

	planned, refused := flaggedFieldbusInstances(t, append(combinedFieldbusFlags(t, nil),
		fmt.Sprintf(`-fieldbus-instances=[{"interface":"test-alt","options":%s}]`, first.Options))...)
	want := []runtimecontrol.DriverID{runtimecontrol.DriverID("fieldbus.profile." + first.Instance)}
	if len(planned) != 3 || !slices.Equal(refused, want) {
		t.Fatalf("profile already used by a fixed instance: planned = %v, refused = %v, want %v", planned, refused, want)
	}
}

func TestDriversDeclaredRefusalsKeepValidSibling(t *testing.T) {
	known := referenceFieldbusInstance(t)
	for _, tc := range []struct {
		name, iface, options string
		statusID             runtimecontrol.DriverID
	}{
		{"unknown profile", "test-b", `{"profile":"unsupported-profile"}`, "fieldbus.profile.unsupported-profile"},
		{"unknown profile changed", "test-b", `{"profile":"other-profile"}`, "fieldbus.profile.other-profile"},
		{"profile already planned", "test-b", string(known.Options), "fieldbus.entry.2"},
		{"profile absent", "test-b", `{}`, "fieldbus.entry.2"},
		{"profile ill-typed", "test-b", `{"profile":false}`, "fieldbus.entry.2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entries := fmt.Sprintf(`[{"interface":"test-a","options":%s},{"interface":%q,"options":%s}]`, known.Options, tc.iface, tc.options)
			planned, refused := flaggedFieldbusInstances(t, "-fieldbus-instances="+entries)
			if len(planned) != 1 || planned[0].Instance != known.Instance ||
				string(planned[0].Transport) != `{"interface":"test-a"}` ||
				!slices.Equal(refused, []runtimecontrol.DriverID{tc.statusID}) {
				t.Fatalf("planned = %v, refused = %v, want first declaration and refusal %s", planned, refused, tc.statusID)
			}
		})
	}

	// A refused declaration cannot take the profile slot from a later valid one.
	entries := fmt.Sprintf(`[{"interface":"test-b","options":{"profile":%q,"cache_age":0}},{"interface":"test-a","options":%s}, {"interface":"test-c","options":{}}]`, known.Instance, known.Options)
	cfg, fs := parseGatewayFlagSet(t, "-fieldbus-instances="+entries)
	previous := flag.CommandLine
	flag.CommandLine = fs
	t.Cleanup(func() { flag.CommandLine = previous })
	ctx := context.Background()
	env := newRCtlEnv(t)
	hub := newTestSemanticHub(t)
	sidecars := prepareManagedSidecars(ctx, cfg, hub, env.guid, nil, nil)
	if !slices.ContainsFunc(sidecars.hostInstances, func(instance gatewayHostInstance) bool {
		return instance.Kind == known.Kind && instance.Instance == known.Instance && string(instance.Transport) == `{"interface":"test-a"}`
	}) {
		t.Fatal("valid declaration did not take the profile slot")
	}
	wantStatuses := []runtimecontrol.DriverID{"fieldbus.entry.1", "fieldbus.entry.3"}
	for _, id := range wantStatuses {
		entry := (&managedSidecarBindings{sidecars: sidecars}).entry(id)
		if entry == nil || entry.runtime != nil || !slices.ContainsFunc(sidecars.registry.List().Drivers, func(driver runtimecontrol.DriverEntry) bool {
			return driver.DriverID == id
		}) {
			t.Fatalf("refusal %s must have a registered status and no runtime", id)
		}
	}
	started := make(chan driver.InstanceKey, 3)
	host, err := openGatewayHost(ctx, env.statePath, sidecars.hostInstances, fieldbusTestFactory{
		gatewayHostTestFactory{kind: driver.DriverKind(known.Kind)}, started,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := host.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	if got := plannedFieldbusInstances(host, known.Kind); !slices.Equal(got, []string{known.Kind + "/" + known.Instance}) {
		t.Fatalf("host plan = %v", got)
	}
	if err := host.Start(ctx); err != nil {
		t.Fatal(err)
	}
	env.waitFor("valid declaration starts", func() bool { return len(started) != 0 })
	if key := <-started; key != driver.InstanceKey(known.Instance) {
		t.Fatalf("started %s, want %s", key, known.Instance)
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
	control := startGatewayRuntimeControl(ctx, gatewayRuntimeControlOptions{Sidecars: sidecars, Store: store, Hub: hub, InstanceGUID: env.guid})
	t.Cleanup(func() {
		if err := control.CloseAdmission(ctx); err != nil {
			t.Error(err)
		}
	})
	service := control.Service()
	if service == nil {
		t.Fatal("runtime control service did not start")
	}
	for _, id := range wantStatuses {
		var status runtimecontrol.DriverStatus
		env.waitFor("refused declaration status", func() bool {
			status, _ = service.Get(id)
			return status.ObservedState == drivermanager.ObservedFailed
		})
		if status.Reason != drivermanager.ReasonConfigInvalid {
			t.Fatalf("status %s = %+v, want CONFIG_INVALID", id, status)
		}
	}
}

func plannedFieldbusInstances(host *gatewayHost, kind string) []string {
	return slices.DeleteFunc(host.planned(), func(ref string) bool {
		return !strings.HasPrefix(ref, kind+"/")
	})
}

func referenceFieldbusInstance(t *testing.T) gatewayHostInstance {
	t.Helper()
	for _, fixture := range fieldbusInstanceDocuments(t) {
		if fixture.Name == "v104" {
			var instance gatewayHostInstance
			if err := json.Unmarshal(fixture.Instance, &instance); err != nil {
				t.Fatal(err)
			}
			return instance
		}
	}
	t.Fatal("reference instance missing")
	return gatewayHostInstance{}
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

// familyFlagArgs returns the family flags of one recorded instance.
func familyFlagArgs(t *testing.T, name string) []string {
	t.Helper()
	for _, doc := range fieldbusInstanceDocuments(t) {
		if doc.Name == name {
			return doc.flags(t, nil)
		}
	}
	t.Fatalf("no recorded instance %q", name)
	return nil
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
			instances, refused := flaggedFieldbusInstances(t, tc.flags(t, nil)...)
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
			valid, refused := flaggedFieldbusInstances(t, combinedFieldbusFlags(t, nil)...)
			if len(refused) != 0 || len(valid) != 3 {
				t.Fatalf("fixture instances = %v, refusals = %v", valid, refused)
			}
			cfg := useGatewayFlags(t, combinedFieldbusFlags(t, map[string]map[string]string{tc.document: tc.overrides})...)
			id := fieldbusStatusIDs()[tc.family]
			hub := newTestSemanticHub(t)
			sidecars := prepareManagedSidecars(ctx, cfg, hub, env.guid, nil, nil)
			entry := (&managedSidecarBindings{sidecars: sidecars}).entry(id)
			if entry == nil || entry.runtime != nil {
				t.Fatalf("refused family %s has missing status entry or a constructed runtime", id)
			}
			for _, sibling := range fieldbusStatusIDs() {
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

func TestDriversConnectedEnergyOnLocalGraphQL(t *testing.T) {
	t.Run("broadcast", func(t *testing.T) { testDriversConnectedEnergy(t, false) })
	t.Run("register", func(t *testing.T) { testDriversConnectedEnergy(t, true) })
}

func testDriversConnectedEnergy(t *testing.T, register bool) {
	// Every wait below ends with its event: the instance state, the refresh
	// step or the publication. The test binary's own limit is the bound.
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	phaseBudget := 24 * time.Hour
	if deadline, ok := t.Deadline(); ok {
		phaseBudget = time.Until(deadline)
	}
	cfg, _ := connectedEnergySite(t)
	builder := graphql.NewBuilder(emptyMCPRegistry{}, nil)
	hub := graphql.NewBroadcastHub(nil)
	semantic := graphql.WireSemantic(builder, nil, hub)
	var ticks atomic.Int64
	day := time.Now()
	now := func() time.Time { return day.Add(time.Duration(ticks.Add(1)) * time.Second) }
	var refreshClock func() time.Time
	if register {
		refreshClock = now
	}
	site := connectedOwnedPassiveRead(t, ctx, cfg, newConnectedPublicationWire(), semantic.Provider(), hub, nil, refreshClock, phaseBudget)
	// The host's provider reads the passive state of the same instance.
	wireSemanticStartupObservability(site.store, semantic)
	host := site.host
	if register {
		site.run(ctx, "discovery")
		site.run(ctx, "energy")
	} else {
		stream, err := hub.SubscribeEnergy(ctx)
		if err != nil {
			t.Fatal(err)
		}
		site.exchange(t, ctx, connectedEnergyFrame(day), nil)
		select {
		case <-stream:
		case <-ctx.Done():
			t.Fatal("driver did not publish the synthetic broadcast")
		}
		// The running listener timestamps delivery with its own clock. Start
		// the advancing read clock after that observation.
		ticks.Store(int64(time.Since(day)/time.Second) + 2)
	}
	semantic.Provider().SetEnergyClock(now)
	bindGatewayComposedSurfaces(host, nil)
	t.Cleanup(resetGatewayComposedSurfaces)
	handler, _, _, server, err := newHTTPControlPlaneSemanticHandlers(builder, hub, newGatewaySemanticSnapshotProvider(nil))
	if err != nil {
		t.Fatal(err)
	}
	const metadata = `{ age_seconds last_observed_utc freshness_state provenance stale }`
	const series = `{ today yearly monthly today_meta ` + metadata + ` yearly_meta ` + metadata + ` monthly_meta ` + metadata + ` }`
	const channel = `{ dhw ` + series + ` climate ` + series + ` }`
	const fields = `{ gas ` + channel + ` electric ` + channel + ` solar ` + channel + ` }`
	const view = "ebusreg_view_ebusreg_query"
	queryEnergy := func(t *testing.T) *connectedEnergyTotals {
		t.Helper()
		body, err := json.Marshal(map[string]string{"query": `{ ` + view + `(instance:"primary") { energy_totals ` + fields + ` } }`})
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodPost, "/graphql", bytes.NewReader(body)).WithContext(ctx)
		req.Header.Set("Content-Type", "application/json")
		res := httptest.NewRecorder()
		handler.ServeHTTP(res, req)
		var result struct {
			Data map[string]struct {
				Totals *connectedEnergyTotals `json:"energy_totals"`
			}
			Errors []json.RawMessage
		}
		if err := json.Unmarshal(res.Body.Bytes(), &result); err != nil || len(result.Errors) != 0 {
			t.Fatalf("GraphQL status %d, response %s, error %v", res.Code, res.Body, err)
		}
		return result.Data[view].Totals
	}
	readEnergy := func(t *testing.T) connectedEnergySeries {
		t.Helper()
		totals := queryEnergy(t)
		if totals == nil {
			t.Fatal("the view has no energy totals")
		}
		return totals.Gas.Climate
	}
	if err := attachGatewaySemanticGraph(server); err != nil {
		t.Fatal(err)
	}
	if register {
		t.Run("GraphQL", func(t *testing.T) {
			climate := readEnergy(t)
			if len(climate.Yearly) != 2 || climate.Yearly[1] != 908 ||
				len(climate.YearlyMeta) != 2 || climate.YearlyMeta[1].Provenance != "register" ||
				climate.YearlyMeta[1].AgeSeconds <= 0 || climate.YearlyMeta[1].LastObservedUTC == "" ||
				len(climate.Monthly) != 2 || climate.Monthly[1] != 100 ||
				len(climate.MonthlyMeta) != 2 || climate.MonthlyMeta[1].Provenance != "register" ||
				climate.MonthlyMeta[1].AgeSeconds <= 0 || climate.MonthlyMeta[1].LastObservedUTC == "" {
				t.Fatalf("lifetime and monthly register values and observations missing: %+v", climate)
			}
			t.Logf("shared register values: lifetime %g kWh, current month %g kWh", climate.Yearly[1], climate.Monthly[1])
		})
		t.Run("MCP", func(t *testing.T) {
			testConnectedEnergyMCP(t, server.Handler(), semantic.Provider(), now(), 0, queryEnergy)
		})
		return
	}
	checkBroadcast := func(t *testing.T, climate connectedEnergySeries) {
		t.Helper()
		if climate.Today != 12.5 || climate.TodayMeta.Provenance != "broadcast" ||
			climate.TodayMeta.AgeSeconds <= 0 || climate.TodayMeta.LastObservedUTC == "" {
			t.Fatalf("broadcast value and observation missing: %+v", climate)
		}
	}
	t.Run("GraphQL", func(t *testing.T) {
		for _, next := range []string{"warming_up", "available"} {
			t.Run(next, func(t *testing.T) {
				site.reachPassiveState(t, ctx, next)
				checkBroadcast(t, readEnergy(t))
			})
		}
	})
	t.Run("MCP", func(t *testing.T) {
		testConnectedEnergyMCP(t, server.Handler(), semantic.Provider(), now(), 12.5, queryEnergy)
	})
	semantic.Provider().SetEnergyClock(now)
	t.Run("GraphQL/unavailable", func(t *testing.T) {
		// Losing the owner's passive connection withdraws its view. The host's
		// provider keeps the last published value.
		site.reachPassiveState(t, ctx, "unavailable")
		awaitConnectedCondition(t, ctx, "withdrawn energy view", func() bool {
			return queryEnergy(t) == nil
		})
		held := semantic.Provider().EnergyTotals().Gas.Climate
		checkBroadcast(t, connectedEnergySeries{Today: held.Today, TodayMeta: connectedEnergyMeta{
			AgeSeconds: float64(held.TodayMeta.AgeSeconds), LastObservedUTC: held.TodayMeta.LastObservedUTC, Provenance: string(held.TodayMeta.Provenance),
		}})
	})
}

// testConnectedEnergyMCP reads the energy record through driver_member_get and
// compares it with the record of the view at the same read instant.
func testConnectedEnergyMCP(t *testing.T, handler http.Handler, provider *graphql.LiveSemanticProvider, reference time.Time, today float64,
	view func(*testing.T) *connectedEnergyTotals) {
	t.Helper()
	provider.SetEnergyClock(func() time.Time { return reference })
	key := driverRootMember(t, handler, "query.energy_totals")
	readMember := func(key driver.MemberKey) rctlToolResult {
		t.Helper()
		args, err := json.Marshal(map[string]driver.MemberKey{"key": key})
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(rctlRPCBody("tools/call", rctlCallParams("driver_member_get", string(args)))))
		req = req.WithContext(graphql.WithEnergyReadReference(req.Context(), reference))
		req.Header.Set("Content-Type", "application/json")
		res := httptest.NewRecorder()
		handler.ServeHTTP(res, req)
		result, rpcErr := rctlDecodeRPC(t, res.Body.Bytes())
		if rpcErr != nil {
			t.Fatalf("driver_member_get: %+v", rpcErr)
		}
		return rctlDecodeTool(t, result)
	}
	var member struct {
		Descriptor tree.Descriptor `json:"descriptor"`
		Value      tree.Value      `json:"value"`
	}
	receipt := readMember(key)
	if receipt.isError {
		t.Fatalf("driver_member_get: %s %s", receipt.code, receipt.message)
	}
	if err := json.Unmarshal(receipt.data, &member); err != nil {
		t.Fatal(err)
	}
	if member.Descriptor.Namespace != key.Namespace || member.Descriptor.Instance.Driver != heatingRef.Driver ||
		member.Descriptor.Instance.Instance != key.Instance ||
		member.Descriptor.Local != string(key.Local) || member.Value.Ref != member.Descriptor.Ref {
		t.Fatalf("driver member identity: %+v", member)
	}
	served := view(t)
	if served == nil {
		t.Fatal("the view has no energy totals")
	}
	namespaced := driverDocument[*connectedEnergyTotals](t, member.Value.Encoded)
	for _, totals := range []*connectedEnergyTotals{served, namespaced} {
		for _, channel := range []*connectedEnergyChannel{&totals.Gas, &totals.Electric, &totals.Solar} {
			for _, series := range []*connectedEnergySeries{&channel.DHW, &channel.Climate} {
				// The member can omit an empty list that the view emits as [].
				if len(series.Monthly) == 0 {
					series.Monthly, series.MonthlyMeta = nil, nil
				}
				if len(series.Yearly) == 0 {
					series.Yearly, series.YearlyMeta = nil, nil
				}
			}
		}
	}
	if namespaced.Gas.Climate.Today != today || !reflect.DeepEqual(served, namespaced) {
		t.Fatalf("view %+v, namespaced %s", served, member.Value.Encoded)
	}
	node, err := tree.ParseNodePath("/" + string(key.Node))
	if err != nil {
		t.Fatal(err)
	}
	otherNode, err := node.Child("unknown")
	if err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []struct {
		field  string
		change func(*driver.MemberKey)
	}{
		{"namespace", func(key *driver.MemberKey) { key.Namespace = "unknown" }},
		{"instance", func(key *driver.MemberKey) { key.Instance = "unknown" }},
		{"node", func(key *driver.MemberKey) { key.Node = driver.NodeID(strings.TrimPrefix(otherNode.String(), "/")) }},
		{"local", func(key *driver.MemberKey) { key.Local = "query.unknown" }},
	} {
		badKey := key
		invalid.change(&badKey)
		if receipt := readMember(badKey); !receipt.isError {
			t.Errorf("driver_member_get accepted a changed %s: %s", invalid.field, receipt.data)
		}
	}
	t.Logf("view and driver energy records agree at one read instant for %s", key.Local)
}

// The energy record as the view and the driver member spell it.
type connectedEnergyMeta struct {
	AgeSeconds      float64 `json:"age_seconds"`
	LastObservedUTC string  `json:"last_observed_utc"`
	FreshnessState  string  `json:"freshness_state"`
	Provenance      string  `json:"provenance"`
	Stale           bool    `json:"stale"`
}

type connectedEnergySeries struct {
	Today       float64               `json:"today"`
	Yearly      []float64             `json:"yearly"`
	Monthly     []float64             `json:"monthly"`
	TodayMeta   connectedEnergyMeta   `json:"today_meta"`
	YearlyMeta  []connectedEnergyMeta `json:"yearly_meta"`
	MonthlyMeta []connectedEnergyMeta `json:"monthly_meta"`
}

type connectedEnergyChannel struct {
	DHW     connectedEnergySeries `json:"dhw"`
	Climate connectedEnergySeries `json:"climate"`
}

type connectedEnergyTotals struct {
	Gas      connectedEnergyChannel `json:"gas"`
	Electric connectedEnergyChannel `json:"electric"`
	Solar    connectedEnergyChannel `json:"solar"`
}

const (
	dispatchEarlyChildArgv     = "HELIANTHUS_TEST_DISPATCH_EARLY_ARGV"
	dispatchEarlyFlagsExitCode = 3
)

// TestDriversDispatchEarlyFromMain runs the gateway's main() in a child process
// on the argv vectors the selected driver publishes. The child has no flag set,
// so a command line that no driver takes stops at the ordinary flag binding.
func TestDriversDispatchEarlyFromMain(t *testing.T) {
	if raw := os.Getenv(dispatchEarlyChildArgv); raw != "" {
		var argv []string
		if err := json.Unmarshal([]byte(raw), &argv); err != nil {
			t.Fatal(err)
		}
		os.Args = argv
		flag.CommandLine = nil
		defer func() {
			if recover() != nil {
				os.Exit(dispatchEarlyFlagsExitCode)
			}
		}()
		main()
		t.Fatal("main returned")
	}
	pattern := reflect.TypeOf(gatewayDriverFactories()[1]).Elem().PkgPath() + "/..."
	listed, err := exec.Command("go", "list", "-f", "{{.Dir}}", pattern).Output()
	if err != nil {
		t.Fatal(err)
	}
	var files []string
	for _, dir := range strings.Fields(string(listed)) {
		found, err := filepath.Glob(filepath.Join(dir, "testdata", "early-dispatch.json"))
		if err != nil {
			t.Fatal(err)
		}
		files = append(files, found...)
	}
	if len(files) != 1 {
		t.Fatalf("early-dispatch vectors: %v", files)
	}
	data, err := os.ReadFile(files[0])
	if err != nil {
		t.Fatal(err)
	}
	var vectors []struct {
		Argv    []string
		Handled bool
		Status  int
	}
	if err := json.Unmarshal(data, &vectors); err != nil {
		t.Fatal(err)
	}
	handled := 0
	for _, vector := range vectors {
		t.Run(strings.Join(vector.Argv, " "), func(t *testing.T) {
			status := dispatchEarlyFlagsExitCode
			if vector.Handled {
				handled++
				status = vector.Status
			}
			raw, err := json.Marshal(vector.Argv)
			if err != nil {
				t.Fatal(err)
			}
			child := exec.Command(os.Args[0], "-test.run=^TestDriversDispatchEarlyFromMain$")
			child.Env = append(os.Environ(), dispatchEarlyChildArgv+"="+string(raw))
			child.Dir = t.TempDir()
			output, err := child.CombinedOutput()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != status {
				t.Fatalf("exit = %v, want status %d: %s", err, status, output)
			}
			if entries, err := os.ReadDir(child.Dir); err != nil || len(entries) != 0 {
				t.Fatalf("files written: %v, %v", entries, err)
			}
		})
	}
	if handled == 0 || handled == len(vectors) {
		t.Fatalf("handled vectors = %d of %d", handled, len(vectors))
	}
}
