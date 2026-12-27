package graphql

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/tree"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

func TestNamespaceNativeProcedures(t *testing.T) {
	f := newNamespaceFixture(t, nil, false)
	schema, _ := f.schema(t)
	const describe = `query($key:member_key_input!) { sample_describe(key:$key,facet:methods) { kind ref schema scope } }`
	key := namespaceKey("sample", "one", namespaceMainPath, "reset")
	namespaceJSON(t, namespaceExecute(f.ctx, schema, describe, map[string]any{"key": key}), fmt.Sprintf(
		`{"sample_describe":{"kind":"method","ref":%q,"schema":"schema.counter_command","scope":"operator"}}`, namespaceMainPath+"/methods/native/BnNhbXBsZQVyZXNldA"))
	if f.nativeCalls != 0 || f.busRequests != 0 {
		t.Fatal("inspecting a method dispatched it")
	}

	const call = `mutation($key:member_key_input!, $input:String!) { sample_call(key:$key,input:$input) { native error status compound_execution {partial} } }`
	for _, tc := range []struct{ node, local, input, want string }{
		{namespaceMainPath, "reset", "Mg==", `{"native":null,"error":"outside driver range","status":null,"compound_execution":null}`},
		{namespaceMainPath, "reset", "MQ==", `{"native":"dHJhbnNwb3J0","error":null,"status":null,"compound_execution":null}`},
		{namespaceOnePath, "start", "MQ==", `{"native":"aW5zdGFuY2U=","error":null,"status":null,"compound_execution":null}`},
	} {
		vars := map[string]any{"key": namespaceKey("sample", "one", tc.node, tc.local), "input": tc.input}
		namespaceJSON(t, namespaceExecute(f.ctx, schema, call, vars), `{"sample_call":`+tc.want+`}`)
		if tc.input == "Mg==" && (f.busRequests != 0 || len(f.applied) != 0) {
			t.Fatal("rejected value reached the transport")
		}
	}
	for _, tc := range []struct{ field, changed, code string }{
		{"namespace", "aux", "invalid_value"},
		{"instance", "two", "invalid_value"},
		{"node", namespaceSparePath[1:], "dangling_reference"},
		{"local", "start", "dangling_reference"},
	} {
		t.Run(tc.field, func(t *testing.T) {
			wrong := namespaceKey("sample", "one", namespaceMainPath, "reset")
			wrong[tc.field] = tc.changed
			namespaceAssertCode(t, namespaceExecute(f.ctx, schema, call, map[string]any{"key": wrong, "input": "MQ=="}), "sample_call", tc.code)
		})
	}
	namespaceAssertCode(t, namespaceExecute(f.ctx, schema, call, map[string]any{"key": key, "input": "@not-base64"}), "sample_call", "invalid_value")
	if f.nativeCalls != 3 || f.busRequests != 2 || !reflect.DeepEqual(f.applied, []string{"transport", "instance"}) {
		t.Fatalf("native effects: calls=%d, requests=%d, actions=%v", f.nativeCalls, f.busRequests, f.applied)
	}
}

// namespaceHTTP serves one request through the gateway's query handler with the
// given tree, or without one.
func namespaceHTTP(t *testing.T, runtime *tree.Tree, query string, vars map[string]any, bindings ...TypedMethodBinding) string {
	t.Helper()
	builder := NewBuilder(emptyRegistry{}, nil)
	namespaceMust(t, builder.Start(context.Background()))
	handler, err := NewInvokeHandler(builder, m56Registry{}, m56Invoker{t: t}, bindings...)
	namespaceMust(t, err)
	body, err := json.Marshal(map[string]any{"query": query, "variables": vars})
	namespaceMust(t, err)
	request := httptest.NewRequest(http.MethodPost, "/graphql", bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	if runtime != nil {
		request = request.WithContext(WithSemanticGraph(request.Context(), runtime))
	}
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("HTTP status %d: %s", response.Code, response.Body)
	}
	var canonical bytes.Buffer
	namespaceMust(t, json.Compact(&canonical, response.Body.Bytes()))
	return canonical.String()
}

func TestNamespaceTypedCallUsesExactBinding(t *testing.T) {
	const scope, schema = "operator", "schema.typed"
	var manual, typed int
	keys := map[string]map[string]any{}
	f := newViewFixture(t, map[driver.NamespaceID][]driver.InstanceKey{"sample": {"one", "two"}, "aux": {"one"}}, func(_ *viewFixture, bind map[string]viewBinding) {
		register := func(name string, b viewBinding, node driver.NodeRef, local driver.MemberID) {
			keys[name] = namespaceKey(string(b.namespace), string(b.instance), "/"+string(node.ID), string(local))
			spec := driver.MethodSpec{Local: local, Schema: "schema.manual", Scope: scope}
			native := func(context.Context, []byte) ([]byte, error) {
				manual++
				return []byte("manual"), nil
			}
			selected := func(_ context.Context, input []byte) ([]byte, error) {
				typed++
				return input, nil
			}
			namespaceMust(t, b.reg.MethodWithTypedBinding(node, spec, native, driver.TypedCallBinding{Schema: schema, Call: selected}))
		}
		one := bind["sample/one"]
		register("target", one, one.reg.Root(), "command")
		register("local", one, one.reg.Root(), "other")
		child, err := one.reg.Node(driver.NodeSpec{Local: "child", Kind: "node.transport", Contract: "contract.synthetic"})
		namespaceMust(t, err)
		register("node", one, child, "command")
		two := bind["sample/two"]
		register("instance", two, two.reg.Root(), "command")
		aux := bind["aux/one"]
		register("namespace", aux, aux.reg.Root(), "command")
	})
	ref, err := namespaceMemberRef(keys["target"], "sample", tree.KeywordMethods)
	namespaceMust(t, err)
	binding, err := f.runtime.BindTypedMethod(ref, scope, schema)
	namespaceMust(t, err)
	for _, name := range []string{"target", "local", "node", "instance", "namespace"} {
		t.Run(name, func(t *testing.T) {
			field := keys[name]["namespace"].(string) + "_call"
			query := fmt.Sprintf(`mutation($key:member_key_input!,$input:String!) { %s(key:$key,input:$input) { native error } }`, field)
			beforeManual, beforeTyped := manual, typed
			vars := map[string]any{"key": keys[name], "input": base64.StdEncoding.EncodeToString([]byte("typed"))}
			got := namespaceHTTP(t, f.runtime, query, vars, TypedMethodBinding{Ref: ref, Method: binding})
			want, wantManual, wantTyped := "manual", 1, 0
			if name == "target" {
				want, wantManual, wantTyped = "typed", 0, 1
			}
			namespaceWantHTTP(t, got, fmt.Sprintf(`{"data":{"%s":{"native":%q,"error":null}}}`, field, base64.StdEncoding.EncodeToString([]byte(want))))
			if manual-beforeManual != wantManual || typed-beforeTyped != wantTyped {
				t.Fatalf("manual sends = %d, typed sends = %d, want %d/%d", manual-beforeManual, typed-beforeTyped, wantManual, wantTyped)
			}
		})
	}
}

func namespaceWantHTTP(t *testing.T, got, want string) {
	t.Helper()
	var left, right any
	namespaceMust(t, json.Unmarshal([]byte(got), &left))
	namespaceMust(t, json.Unmarshal([]byte(want), &right))
	if !reflect.DeepEqual(left, right) {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
}

// newHostedFixture hosts two synthetic drivers. Each instance answers its own
// member, method and view, so a request that reaches another one is visible.
func newHostedFixture(t *testing.T) *viewFixture {
	t.Helper()
	return newViewFixture(t, map[driver.NamespaceID][]driver.InstanceKey{"sample": {"one", "two"}, "aux": {"one"}}, func(f *viewFixture, bind map[string]viewBinding) {
		for name, b := range bind {
			label := f.publish(t, b, "label", fmt.Sprintf("%q", name))
			namespaceMust(t, b.reg.Method(b.reg.Root(), driver.MethodSpec{Local: "echo", Schema: "schema.echo", Scope: "operator"}, func(_ context.Context, input []byte) ([]byte, error) {
				return []byte(name + ":" + string(input)), nil
			}))
			namespaceMust(t, b.reg.Stream(b.reg.Root(), driver.MethodSpec{Local: "ticks", Schema: "schema.tick", Scope: "diagnostics"}, func(ctx context.Context, _ []byte, _ func([]byte)) error {
				<-ctx.Done()
				return nil
			}))
			record := string(b.namespace) + "_reading"
			namespaceMust(t, b.reg.View(driver.ViewSpec{Root: record, Records: []driver.ViewRecord{{Name: record, Fields: []driver.ViewField{{Name: "label", Type: viewScalar("String", false), Member: label}}}}}))
		}
	})
}

// One handler serves the complete namespace of every hosted driver beside the
// fields of the gateway schema.
func TestInvokeHandlerServesEveryHostedNamespace(t *testing.T) {
	f := newHostedFixture(t)

	// A client that knows no path starts without arguments and follows the nodes.
	type descriptor struct {
		Ref, Namespace, Instance, Local, Schema string
		Key                                     map[string]any
	}
	type entry struct {
		Node, Attribute, Method, Stream *struct{ Descriptor descriptor }
	}
	list := func(arguments string) []entry {
		t.Helper()
		var page struct {
			Data struct {
				List struct {
					Entries []entry
					Next    *string
				} `json:"tree_list"`
			}
			Errors []any
		}
		const member = `descriptor { ref namespace instance local schema key { namespace instance node local } }`
		got := namespaceHTTP(t, f.runtime, `{ tree_list`+arguments+` { next entries { node{`+member+`} attribute{`+member+`} method{`+member+`} stream{`+member+`} } } }`, nil)
		namespaceMust(t, json.Unmarshal([]byte(got), &page))
		if len(page.Errors) != 0 || page.Data.List.Next != nil {
			t.Fatalf("tree_list%s = %s", arguments, got)
		}
		return page.Data.List.Entries
	}
	keys := map[string]map[string]any{}
	for _, node := range list("") {
		if node.Node == nil {
			continue // a semantic operation of the installation
		}
		instance := node.Node.Descriptor
		for _, held := range list(fmt.Sprintf("(node:%q)", instance.Ref)) {
			for kind, member := range map[string]*struct{ Descriptor descriptor }{"attribute": held.Attribute, "method": held.Method, "stream": held.Stream} {
				if member != nil {
					keys[instance.Namespace+"/"+instance.Instance+"/"+kind+"/"+member.Descriptor.Local+"/"+member.Descriptor.Schema] = member.Descriptor.Key
				}
			}
		}
	}
	if len(keys) != 9 {
		t.Fatalf("members found from tree_list = %v", keys)
	}

	const own = `daemon_status { status } __type(name:"service_status") { name }`
	for _, tc := range []struct{ namespace, instance string }{{"sample", "one"}, {"sample", "two"}, {"aux", "one"}} {
		name := tc.namespace + "/" + tc.instance
		t.Run(name, func(t *testing.T) {
			got := namespaceHTTP(t, f.runtime, fmt.Sprintf(`query($label:member_key_input!,$echo:member_key_input!,$ticks:member_key_input!) {
				read:%[1]s_read(key:$label) { value { encoded } }
				method:%[1]s_describe(key:$echo, facet:methods) { kind schema }
				stream:%[1]s_describe(key:$ticks, facet:streams) { kind schema }
				view:%[1]s_view_%[1]s_reading(instance:%[2]q) { label }
				%[3]s }`, tc.namespace, tc.instance, own), map[string]any{
				"label": keys[name+"/attribute/label/schema.view"], "echo": keys[name+"/method/echo/schema.echo"], "ticks": keys[name+"/stream/ticks/schema.tick"],
			})
			namespaceWantHTTP(t, got, fmt.Sprintf(`{"data":{"read":{"value":{"encoded":%q}},"method":{"kind":"method","schema":"schema.echo"},"stream":{"kind":"stream","schema":"schema.tick"},"view":{"label":%q},"daemon_status":{"status":"running"},"__type":{"name":"service_status"}}}`,
				base64.StdEncoding.EncodeToString([]byte(`"`+name+`"`)), name))
			called := namespaceHTTP(t, f.runtime, `mutation($key:member_key_input!,$input:String) { `+tc.namespace+`_call(key:$key,input:$input) { native error } }`,
				map[string]any{"key": keys[name+"/method/echo/schema.echo"], "input": base64.StdEncoding.EncodeToString([]byte("hello"))})
			namespaceWantHTTP(t, called, fmt.Sprintf(`{"data":{%q:{"native":%q,"error":null}}}`, tc.namespace+"_call", base64.StdEncoding.EncodeToString([]byte(name+":hello"))))
		})
	}

	// The types of the engine carry its prefix, so a record may use the plain name.
	got := namespaceHTTP(t, f.runtime, `{ own:__type(name:"method") { name } tree:__type(name:"tree_method") { fields { name } } attribute:__type(name:"tree_attribute") { name } }`, nil)
	if !strings.Contains(got, `"tree":{"fields":[{"name":"descriptor"}]}`) || !strings.Contains(got, `"own":null`) || strings.Contains(got, `"attribute":null`) {
		t.Fatalf("method types = %s", got)
	}
}

// A namespace that GraphQL cannot name leaves the other drivers served, and a
// request that the schema does not serve names it.
func TestInvokeHandlerNamesTheNamespaceItCannotServe(t *testing.T) {
	f := newViewFixture(t, map[driver.NamespaceID][]driver.InstanceKey{"sample": {"one"}, "two-part": {"one"}, "dot.ted": {"one"}}, func(f *viewFixture, bind map[string]viewBinding) {
		for name, b := range bind {
			label := f.publish(t, b, "label", fmt.Sprintf("%q", name))
			namespaceMust(t, b.reg.Method(b.reg.Root(), driver.MethodSpec{Local: "echo", Schema: "schema.echo", Scope: "operator"}, func(context.Context, []byte) ([]byte, error) { return []byte(name), nil }))
			record := "reading_" + strings.NewReplacer("-", "_", ".", "_", "/", "_").Replace(name)
			namespaceMust(t, b.reg.View(driver.ViewSpec{Root: record, Records: []driver.ViewRecord{{Name: record, Fields: []driver.ViewField{{Name: "label", Type: viewScalar("String", false), Member: label}}}}}))
		}
	})
	got := namespaceHTTP(t, f.runtime, `{ daemon_status { status } sample_view_reading_sample_one(instance:"one") { label } tree_list(node:"`+namespaceRootPath+`") { entries { node { descriptor { namespace } } } } }`, nil)
	for _, want := range []string{`"daemon_status":{"status":"running"}`, `{"label":"sample/one"}`, `"namespace":"sample"`, `"namespace":"two-part"`, `"namespace":"dot.ted"`} {
		if !strings.Contains(got, want) {
			t.Fatalf("response has no %s: %s", want, got)
		}
	}
	if strings.Contains(got, `"errors"`) {
		t.Fatalf("a served request reports the other namespaces: %s", got)
	}
	for _, query := range []string{`{ two_part_view_reading_two_part_one(instance:"one") { label } }`, `mutation { dot_ted_call(key:{namespace:"dot.ted",instance:"one",node:"x",local:"echo"}) { native } }`} {
		got := namespaceHTTP(t, f.runtime, query, nil)
		for _, want := range []string{"driver namespaces are not served: ", `namespace \"two-part\"`, `namespace \"dot.ted\"`, `"code":"unavailable"`, `"data":null`} {
			if !strings.Contains(got, want) {
				t.Fatalf("%s has no %s: %s", query, want, got)
			}
		}
		if strings.Contains(got, `namespace \"sample\"`) {
			t.Fatalf("the served namespace is reported: %s", got)
		}
	}
}

// A view record named like a type of the gateway schema is refused by its own
// field; every other field of the request stays served.
func TestInvokeHandlerRefusesARecordNamedLikeAGatewayType(t *testing.T) {
	for _, record := range []string{"service_status", "watch_summary", "gateway_identity", "semantic_operation_result", "semantic_operation_input"} {
		t.Run(record, func(t *testing.T) {
			f := newViewFixture(t, viewFixtureOnlyNamespace("sample", "one"), func(f *viewFixture, bind map[string]viewBinding) {
				b := bind["sample/one"]
				member := f.publish(t, b, "amount", `1`)
				namespaceMust(t, b.reg.View(driver.ViewSpec{Root: record, Records: []driver.ViewRecord{{Name: record, Fields: []driver.ViewField{{Name: "amount", Type: viewScalar("Int", false), Member: member}}}}}))
			})
			got := namespaceHTTP(t, f.runtime, `{ sample_view_`+record+` daemon_status { status } tree_list { cut } }`, nil)
			if !strings.Contains(got, `"sample_view_`+record+`":null`) || !strings.Contains(got, `"daemon_status":{"status":"running"}`) || !strings.Contains(got, `"code":"invalid_value"`) || strings.Count(got, `"message"`) != 1 {
				t.Fatalf("response = %s", got)
			}
		})
	}
}

type namespaceFailingCuts struct {
	tree.CutSource
	err error
}

func (s namespaceFailingCuts) Capture(context.Context, driver.Filter) (tree.CutView, error) {
	return tree.CutView{}, s.err
}

// Without a tree, or with one that cannot be captured, the gateway fields answer
// as before. A request for a namespace names the cause of its absence.
func TestInvokeHandlerWithoutNamespaces(t *testing.T) {
	const own, call = `{ daemon_status { status } }`, `mutation { sample_call(key:{namespace:"sample",instance:"one",node:"x",local:"echo"}) { native } }`
	want := namespaceHTTP(t, nil, own, nil)
	namespaceWantHTTP(t, want, `{"data":{"daemon_status":{"status":"running"}}}`)
	if got := namespaceHTTP(t, nil, `{ tree_list { cut } }`, nil); !strings.Contains(got, `Cannot query field \"tree_list\"`) {
		t.Fatalf("request without a tree = %s", got)
	}
	for _, tc := range []struct {
		name, code, detail string
		err                error
	}{
		{"unknown", "unavailable", "synthetic capture failure", errors.New("synthetic capture failure")},
		{"semantic", string(semreg.DanglingReference), "synthetic limit", &semreg.Error{ID: semreg.DanglingReference, Detail: "synthetic limit"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runtime, err := tree.New(tree.Config{
				Registry:   tree.RegistryConfig{Installation: "synthetic", Bridge: "bridge.synthetic", Incarnation: "incarnation.synthetic", Lifecycle: namespaceLifecycle{}},
				Cuts:       namespaceFailingCuts{err: tc.err},
				Operations: struct{ tree.OperationPort }{},
			})
			namespaceMust(t, err)
			t.Cleanup(runtime.Registry.Close)
			if got := namespaceHTTP(t, runtime, own, nil); got != want {
				t.Fatalf("gateway field = %s, want %s", got, want)
			}
			for _, query := range []string{`{ tree_list { cut } }`, call, `{ daemon_status { status } sample_view_reading { label } }`} {
				var result struct {
					Data   any
					Errors []struct {
						Message    string
						Extensions map[string]any
					}
				}
				got := namespaceHTTP(t, runtime, query, nil)
				namespaceMust(t, json.Unmarshal([]byte(got), &result))
				if result.Data != nil || len(result.Errors) < 2 || result.Errors[0].Extensions["code"] != tc.code ||
					!strings.Contains(result.Errors[0].Message, "driver namespaces are not served: ") || !strings.Contains(result.Errors[0].Message, tc.detail) {
					t.Fatalf("%s = %s", query, got)
				}
			}
			if got := namespaceHTTP(t, runtime, `{ daemon_status {`, nil); !strings.Contains(got, "Syntax Error") || strings.Contains(got, "not served") {
				t.Fatalf("syntax error = %s", got)
			}
		})
	}
}

// A semantic operation keeps its transport rule through tree_call.
func TestInvokeHandlerTreeCallNeedsAJSONPost(t *testing.T) {
	f := newHostedFixture(t)
	builder := NewBuilder(emptyRegistry{}, nil)
	handler, err := NewInvokeHandler(builder, m56Registry{}, m56Invoker{t: t})
	namespaceMust(t, err)
	const literal = `{asset_id:"a",binding_id:"b",capability_instance_id:"c",operation:{id:"o",version:"1",pack:{id:"p",version:"1"}},arguments:[],expected_semantic_revision:"1",expected_capability_revision:"1",expected_capability_instance_revision:"1",expected_source_epoch_id:"e",expected_driver_generation:"1",preconditions:[],timeout_ms:1}`
	const query = `mutation { tree_call(method:"/not/a/method", request:` + literal + `) { status } }`
	inJSON, err := json.Marshal(map[string]any{"query": query})
	namespaceMust(t, err)
	const refusal = "requires an application/json request body"
	for media, body := range map[string][]byte{"application/json": inJSON, "application/graphql": []byte(query)} {
		request := httptest.NewRequest(http.MethodPost, "/graphql", bytes.NewReader(body))
		request.Header.Set("Content-Type", media)
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request.WithContext(WithSemanticGraph(request.Context(), f.runtime)))
		if got := response.Body.String(); strings.Contains(got, refusal) != (media == "application/graphql") || !strings.Contains(got, `"tree_call": null`) {
			t.Fatalf("%s: %s", media, got)
		}
	}
}
