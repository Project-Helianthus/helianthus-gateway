package graphql

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/tree"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
	"github.com/gorilla/websocket"
	gql "github.com/graphql-go/graphql"
)

const namespaceStreamWait = 10 * time.Second

// streamSource is one synthetic native stream. opened reports the input of each
// driver callback; emit gives an event to the callback that is running.
type streamSource struct {
	opened chan string
	emit   chan string
}

func newStreamSource() streamSource {
	return streamSource{opened: make(chan string, 8), emit: make(chan string)}
}

func (s streamSource) produce(ctx context.Context, input []byte, emit func([]byte)) error {
	s.opened <- string(input)
	for {
		select {
		case <-ctx.Done():
			return nil
		case event := <-s.emit:
			emit([]byte(event))
		}
	}
}

func (s streamSource) awaitCallback(t *testing.T, input string) {
	t.Helper()
	select {
	case got := <-s.opened:
		if got != input {
			t.Fatalf("driver callback input = %q, want %q", got, input)
		}
	case <-time.After(namespaceStreamWait):
		t.Fatal("the driver callback did not start")
	}
}

func (s streamSource) send(t *testing.T, event string) {
	t.Helper()
	select {
	case s.emit <- event:
	case <-time.After(namespaceStreamWait):
		t.Fatalf("no driver callback took event %q", event)
	}
}

func declareStream(t *testing.T, b viewBinding, local, schema string, source streamSource) map[string]any {
	t.Helper()
	namespaceMust(t, b.reg.Stream(b.reg.Root(), driver.MethodSpec{Local: driver.MemberID(local), Schema: driver.SchemaRef(schema), Scope: "diagnostics"}, source.produce))
	key := b.member(local)
	return map[string]any{"namespace": string(key.Namespace), "instance": string(key.Instance), "node": string(key.Node), "local": string(key.Local)}
}

// streamFixture hosts two synthetic drivers. The sample driver has a second
// instance and a second stream, so that each field of a key selects its own.
type streamFixture struct {
	*viewFixture
	bind    map[string]viewBinding
	sources map[string]streamSource
	keys    map[string]map[string]any
}

func newStreamFixture(t *testing.T) *streamFixture {
	t.Helper()
	f := &streamFixture{sources: map[string]streamSource{}, keys: map[string]map[string]any{}}
	f.viewFixture = newViewFixture(t, map[driver.NamespaceID][]driver.InstanceKey{"sample": {"one", "two"}, "aux": {"one"}}, func(_ *viewFixture, bind map[string]viewBinding) {
		f.bind = bind
		for name, stream := range map[string][2]string{
			"sample/one": {"sample/one", "ticks"}, "sample/two": {"sample/two", "ticks"},
			"aux/one": {"aux/one", "ticks"}, "sample/one/other": {"sample/one", "other"},
		} {
			f.sources[name] = newStreamSource()
			f.keys[name] = declareStream(t, bind[stream[0]], stream[1], "schema.tick", f.sources[name])
		}
	})
	return f
}

func (f *streamFixture) server(t *testing.T) *httptest.Server {
	t.Helper()
	builder := NewBuilder(emptyRegistry{}, nil)
	namespaceMust(t, builder.Start(context.Background()))
	handler, err := NewSubscriptionHandler(builder, nil, nil, NewBroadcastHub(nil))
	namespaceMust(t, err)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handler.ServeHTTP(w, r.WithContext(WithSemanticGraph(r.Context(), f.runtime)))
	}))
	t.Cleanup(server.Close)
	return server
}

// streamClient reads the results of one subscribe operation. next returns false
// when the operation is complete.
type streamClient struct {
	next  func() (json.RawMessage, bool)
	leave func()
}

func dialNamespaceStream(t *testing.T, server *httptest.Server, transport, query string, variables map[string]any) streamClient {
	t.Helper()
	if transport == "websocket" {
		dialer := websocket.Dialer{Subprotocols: []string{wsProtocolTransport}}
		conn, _, err := dialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), nil)
		namespaceMust(t, err)
		t.Cleanup(func() { _ = conn.Close() })
		namespaceMust(t, conn.WriteJSON(wsOutgoing{Type: wsTypeConnectionInit}))
		read := func() wsMessage {
			t.Helper()
			var message wsMessage
			namespaceMust(t, conn.SetReadDeadline(time.Now().Add(namespaceStreamWait)))
			namespaceMust(t, conn.ReadJSON(&message))
			return message
		}
		if ack := read(); ack.Type != wsTypeConnectionAck {
			t.Fatalf("first message = %+v, want an acknowledgement", ack)
		}
		namespaceMust(t, conn.WriteJSON(wsOutgoing{ID: "1", Type: wsTypeSubscribe, Payload: wsPayload{Query: query, Variables: variables}}))
		return streamClient{
			next: func() (json.RawMessage, bool) {
				t.Helper()
				message := read()
				return message.Payload, message.Type == wsTypeNext
			},
			leave: func() { namespaceMust(t, conn.WriteJSON(wsOutgoing{ID: "1", Type: wsTypeComplete})) },
		}
	}
	body, err := json.Marshal(graphqlRequest{Query: query, Variables: variables})
	namespaceMust(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL, bytes.NewReader(body))
	namespaceMust(t, err)
	request.Header.Set("Accept", "text/event-stream")
	request.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(request)
	namespaceMust(t, err)
	t.Cleanup(func() { _ = response.Body.Close() })
	reader := bufio.NewReader(response.Body)
	return streamClient{
		next: func() (json.RawMessage, bool) {
			t.Helper()
			timer := time.AfterFunc(namespaceStreamWait, cancel)
			defer timer.Stop()
			event, err := reader.ReadString('\n')
			namespaceMust(t, err)
			data, err := reader.ReadString('\n')
			namespaceMust(t, err)
			_, err = reader.ReadString('\n')
			namespaceMust(t, err)
			return json.RawMessage(strings.TrimPrefix(strings.TrimSpace(data), "data: ")), strings.TrimSpace(event) == "event: next"
		},
		leave: cancel,
	}
}

func (c streamClient) want(t *testing.T, field, event string) {
	t.Helper()
	payload, more := c.next()
	var result struct {
		Data   map[string]*struct{ Native string }
		Errors []json.RawMessage
	}
	namespaceMust(t, json.Unmarshal(payload, &result))
	if !more || len(result.Errors) != 0 || result.Data[field] == nil {
		t.Fatalf("result = %s, want an event of %s", payload, field)
	}
	if got, err := base64.StdEncoding.DecodeString(result.Data[field].Native); err != nil || string(got) != event {
		t.Fatalf("event = %q (%v), want %q", got, err, event)
	}
}

func (c streamClient) wantError(t *testing.T, code, detail string) {
	t.Helper()
	payload, more := c.next()
	var result struct {
		Errors []struct {
			Message    string
			Extensions map[string]any
		}
	}
	namespaceMust(t, json.Unmarshal(payload, &result))
	if !more || len(result.Errors) == 0 || result.Errors[0].Extensions["code"] != code || !strings.Contains(result.Errors[0].Message, detail) {
		t.Fatalf("result = %s, want an error %s with %q", payload, code, detail)
	}
	if payload, more := c.next(); more {
		t.Fatalf("the operation continued after its error: %s", payload)
	}
}

func forEachStreamTransport(t *testing.T, run func(t *testing.T, transport string)) {
	for _, transport := range []string{"websocket", "sse"} {
		t.Run(transport, func(t *testing.T) { run(t, transport) })
	}
}

func subscribeQuery(namespace string) string {
	return `subscription($key: member_key_input!, $input: String) { ` + namespace + `_subscribe(key: $key, input: $input) { native } }`
}

// Every field of the key selects its own stream, each namespace has its own
// field, and the event bytes arrive unchanged and in order.
func TestNamespaceSubscriptionDeliversNativeEventsByKey(t *testing.T) {
	forEachStreamTransport(t, func(t *testing.T, transport string) {
		f := newStreamFixture(t)
		server := f.server(t)
		clients := map[string]streamClient{}
		for name := range f.sources {
			namespace := f.keys[name]["namespace"].(string)
			clients[name] = dialNamespaceStream(t, server, transport, subscribeQuery(namespace), map[string]any{
				"key": f.keys[name], "input": base64.StdEncoding.EncodeToString([]byte(`{"for":"` + name + `"}`)),
			})
			f.sources[name].awaitCallback(t, `{"for":"`+name+`"}`)
		}
		for _, event := range []string{`{"b":1, "a":2}`, "\x00\xff raw"} {
			for name, source := range f.sources {
				source.send(t, name+event)
				clients[name].want(t, f.keys[name]["namespace"].(string)+"_subscribe", name+event)
			}
		}
	})
}

func TestNamespaceSubscriptionContinuesWithTheNextGeneration(t *testing.T) {
	forEachStreamTransport(t, func(t *testing.T, transport string) {
		f := newStreamFixture(t)
		first := f.sources["sample/one"]
		client := dialNamespaceStream(t, f.server(t), transport, subscribeQuery("sample"), map[string]any{"key": f.keys["sample/one"]})
		first.awaitCallback(t, "")
		first.send(t, "first generation")
		client.want(t, "sample_subscribe", "first generation")

		viewFence(f.viewFixture, 1)
		registry, err := f.runtime.Registry.Bind("sample", "one", 2)
		namespaceMust(t, err)
		second := newStreamSource()
		declareStream(t, viewBinding{"sample", "one", registry}, "ticks", "schema.tick", second)
		second.awaitCallback(t, "")
		second.send(t, "second generation")
		client.want(t, "sample_subscribe", "second generation")

		// Another schema under the key ends the subscription with an error.
		viewFence(f.viewFixture, 2)
		registry, err = f.runtime.Registry.Bind("sample", "one", 3)
		namespaceMust(t, err)
		declareStream(t, viewBinding{"sample", "one", registry}, "ticks", "schema.changed", newStreamSource())
		client.wantError(t, "unavailable", "")
	})
}

func TestNamespaceSubscriptionRefusesWhatItCannotOpen(t *testing.T) {
	forEachStreamTransport(t, func(t *testing.T, transport string) {
		f := newStreamFixture(t)
		server := f.server(t)
		for _, tc := range []struct{ field, changed, code string }{
			{"namespace", "aux", "invalid_value"},
			{"instance", "two", "invalid_value"},
			{"node", namespaceTwoPath[1:], "invalid_value"},
			{"local", "missing", "dangling_reference"},
		} {
			key := map[string]any{}
			for name, value := range f.keys["sample/one"] {
				key[name] = value
			}
			key[tc.field] = tc.changed
			dialNamespaceStream(t, server, transport, subscribeQuery("sample"), map[string]any{"key": key}).wantError(t, tc.code, "")
		}
		dialNamespaceStream(t, server, transport, subscribeQuery("sample"), map[string]any{"key": f.keys["sample/one"], "input": "@"}).wantError(t, "invalid_value", "base64")
		viewFence(f.viewFixture, 1)
		dialNamespaceStream(t, server, transport, subscribeQuery("sample"), map[string]any{"key": f.keys["sample/one"]}).wantError(t, "unavailable", "")
	})
}

func TestNamespaceSubscriptionEndsItsDriverCallbackWithTheSubscriber(t *testing.T) {
	forEachStreamTransport(t, func(t *testing.T, transport string) {
		f := newStreamFixture(t)
		ended := make(chan struct{})
		opened := make(chan struct{})
		b := f.bind["sample/one"]
		namespaceMust(t, b.reg.Stream(b.reg.Root(), driver.MethodSpec{Local: "watched", Schema: "schema.tick", Scope: "diagnostics"}, func(ctx context.Context, _ []byte, _ func([]byte)) error {
			close(opened)
			<-ctx.Done()
			close(ended)
			return nil
		}))
		key := f.keys["sample/one"]
		key["local"] = "watched"
		client := dialNamespaceStream(t, f.server(t), transport, subscribeQuery("sample"), map[string]any{"key": key})
		for _, step := range []struct {
			name string
			done chan struct{}
			then func()
		}{{"open", opened, client.leave}, {"end", ended, func() {}}} {
			select {
			case <-step.done:
				step.then()
			case <-time.After(namespaceStreamWait):
				t.Fatalf("the driver callback did not %s", step.name)
			}
		}
	})
}

// The composed fields work after the cut they were built from is closed.
func TestNamespaceSubscriptionHoldsNoCut(t *testing.T) {
	f := newStreamFixture(t)
	cut, err := f.runtime.Capture(f.ctx, tree.CutOptions{})
	namespaceMust(t, err)
	fields, err := namespaceSubscriptionFields(f.ctx, f.runtime, cut, cut.InstallationRoot())
	namespaceMust(t, err)
	namespaceMust(t, cut.Close())
	ctx, cancel := context.WithCancel(f.ctx)
	defer cancel()
	opened, err := fields["sample_subscribe"].Subscribe(gql.ResolveParams{Context: ctx, Args: map[string]any{"key": f.keys["sample/one"]}})
	namespaceMust(t, err)
	f.sources["sample/one"].awaitCallback(t, "")
	f.sources["sample/one"].send(t, "later")
	if got := <-opened.(chan any); string(got.([]byte)) != "later" {
		t.Fatalf("event = %v", got)
	}
	// Every operation closes its own cut before it returns the schema.
	before, err := f.runtime.Capture(f.ctx, tree.CutOptions{})
	namespaceMust(t, err)
	defer func() { _ = before.Close() }()
	_, err = namespaceSubscriptionSchema(f.ctx, f.runtime, NewBuilder(nil, nil), nil, nil, NewBroadcastHub(nil))
	namespaceMust(t, err)
	// The tree numbers its cuts in order, so the operation's is the next one.
	at := strings.LastIndex(string(before.ID()), ":")
	base, number := string(before.ID())[:at], string(before.ID())[at+1:]
	sequence, err := strconv.Atoi(number)
	namespaceMust(t, err)
	after, err := f.runtime.Capture(f.ctx, tree.CutOptions{})
	namespaceMust(t, err)
	defer func() { _ = after.Close() }()
	if want := fmt.Sprintf("%s:%d", base, sequence+2); string(after.ID()) != want {
		t.Fatalf("cut after the operation = %s, want %s", after.ID(), want)
	}
	composing := tree.CutID(fmt.Sprintf("%s:%d", base, sequence+1))
	if _, err := f.runtime.CutByID(composing); err == nil {
		t.Fatalf("cut %s stayed open after the schema was built", composing)
	}
}

func TestNamespaceSubscriptionNamesTheCompositionFailure(t *testing.T) {
	f := newStreamFixture(t)
	builder := NewBuilder(emptyRegistry{}, nil)
	hub := NewBroadcastHub(nil)
	built, err := NewSubscriptionHandler(builder, nil, nil, hub)
	namespaceMust(t, err)
	handler := built.(*subscriptionHandler)
	handler.namespaces = func(context.Context, *tree.Tree) (gql.Schema, error) {
		return gql.Schema{}, errors.New("synthetic capture failure")
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handler.ServeHTTP(w, r.WithContext(WithSemanticGraph(r.Context(), f.runtime)))
	}))
	t.Cleanup(server.Close)
	forEachStreamTransport(t, func(t *testing.T, transport string) {
		dialNamespaceStream(t, server, transport, subscribeQuery("sample"), map[string]any{"key": f.keys["sample/one"]}).
			wantError(t, "unavailable", "synthetic capture failure")
		// A field of the schema itself stays served.
		client := dialNamespaceStream(t, server, transport, `subscription { zone_update { id } }`, nil)
		deadline := time.Now().Add(namespaceStreamWait)
		subscribed := func() int {
			hub.mu.Lock()
			defer hub.mu.Unlock()
			return len(hub.zoneSubs)
		}
		for subscribed() == 0 {
			if time.Now().After(deadline) {
				t.Fatal("the zone subscription did not open")
			}
			time.Sleep(time.Millisecond)
		}
		hub.PublishZoneUpdate(Zone{ID: "zone-1"})
		if payload, more := client.next(); !more || !strings.Contains(string(payload), `"zone-1"`) {
			t.Fatalf("zone_update = %s", payload)
		}
		client.leave()
		for subscribed() != 0 {
			if time.Now().After(deadline) {
				t.Fatal("the zone subscription did not close")
			}
			time.Sleep(time.Millisecond)
		}
	})
}

// A namespace without a name in GraphQL leaves the other streams served.
func TestNamespaceSubscriptionNamesTheNamespaceItCannotServe(t *testing.T) {
	f := &streamFixture{sources: map[string]streamSource{"sample": newStreamSource(), "two-part": newStreamSource()}, keys: map[string]map[string]any{}}
	f.viewFixture = newViewFixture(t, map[driver.NamespaceID][]driver.InstanceKey{"sample": {"one"}, "two-part": {"one"}}, func(_ *viewFixture, bind map[string]viewBinding) {
		for name, source := range f.sources {
			f.keys[name] = declareStream(t, bind[name+"/one"], "ticks", "schema.tick", source)
		}
	})
	server := f.server(t)
	forEachStreamTransport(t, func(t *testing.T, transport string) {
		dialNamespaceStream(t, server, transport, subscribeQuery("two_part"), map[string]any{"key": f.keys["two-part"]}).
			wantError(t, "unavailable", `namespace "two-part"`)
		client := dialNamespaceStream(t, server, transport, subscribeQuery("sample"), map[string]any{"key": f.keys["sample"]})
		defer client.leave()
		f.sources["sample"].awaitCallback(t, "")
		f.sources["sample"].send(t, "served")
		client.want(t, "sample_subscribe", "served")
	})
}
