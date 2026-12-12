package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"strings"
	"testing"
)

type responderFactoryFixture struct {
	lent          bool
	ownershipErr  error
	document      []byte
	present       bool
	lookupErr     error
	ownershipKeys []string
	lookupKeys    []string
}

func (factory *responderFactoryFixture) Lent(key string) (bool, error) {
	factory.ownershipKeys = append(factory.ownershipKeys, key)
	return factory.lent, factory.ownershipErr
}

func (factory *responderFactoryFixture) responderCapability(key string) ([]byte, bool, error) {
	factory.lookupKeys = append(factory.lookupKeys, key)
	return factory.document, factory.present, factory.lookupErr
}

func TestInstallResponderCapabilityClearsUnavailableAnswer(t *testing.T) {
	const document = `{"version":"v1","active":{"transport":"fixture","scope":"partial","surfaces":["surface"]},"transports":[{"transport":"fixture","state":"supported","scope":"partial","surfaces":["surface"],"reason":""}]}`
	const public = `{"active":{"refusal":null,"scope":"partial","surfaces":["surface"],"transport":"fixture"},"transports":[{"reason":null,"scope":"partial","state":"supported","surfaces":["surface"],"transport":"fixture"}],"version":"v1"}`
	const omitted = "meta.capabilities.responder omitted"

	surface := httpSurfaceMCPFixture(t)
	assertInstalled := func(t *testing.T, want string) {
		t.Helper()
		assertResponderMember(t, standardToolEnvelope(t, surface.server.Handler(), standardServicesTool, "{}"), want)
	}
	var output bytes.Buffer
	previous := log.Writer()
	log.SetOutput(&output)
	t.Cleanup(func() { log.SetOutput(previous) })
	t.Cleanup(clearResponderCapability)
	for _, tc := range []struct {
		name    string
		factory *responderFactoryFixture
		wantLog string
	}{
		{"missing factory", nil, "responder capability factory unavailable"},
		{"unplanned primary", &responderFactoryFixture{ownershipErr: errors.New("instance was not planned")}, "instance was not planned"},
		{"no row", &responderFactoryFixture{}, "transport protocol \"fixture-unpublished\" does not canonicalize"},
		{"lookup error", &responderFactoryFixture{document: []byte(document), present: true, lookupErr: errors.New("fixture lookup failed")}, "fixture lookup failed"},
		{"malformed JSON", &responderFactoryFixture{document: []byte("{"), present: true}, "decode responder capability"},
		{"null document", &responderFactoryFixture{document: []byte("null"), present: true}, "incomplete responder capability document"},
		{"incomplete row", &responderFactoryFixture{document: []byte(strings.Replace(document, `"state":"supported",`, "", 1)), present: true}, "incomplete responder capability transport row"},
		{"incomplete refusal", &responderFactoryFixture{document: []byte(strings.Replace(document, `"scope":"partial"`, `"scope":"partial","refusal":{"code":"blocked"}`, 1)), present: true}, "incomplete responder capability refusal"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			seed := &responderFactoryFixture{document: []byte(document), present: true}
			installGatewayResponderCapability(*surface.cfg, surface.gateway, seed, false)
			assertResponderLookup(t, seed, true)
			assertInstalled(t, public)
			assertResponderLookup(t, seed, true)

			output.Reset()
			var factory responderCapabilityFactory
			if tc.factory != nil {
				factory = tc.factory
			}
			installGatewayResponderCapability(*surface.cfg, surface.gateway, factory, false)
			assertInstalled(t, "")
			if !strings.Contains(output.String(), omitted) || !strings.Contains(output.String(), tc.wantLog) {
				t.Fatalf("diagnostic = %q, want %q and %q", output.String(), omitted, tc.wantLog)
			}
			if tc.factory != nil {
				assertResponderLookup(t, tc.factory, tc.factory.ownershipErr == nil)
			}
		})
	}
}

func assertResponderLookup(t *testing.T, factory *responderFactoryFixture, wantDocument bool) {
	t.Helper()
	if keys := factory.ownershipKeys; len(keys) != 1 || keys[0] != "primary" {
		t.Fatalf("ownership keys = %v, want [primary]", keys)
	}
	if keys := factory.lookupKeys; wantDocument && (len(keys) != 1 || keys[0] != "primary") || !wantDocument && len(keys) != 0 {
		t.Fatalf("document keys = %v, want lookup of primary = %t", keys, wantDocument)
	}
}

func standardToolEnvelope(t *testing.T, handler http.Handler, name, arguments string) []byte {
	t.Helper()
	body := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":` + string(mustMarshalResponderFixture(t, name)) + `,"arguments":` + arguments + `}}`
	response := mcpRPC(t, handler, body)
	if response.Error != nil {
		t.Fatalf("tools/call %s: %+v", name, response.Error)
	}
	content, ok := response.Result["content"].([]any)
	if !ok || len(content) != 1 {
		t.Fatalf("tools/call %s content = %#v", name, response.Result["content"])
	}
	item, _ := content[0].(map[string]any)
	value, _ := item["text"].(string)
	return []byte(value)
}

func mustMarshalResponderFixture(t *testing.T, value any) []byte {
	t.Helper()
	document, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return document
}

func assertResponderMember(t *testing.T, envelope []byte, want string) {
	t.Helper()
	var decoded struct {
		Meta struct {
			Contract     json.RawMessage            `json:"contract"`
			Capabilities map[string]json.RawMessage `json:"capabilities"`
		} `json:"meta"`
	}
	if err := json.Unmarshal(envelope, &decoded); err != nil || len(decoded.Meta.Contract) == 0 {
		t.Fatalf("invalid envelope %q: %v", envelope, err)
	}
	got, present := decoded.Meta.Capabilities["responder"]
	if present != (want != "") || string(got) != want {
		t.Fatalf("responder member = %s (present=%t)\nwant = %s", got, present, want)
	}
}
