package graphql

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Project-Helianthus/helianthus-ebusreg/registry"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
)

func TestDeviceProvenance_WithdrawnLegacyToolFailsClosed(t *testing.T) {
	server, err := mcp.NewServer(registry.NewDeviceRegistry(nil), nil)
	if err != nil {
		t.Fatal(err)
	}
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"ebus.devices","arguments":{}}}`)))
	var rejected map[string]any
	if err := json.Unmarshal(recorder.Body.Bytes(), &rejected); err != nil {
		t.Fatal(err)
	}
	if rejected["error"] == nil {
		t.Fatalf("withdrawn legacy tool accepted: %s", recorder.Body.String())
	}
}
