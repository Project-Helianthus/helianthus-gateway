package portal

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestPortalPVRouteIsDisabledByDefault(t *testing.T) {
	handler := NewHandler(Options{})
	for _, request := range []*http.Request{
		httptest.NewRequest(http.MethodGet, "/api/v1/semantic/pv/current", nil),
	} {
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, request)
		if recorder.Code != http.StatusNotFound {
			t.Fatalf("%s %s status=%d; want disabled 404", request.Method, request.URL.Path, recorder.Code)
		}
	}
}

func TestPortalPVForwardsClosedM2MEnvelope(t *testing.T) {
	semanticPV := `{"data":{"semanticPVCurrent":{"evaluation":{"facts":[{"candidate_id":"candidate:power","effective_availability":"available","freshness":"fresh"},{"candidate_id":"candidate:frequency-retained","effective_availability":"degraded","freshness":"stale"}]},"projection":{"dispositions":[{"item_id":"projection.gateway.pv.inverter.ac.power.active","outcome":"exact"},{"item_id":"projection.gateway.pv.inverter.ac.frequency","outcome":"withheld","reason":"mapping.field_invalid"}],"manifest":{"target_id":"target:gateway-semantic-pv"}},"selections":[{"key":{"fact_id":"pv.ac.aggregate_active_power"},"selected_candidate_id":"candidate:power"}],"snapshot":{"facts":[{"candidates":[{"candidate_id":"candidate:power","value":{"quantity":{"number":{"coefficient":"43215","exponent10":-1},"unit":"unit.watt"}}}],"key":{"fact_id":"pv.ac.aggregate_active_power"}},{"candidates":[{"candidate_id":"candidate:frequency-retained"}],"key":{"fact_id":"pv.ac.frequency"}}],"snapshot_id":"snapshot:test"}}}}`
	handler := NewHandler(Options{
		SemanticPVEnabled: true,
		SemanticPV: func(context.Context) (ForwardedResponse, error) {
			return ForwardedResponse{Status: http.StatusOK, ContentType: "application/json", Body: []byte(semanticPV)}, nil
		},
	})

	pvResponse := httptest.NewRecorder()
	handler.ServeHTTP(pvResponse, httptest.NewRequest(http.MethodGet, "/api/v1/semantic/pv/current", nil))
	if pvResponse.Code != http.StatusOK || pvResponse.Body.String() != semanticPV || strings.Contains(pvResponse.Body.String(), `"selected_candidate_id":"candidate:frequency-retained"`) {
		t.Fatalf("semantic PV response=%d %s", pvResponse.Code, pvResponse.Body.String())
	}
}

func TestPortalBootstrapPublishesIndependentPVAndStorageCapabilities(t *testing.T) {
	for name, options := range map[string]Options{
		"disabled": {},
		"enabled": {
			SemanticStorageEnabled: true,
			SemanticStorage: func(context.Context) (ForwardedResponse, error) {
				return ForwardedResponse{Status: http.StatusOK, Body: []byte(`{"snapshot":{},"evaluation":{},"selections":[],"projection":{}}`)}, nil
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			NewHandler(options).ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/api/v1/bootstrap", nil))
			var payload struct {
				Capabilities map[string]bool   `json:"capabilities"`
				Endpoints    map[string]string `json:"endpoints"`
			}
			if err := json.Unmarshal(recorder.Body.Bytes(), &payload); err != nil {
				t.Fatal(err)
			}
			if payload.Capabilities["semantic_pv"] || payload.Capabilities["semantic_storage"] != (name == "enabled") {
				t.Fatalf("bootstrap capability state=%#v", payload.Capabilities)
			}
			if got := payload.Endpoints["semantic_storage_current"]; got != "/portal/api/v1/semantic/storage/current" {
				t.Fatalf("semantic storage endpoint=%q", got)
			}
		})
	}
}
