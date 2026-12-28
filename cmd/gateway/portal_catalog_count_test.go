package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

// TestPortalCatalogEndpointServesEveryPage: the catalog endpoint limits the
// number of contributions neither at 64 pages nor past it.
func TestPortalCatalogEndpointServesEveryPage(t *testing.T) {
	page := recordedDriverPageDocument(t, managedChargerID)
	for _, count := range []int{64, 65} {
		contributions, err := newGatewayPortalCatalogContributions()
		if err != nil {
			t.Fatal(err)
		}
		for index := range count {
			key := runtimecontrol.DriverID(fmt.Sprintf("%s.n%d", managedChargerID, index))
			published := &driverPage{describer: describedPage{document: contributedBy(t, page, key)},
				kind: driver.DriverKind(managedHostKind()), key: driver.InstanceKey(key), generation: 1}
			if _, err := publishDriverPage(gatewayPortalSurface{contributions: contributions}, published, map[string]uint64{}); err != nil {
				t.Fatal(err)
			}
		}
		response := httptest.NewRecorder()
		newPortalCatalogV1Handler(newGatewayPortalCatalogSource(contributions)).ServeHTTP(response,
			httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"operationName":"PortalCatalogV1","variables":{}}`)))
		var reply struct {
			Data struct {
				Catalog struct {
					Contributions, Descriptors []json.RawMessage
				} `json:"portalCatalogV1"`
			}
		}
		if err := json.Unmarshal(response.Body.Bytes(), &reply); err != nil {
			t.Fatal(err)
		}
		if got := reply.Data.Catalog; len(got.Contributions) != count || len(got.Descriptors) != count {
			t.Fatalf("%d pages: %d contributions, %d descriptors", count, len(got.Contributions), len(got.Descriptors))
		}
	}
}
