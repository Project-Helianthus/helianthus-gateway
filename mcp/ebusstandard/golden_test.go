package ebusstandard_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	estd "github.com/Project-Helianthus/helianthus-gateway/mcp/ebusstandard"
)

// Envelope-golden fixtures. Re-generate with UPDATE=1 and include rationale
// in the PR body per canonical plan §"ENVELOPE_GOLDEN_TESTS".
//
// Determinism requirements (canonical plan §"DETERMINISM_HASH"):
//   - data_hash in meta is canonical-JSON SHA-256; stable across runs.
//   - data field is emitted with sorted keys via marshalWithSortedKeys so
//     the on-disk fixture is byte-stable under Go marshal reordering.

func goldenPath(t *testing.T, name string) string {
	t.Helper()
	return filepath.Join("testdata", name+".golden.json")
}

func marshalEnvelope(t *testing.T, env map[string]any) []byte {
	t.Helper()
	// Use json.Marshal — Go sorts map keys alphabetically on marshal for
	// map[string]any, which is sufficient for stable golden output.
	buf, err := json.MarshalIndent(env, "", "  ")
	if err != nil {
		t.Fatalf("marshal envelope: %v", err)
	}
	return append(buf, '\n')
}

func compareOrUpdate(t *testing.T, name string, got []byte) {
	t.Helper()
	path := goldenPath(t, name)
	if os.Getenv("UPDATE") == "1" {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatalf("mkdir testdata: %v", err)
		}
		if err := os.WriteFile(path, got, 0o644); err != nil {
			t.Fatalf("write golden: %v", err)
		}
		return
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v (run with UPDATE=1 to create)", path, err)
	}
	if string(got) != string(want) {
		t.Fatalf("golden mismatch for %s:\n--- want ---\n%s\n--- got ---\n%s",
			path, want, got)
	}
}

// fixed timestamp so fixtures are stable across runs.
var fixedTS = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// The synthetic namespace and opaque plan digest are pinned by the services golden.
func goldenCatalogMetadata(t *testing.T) (namespace, planDigest string) {
	t.Helper()
	golden, err := os.ReadFile(goldenPath(t, "services_list"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Data struct {
			Namespace  string
			PlanSHA256 string `json:"plan_sha256"`
		}
	}
	if err := json.Unmarshal(golden, &fixture); err != nil {
		t.Fatal(err)
	}
	return fixture.Data.Namespace, fixture.Data.PlanSHA256
}

func TestGolden_ServicesList(t *testing.T) {
	namespace, planDigest := goldenCatalogMetadata(t)
	data := map[string]any{
		"catalog_version": "v1.0-locked",
		"namespace":       namespace,
		"plan_sha256":     planDigest,
		"services": []map[string]any{{
			"command_count": 1,
			"description":   "golden fixture",
			"name":          "Service Data",
			"pb":            3,
		}},
	}
	env := estd.NewEnvelope(data, nil, fixedTS)
	compareOrUpdate(t, "services_list", marshalEnvelope(t, env))
}

func TestGolden_CommandsList(t *testing.T) {
	namespace, _ := goldenCatalogMetadata(t)
	data := map[string]any{
		"catalog_version": "v1.0-locked",
		"commands": []map[string]any{{
			"id":           namespace + ".golden.alpha",
			"name":         "Alpha",
			"pb":           3,
			"safety_class": "read_only_bus_load",
			"sb":           4,
		}},
		"namespace": namespace,
	}
	env := estd.NewEnvelope(data, nil, fixedTS)
	compareOrUpdate(t, "commands_list_pb03", marshalEnvelope(t, env))
}

func TestGolden_CommandGet(t *testing.T) {
	namespace, _ := goldenCatalogMetadata(t)
	data := map[string]any{
		"catalog_version": "v1.0-locked",
		"command": map[string]any{
			"description": "alpha command for golden tests",
			"id":          namespace + ".golden.alpha",
			"identity": map[string]any{
				"answer_policy":                     "answer_required",
				"broadcast_or_addressed":            "addressed",
				"direction":                         "request",
				"length_prefix_mode":                "none",
				"namespace":                         namespace,
				"pb":                                3,
				"request_or_response_role":          "initiator",
				"sb":                                4,
				"selector_decoder":                  "none",
				"selector_path":                     "",
				"service_variant":                   "start_counts",
				"telegram_class":                    "addressed",
				"transport_capability_requirements": []string{"master_slave"},
				"version":                           "v1.0-locked",
			},
			"name":         "Alpha",
			"request":      []any{},
			"response":     []any{},
			"safety_class": "read_only_bus_load",
		},
		"namespace": namespace,
	}
	env := estd.NewEnvelope(data, nil, fixedTS)
	compareOrUpdate(t, "command_get_alpha", marshalEnvelope(t, env))
}

func TestGolden_Decode(t *testing.T) {
	namespace, _ := goldenCatalogMetadata(t)
	data := map[string]any{
		"catalog_version":   "v1.0-locked",
		"command_id":        namespace + ".golden.alpha",
		"fields":            []any{},
		"namespace":         namespace,
		"raw_bytes":         []int{1, 2},
		"replacement_value": false,
		"validity":          "catalog_identified",
	}
	env := estd.NewEnvelope(data, nil, fixedTS)
	compareOrUpdate(t, "decode_alpha", marshalEnvelope(t, env))
}
