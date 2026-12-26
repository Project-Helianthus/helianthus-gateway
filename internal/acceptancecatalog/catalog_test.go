package acceptancecatalog

import (
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

func repoFile(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile("../../" + name)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
func repoLedger(t *testing.T) map[string]string {
	t.Helper()
	b := repoFile(t, "docs/testing/hardware-acceptance-catalog.md")
	entries := regexp.MustCompile(`(?m)^\| ([0-9]+) \| ([A-Za-z0-9+/=]+) \|$`).FindAllSubmatch(b, -1)
	if len(entries) == 0 {
		t.Fatal("missing version ledger")
	}
	ledger := map[string]string{}
	for _, e := range entries {
		if _, ok := ledger[string(e[1])]; ok {
			t.Fatal("duplicate version")
		}
		ledger[string(e[1])] = string(e[2])
	}
	return ledger
}
func loadCatalog(t *testing.T) Catalog {
	t.Helper()
	c, err := ReadCatalog(strings.NewReader(string(repoFile(t, "docs/testing/hardware-acceptance-catalog-v1.json"))), repoLedger(t))
	if err != nil {
		t.Fatal(err)
	}
	return c
}
func clone[T any](v T) T {
	b, _ := json.Marshal(v)
	var out T
	_ = json.Unmarshal(b, &out)
	return out
}

// formAsActive returns a catalog whose active form is form. Validation of a
// retained form uses this copy; the published catalog accepts only its active form.
func formAsActive(c Catalog, form string) Catalog {
	out := clone(c)
	out.ActiveForm = form
	return out
}
func equal(t *testing.T, got, want any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("inventory differs:\ngot %v\nwant %v", got, want)
	}
}
func handoffRows(text string) []Row {
	var rows []Row
	rangeRE := regexp.MustCompile(`^([A-Z]+)([0-9]+)–[A-Z]+([0-9]+)$`)
	for _, line := range strings.Split(text, "\n") {
		p := strings.Split(line, "|")
		if len(p) != 8 {
			continue
		}
		for i := range p {
			p[i] = strings.TrimSpace(p[i])
		}
		if p[3] != "Not run" {
			continue
		}
		row := Row{ID: p[1], Kind: "single", Cases: []string{p[1]}, Historical: p[1] == "Prior RTU evidence applicability"}
		if m := rangeRE.FindStringSubmatch(p[1]); m != nil {
			lo, _ := strconv.Atoi(m[2])
			hi, _ := strconv.Atoi(m[3])
			row.Kind = "range"
			row.Cases = nil
			for n := lo; n <= hi; n++ {
				row.Cases = append(row.Cases, fmt.Sprintf("%s%02d", m[1], n))
			}
		}
		rows = append(rows, row)
	}
	return rows
}
func TestPublishedArtifacts(t *testing.T) {
	c := loadCatalog(t)
	if c.Version != "4" || c.ActiveForm != "adaptermux-v2" || len(c.HandoffRows) != 65 || len(c.Forms["full88"]) != 64 || len(c.V2Cells) != 173 || len(c.Forms["adaptermux-v2"]) != 217 {
		t.Fatal("unexpected publication inventory")
	}
	equal(t, c.RetiredV2, []string{"AD11", "P03", "P04", "P05"})
	schema, err := ReadSchema(strings.NewReader(string(repoFile(t, "docs/testing/"+c.ResultSchema))), c)
	if err != nil {
		t.Fatal(err)
	}
	if schema["$schema"] != "https://json-schema.org/draft/2020-12/schema" {
		t.Fatal("schema draft")
	}
	if schema["properties"].(map[string]any)["catalog_version"].(map[string]any)["const"] != c.Version {
		t.Fatal("schema catalog version mismatch")
	}
	// Independently require all serialized record/review fields in the schema.
	defs := schema["$defs"].(map[string]any)
	for name, value := range map[string]any{"record": Record{}, "review": Review{}} {
		b, _ := json.Marshal(value)
		var keys map[string]any
		_ = json.Unmarshal(b, &keys)
		definition := defs[name].(map[string]any)
		properties := definition["properties"].(map[string]any)
		required := definition["required"].([]any)
		if definition["additionalProperties"] != false || len(properties) != len(keys) || len(required) != len(keys) {
			t.Fatal("schema/reader fields differ")
		}
		for key := range keys {
			present := false
			for _, r := range required {
				if r == key {
					present = true
				}
			}
			if !present || properties[key] == nil {
				t.Fatalf("schema omits %s.%s", name, key)
			}
		}
	}
	outcomes := defs["record"].(map[string]any)["properties"].(map[string]any)["outcome"].(map[string]any)["enum"]
	b, _ := json.Marshal(outcomes)
	var vocabulary []string
	_ = json.Unmarshal(b, &vocabulary)
	equal(t, c.ResultVocabulary, vocabulary)
}

// TestCatalogVersionThreeReportKey pins version 3: the report key uses the
// catalog spelling, the earlier ledger entries stay as published, and a report
// carrying the earlier key or an earlier version is refused.
func TestCatalogVersionThreeReportKey(t *testing.T) {
	// The report key of versions 1 and 2, assembled so that the spelling check
	// of scripts/rename_acceptance_catalog.py needs no exemption.
	earlierKey := "catalog" + "ue_version"
	c := loadCatalog(t)
	page := string(repoFile(t, "docs/testing/hardware-acceptance-catalog.md"))
	// The rows of versions 1 and 2 as published before version 3.
	for _, row := range []string{
		"| 1 | dgQZfJpvcTWqfdroLGAAKl8T+/Th28VeKtZKOyPC/70= |",
		"| 2 | wRyjMhSFWd3AJtm3OPlrL1TgZavYzPatH+u9D1eBIcU= |",
	} {
		if !regexp.MustCompile(`(?m)^` + regexp.QuoteMeta(row) + `$`).MatchString(page) {
			t.Fatalf("earlier ledger entry changed: %s", row)
		}
	}

	schema, err := ReadSchema(strings.NewReader(string(repoFile(t, "docs/testing/"+c.ResultSchema))), c)
	if err != nil {
		t.Fatal(err)
	}
	properties := schema["properties"].(map[string]any)
	required := schema["required"].([]any)
	requiredKey := func(key string) bool {
		for _, r := range required {
			if r == key {
				return true
			}
		}
		return false
	}
	if !requiredKey("catalog_version") || properties["catalog_version"] == nil {
		t.Fatal("schema does not require and define catalog_version")
	}
	if requiredKey(earlierKey) || properties[earlierKey] != nil {
		t.Fatal("schema still names the earlier report key")
	}
	if properties["catalog_version"].(map[string]any)["const"] != c.Version {
		t.Fatal("schema catalog_version constant differs from the catalog version")
	}

	base := syntheticReport(c, c.ActiveForm)
	b, err := json.Marshal(base)
	if err != nil {
		t.Fatal(err)
	}
	var wire map[string]any
	if err := json.Unmarshal(b, &wire); err != nil {
		t.Fatal(err)
	}
	if wire["catalog_version"] != c.Version || wire[earlierKey] != nil {
		t.Fatalf("report key: %v", wire)
	}
	parsed, err := ReadReport(strings.NewReader(string(b)))
	if err != nil {
		t.Fatalf("catalog_version report refused: %v", err)
	}
	if parsed.CatalogVersion != c.Version {
		t.Fatalf("catalog_version not read: %q", parsed.CatalogVersion)
	}
	if done, err := ValidateReport(c, parsed, base.Identity); err != nil || done {
		t.Fatalf("catalog_version synthetic report: %v %v", done, err)
	}

	for _, version := range []string{"2", c.Version} {
		t.Run("earlier-key-version-"+version, func(t *testing.T) {
			old := map[string]any{}
			for key, value := range wire {
				old[key] = value
			}
			delete(old, "catalog_version")
			old[earlierKey] = version
			input, err := json.Marshal(old)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := ReadReport(strings.NewReader(string(input))); err == nil || !strings.Contains(err.Error(), "unknown field") {
				t.Fatalf("report with the earlier key not refused as an unknown field: %v", err)
			}
		})
	}
	t.Run("earlier-version-new-key", func(t *testing.T) {
		earlier := clone(parsed)
		earlier.CatalogVersion = "2"
		if _, err := ValidateReport(c, earlier, base.Identity); err == nil {
			t.Fatal("version 2 report admitted by the current reader")
		}
	})
}
func TestHandoffInventory(t *testing.T) {
	c := loadCatalog(t)
	rows := handoffRows(string(repoFile(t, "docs/testing/consolidated-candidate-handoff.md")))
	equal(t, c.HandoffRows, rows)
	var full, v2 []string
	for _, row := range rows {
		if !row.Historical {
			full = append(full, row.ID)
			if row.Kind != "range" && !regexp.MustCompile(`^AD[0-9]+$`).MatchString(row.ID) {
				v2 = append(v2, row.ID)
			}
		}
	}
	equal(t, c.Forms["full88"], full)
	var retained []string
	for _, id := range v2 {
		if contains(c.RetiredV2, id) {
			continue
		}
		retained = append(retained, id)
	}
	equal(t, c.Forms["adaptermux-v2"], append(retained, c.V2Cells...))
	if len(c.Forms["adaptermux-v2"]) != 217 {
		t.Fatalf("adaptermux-v2 gates = %d, want 217", len(c.Forms["adaptermux-v2"]))
	}
}
func TestMatrixInventory(t *testing.T) {
	c := loadCatalog(t)
	text := string(repoFile(t, "matrix/M7-adaptermux-conformance-matrix.md"))
	var transports, invariants, compat []string
	for _, line := range strings.Split(text, "\n") {
		p := strings.Split(line, "|")
		if len(p) < 3 {
			continue
		}
		id := strings.Trim(strings.TrimSpace(p[1]), "`")
		if len(p) == 7 && regexp.MustCompile(`^[A-Z]+$`).MatchString(id) {
			transports = append(transports, id)
		}
		if len(p) == 6 && regexp.MustCompile(`^(AD|PX|CX)[0-9]{2}$`).MatchString(id) {
			invariants = append(invariants, id)
		}
		if len(p) == 6 && regexp.MustCompile(`^[A-Z]+-(DS|ES)01$`).MatchString(id) {
			compat = append(compat, id)
		}
	}
	var cells []string
	for _, s := range transports {
		for _, i := range invariants {
			cells = append(cells, s+"-"+i)
		}
	}
	cells = append(cells, compat...)
	equal(t, c.V2Cells, cells)
	var mappings []Transition
	for _, line := range strings.Split(string(repoFile(t, "matrix/M7-adaptermux-conformance-cell-map.md")), "\n") {
		p := strings.Split(line, "|")
		if len(p) != 9 {
			continue
		}
		for i := range p {
			p[i] = strings.TrimSpace(p[i])
		}
		if !regexp.MustCompile(`^T[0-9]{2}$`).MatchString(p[1]) {
			continue
		}
		m := Transition{Old: p[1], Disposition: p[4], Code: p[5], ExpectedFailure: p[7]}
		for _, id := range regexp.MustCompile("`([A-Z]+-(?:AD|DS|ES|CX)[0-9]+)`").FindAllStringSubmatch(p[6], -1) {
			m.Keepers = append(m.Keepers, id[1])
			if !contains(cells, id[1]) {
				t.Fatal("unknown keeper")
			}
		}
		mappings = append(mappings, m)
	}
	equal(t, c.Transition, mappings)
	if len(mappings) != 88 {
		t.Fatal("missing old case")
	}
	for i, m := range mappings {
		if m.Old != fmt.Sprintf("T%02d", i+1) || len(m.Keepers) == 0 {
			t.Fatal("transition coverage")
		}
	}
	// Independent category membership and reason controls from the policy contract.
	reasons := map[string]string{"XF-01": "southbound plain tcp under dual-client load reports no signal (carried from proxy dual-client)", "BI-01": "adapter_no_signal", "BI-02": "uart_direct_hardware_absent", "PL-01": "mux_southbound_plain_not_implemented", "PL-02": "mux_local_responder_not_implemented", "PL-04": "fifo_order_superseded_by_address_priority"}
	equal(t, c.CategoryPrecedence, []string{"BI-02", "PL-01", "PL-02", "PL-04"})
	if len(c.Categories) != len(reasons) {
		t.Fatal("category count")
	}
	for _, cat := range c.Categories {
		if cat.Reason != reasons[cat.ID] || !strings.Contains(text, "| "+cat.ID+" |") || !strings.Contains(text, cat.Reason) {
			t.Fatal("category contract drift")
		}
		var want []string
		for _, id := range cells {
			parts := strings.Split(id, "-")
			s, i := parts[0], parts[1]
			uart := strings.HasPrefix(s, "UART")
			plain := (s == "UDP" || s == "TCP") && i != "DS01"
			responder := i == "PX09" || i == "PX10" || i == "PX11"
			fifo := (s == "ENS" || s == "ENH") && (i == "PX05" || i == "PX06" || i == "PX07" || i == "PX08")
			match := false
			switch cat.ID {
			case "XF-01":
				match = id == "TCP-CX01"
			case "BI-01":
				match = !uart && !plain && !responder && !fifo
			case "BI-02":
				match = uart
			case "PL-01":
				match = plain
			case "PL-02":
				match = responder
			case "PL-04":
				match = fifo
			}
			if match {
				want = append(want, id)
			}
		}
		equal(t, cat.Cases, want)
	}
}
func TestCatalogMutations(t *testing.T) {
	c := loadCatalog(t)
	ledger := repoLedger(t)
	mutations := map[string]func(*Catalog){
		"full88-expected-reason": func(c *Catalog) { c.Full88ExpectedFailures[0].Reason = "O22-other" },
		"full88-expected-case":   func(c *Catalog) { c.Full88ExpectedFailures[0].Cases[0] = "T01" },
		"remove-gate":            func(c *Catalog) { c.Forms["full88"] = c.Forms["full88"][1:] },
		"add-gate":               func(c *Catalog) { c.Forms["full88"] = append(c.Forms["full88"], "O22-extra") },
		"rename-gate":            func(c *Catalog) { c.HandoffRows[0].ID = "O22-renamed" },
		"remove-case":            func(c *Catalog) { c.HandoffRows[0].Cases = c.HandoffRows[0].Cases[1:] },
		"add-case":               func(c *Catalog) { c.HandoffRows[0].Cases = append(c.HandoffRows[0].Cases, "O22-extra") },
		"rename-case":            func(c *Catalog) { c.HandoffRows[0].Cases[0] = "O22-renamed" },
		"historical-required": func(c *Catalog) {
			c.Forms["full88"] = append(c.Forms["full88"], "Prior RTU evidence applicability")
		},
		"retired-required":        func(c *Catalog) { c.Forms["adaptermux-v2"] = append(c.Forms["adaptermux-v2"], "AD11") },
		"unknown-version":         func(c *Catalog) { c.Version = "O22-unknown" },
		"unreviewed-version-bump": func(c *Catalog) { c.Version = "5" },
		"vocabulary":              func(c *Catalog) { c.ResultVocabulary = append(c.ResultVocabulary, "O22-unknown") },
	}
	for name, mutate := range mutations {
		t.Run(name, func(t *testing.T) {
			changed := clone(c)
			mutate(&changed)
			b, _ := json.Marshal(changed)
			if _, err := ReadCatalog(strings.NewReader(string(b)), ledger); err == nil {
				t.Fatal("changed identity admitted without new ledger version")
			}
		})
	}
	b := string(repoFile(t, "docs/testing/"+c.ResultSchema))
	if _, err := ReadSchema(strings.NewReader(strings.Replace(b, "timeout", "O22-unknown", 1)), c); err == nil {
		t.Fatal("schema drift admitted")
	}
	for _, input := range []string{"{} {}", `{"unknown":true}`, strings.Repeat(" ", MaxBytes+1)} {
		if _, err := ReadCatalog(strings.NewReader(input), ledger); err == nil {
			t.Fatal("malformed/bounded input admitted")
		}
	}
}

func syntheticReport(c Catalog, form string) Report {
	// All observations and review attestations here are fabricated unit-test data.
	identity := Identity{Candidate: "O22-candidate", Session: "O22-session", Target: "O22-target"}
	r := Report{Identity: identity, CatalogVersion: c.Version, Form: form, Source: "synthetic"}
	for _, gate := range c.Forms[form] {
		cases := []string{gate}
		for _, row := range c.HandoffRows {
			if row.ID == gate {
				cases = row.Cases
			}
		}
		for _, id := range cases {
			key := fmt.Sprintf("O22-record-%d", len(r.Records))
			record := Record{Identity: identity, GateID: gate, CaseID: id, RecordID: key, Source: "synthetic", Outcome: "pass", EvidenceGrade: "Proven", Qualification: "Unassessed", Admission: "Unassessed", Scope: "O22-family", Procedure: "O22-procedure", Expected: "O22-expected", Actual: "O22-synthetic-observation", EvidenceRef: "O22-public-reference#row"}
			record.Review = Review{Identity: identity, GateID: gate, CaseID: id, RecordID: key, ReviewID: "O22-review-" + key, Independent: true, Current: true}
			if form == "adaptermux-v2" {
				for _, category := range c.CategoryPrecedence {
					found := false
					for _, cat := range c.Categories {
						if cat.ID == category && contains(cat.Cases, id) {
							record.Outcome = cat.Outcome
							record.Category = cat.ID
							record.Reason = cat.Reason
							record.EvidenceGrade = "Unknown"
							found = true
							break
						}
					}
					if found {
						break
					}
				}
			}
			r.Records = append(r.Records, record)
		}
	}
	return r
}
func TestReadReportOmissions(t *testing.T) {
	c := loadCatalog(t)
	full := formAsActive(c, "full88")
	// Fabricated live claims exercise completion without supplying hardware evidence.
	base := syntheticReport(c, "full88")
	base.Source = "live"
	for i := range base.Records {
		base.Records[i].Source = "live"
	}
	b, err := json.Marshal(base)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := ReadReport(strings.NewReader(string(b)))
	if err != nil {
		t.Fatal(err)
	}
	if complete, err := ValidateReport(full, parsed, base.Identity); err != nil || !complete {
		t.Fatalf("explicit empty omissions control: %v %v", complete, err)
	}
	var wire map[string]any
	if err := json.Unmarshal(b, &wire); err != nil {
		t.Fatal(err)
	}
	record := wire["records"].([]any)[len(base.Records)-1].(map[string]any)
	for _, value := range []any{nil, false, 0, []any{}, map[string]any{}} {
		t.Run(fmt.Sprintf("type-%T", value), func(t *testing.T) {
			record["omissions"] = value
			input, err := json.Marshal(wire)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := ReadReport(strings.NewReader(string(input))); err == nil {
				t.Fatal("non-string omissions admitted")
			}
		})
	}
	t.Run("missing", func(t *testing.T) {
		delete(record, "omissions")
		input, err := json.Marshal(wire)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ReadReport(strings.NewReader(string(input))); err == nil {
			t.Fatal("missing omissions admitted")
		}
	})
}

func TestReportIdentityMutations(t *testing.T) {
	c := loadCatalog(t)
	full := formAsActive(c, "full88")
	base := syntheticReport(c, "full88")
	if done, err := ValidateReport(full, base, base.Identity); err != nil || done {
		t.Fatalf("synthetic control: %v %v", done, err)
	}
	b, _ := json.Marshal(base)
	parsed, err := ReadReport(strings.NewReader(string(b)))
	if err != nil {
		t.Fatal(err)
	}
	equal(t, parsed, base)
	mutations := map[string]func(*Report){
		"gate-id": func(r *Report) { r.Records[0].GateID = "O22-other" }, "case-id": func(r *Report) { r.Records[0].CaseID = "O22-other" },
		"report-candidate": func(r *Report) { r.Candidate = "O22-other" }, "report-session": func(r *Report) { r.Session = "O22-other" }, "report-target": func(r *Report) { r.Target = "O22-other" },
		"row-candidate": func(r *Report) { r.Records[0].Candidate = "O22-other" }, "row-session": func(r *Report) { r.Records[0].Session = "O22-other" }, "row-target": func(r *Report) { r.Records[0].Target = "O22-other" },
		"review-candidate": func(r *Report) { r.Records[0].Review.Candidate = "O22-other" }, "review-session": func(r *Report) { r.Records[0].Review.Session = "O22-other" }, "review-target": func(r *Report) { r.Records[0].Review.Target = "O22-other" },
		"review-gate": func(r *Report) { r.Records[0].Review.GateID = "O22-other" }, "review-case": func(r *Report) { r.Records[0].Review.CaseID = "O22-other" }, "review-record": func(r *Report) { r.Records[0].Review.RecordID = "O22-other" },
		"review-id-empty": func(r *Report) { r.Records[0].Review.ReviewID = "" }, "review-id-reused": func(r *Report) { r.Records[0].Review.ReviewID = r.Records[1].Review.ReviewID },
		"record-id-empty": func(r *Report) { r.Records[0].RecordID = "" }, "record-id-reused": func(r *Report) { r.Records[0].RecordID = r.Records[1].RecordID },
		"review-not-independent": func(r *Report) { r.Records[0].Review.Independent = false }, "review-stale": func(r *Report) { r.Records[0].Review.Current = false },
		"source": func(r *Report) { r.Records[0].Source = "live" }, "report-source": func(r *Report) { r.Source = "O22-unknown" },
		"version": func(r *Report) { r.CatalogVersion = "O22-unknown" }, "form": func(r *Report) { r.Form = "O22-unknown" },
		"vocabulary": func(r *Report) { r.Records[0].Outcome = "O22-unknown" }, "grade": func(r *Report) { r.Records[0].EvidenceGrade = "O22-unknown" }, "pass-omission": func(r *Report) { r.Records[0].Omissions = "O22-omitted" }, "pass-unproven": func(r *Report) { r.Records[0].EvidenceGrade = "Unknown" },
		"missing": func(r *Report) { r.Records = r.Records[1:] }, "duplicate": func(r *Report) { r.Records = append(r.Records, r.Records[0]) },
		"historical": func(r *Report) { r.Records[0].GateID = "Prior RTU evidence applicability" }, "planned-full88": func(r *Report) {
			r.Records[0].Outcome = "planned"
			r.Records[0].Category = "PL-01"
			r.Records[0].Reason = "mux_southbound_plain_not_implemented"
		},
	}
	for name, mutate := range mutations {
		t.Run(name, func(t *testing.T) {
			r := clone(base)
			mutate(&r)
			if _, err := ValidateReport(full, r, base.Identity); err == nil {
				t.Fatal("identity mutation admitted")
			}
		})
	}
	for _, field := range []string{"Qualification", "Admission", "Scope", "Procedure", "Expected", "Actual", "EvidenceRef"} {
		t.Run("missing-"+field, func(t *testing.T) {
			r := clone(base)
			reflect.ValueOf(&r.Records[0]).Elem().FieldByName(field).SetString("")
			if _, err := ValidateReport(full, r, base.Identity); err == nil {
				t.Fatal("missing evidence admitted")
			}
		})
	}
}
func TestOutcomesAndCategories(t *testing.T) {
	c := loadCatalog(t)
	r := syntheticReport(c, "adaptermux-v2")
	if complete, err := ValidateReport(c, r, r.Identity); err != nil || complete {
		t.Fatalf("v2 synthetic control: %v %v", complete, err)
	}
	for _, field := range []string{"Category", "Reason", "Outcome"} {
		t.Run("category-"+field, func(t *testing.T) {
			changed := clone(r)
			for i := range changed.Records {
				if changed.Records[i].Category == "PL-04" {
					reflect.ValueOf(&changed.Records[i]).Elem().FieldByName(field).SetString("O22-other")
					break
				}
			}
			if _, err := ValidateReport(c, changed, r.Identity); err == nil {
				t.Fatal("category mutation admitted")
			}
		})
	}
	for _, id := range []string{"ENS-AD01", "ENS-DS01", "LEGACY-MUX"} {
		t.Run("planned-outside-"+id, func(t *testing.T) {
			changed := clone(r)
			for i := range changed.Records {
				if changed.Records[i].CaseID == id {
					changed.Records[i].Outcome = "planned"
					changed.Records[i].Category = "PL-04"
					changed.Records[i].Reason = "fifo_order_superseded_by_address_priority"
				}
			}
			if _, err := ValidateReport(c, changed, r.Identity); err == nil {
				t.Fatal("planned outside category")
			}
		})
	}
	full := formAsActive(c, "full88")
	for _, outcome := range []string{"fail", "timeout", "not-run", "omitted-checks", "xpass"} {
		t.Run(outcome, func(t *testing.T) {
			report := syntheticReport(c, "full88")
			report.Source = "live"
			for i := range report.Records {
				report.Records[i].Source = "live"
			}
			report.Records[0].Outcome = outcome
			if complete, err := ValidateReport(full, report, report.Identity); err != nil || complete {
				t.Fatalf("non-pass disposition: %v %v", complete, err)
			}
		})
	}
	// Exercise the live-claim branch with fabricated attestations, never publish it as evidence.
	live := syntheticReport(c, "full88")
	live.Source = "live"
	for i := range live.Records {
		live.Records[i].Source = "live"
	}
	if complete, err := ValidateReport(full, live, live.Identity); err != nil || !complete {
		t.Fatalf("live-claim consistency control: %v %v", complete, err)
	}
}

// The runner's inventory version 3 executes the raw-symbol cells: each takes an
// executable cell's outcomes, and the former reservation is refused.
func TestRawSymbolCellsAreExecutable(t *testing.T) {
	c := loadCatalog(t)
	base := syntheticReport(c, "adaptermux-v2")
	base.Source = "live"
	for i := range base.Records {
		base.Records[i].Source = "live"
	}
	// set gives one case the outcome, category and reason of a fabricated record.
	set := func(t *testing.T, id, outcome, category, reason string) Report {
		t.Helper()
		changed := clone(base)
		for i := range changed.Records {
			if record := &changed.Records[i]; record.CaseID == id {
				record.Outcome, record.Category, record.Reason = outcome, category, reason
				record.EvidenceGrade = "Proven"
				return changed
			}
		}
		t.Fatalf("no record for %s", id)
		return changed
	}
	for _, id := range []string{"ENS-AD05", "ENS-AD08", "ENS-AD12", "ENH-AD05", "ENH-AD08", "ENH-AD12"} {
		t.Run(id, func(t *testing.T) {
			for _, accepted := range [][3]string{{"pass", "", ""}, {"fail", "", ""}, {"blocked-infra", "BI-01", "adapter_no_signal"}} {
				if _, err := ValidateReport(c, set(t, id, accepted[0], accepted[1], accepted[2]), base.Identity); err != nil {
					t.Errorf("%s refused: %v", accepted[0], err)
				}
			}
			reserved := set(t, id, "planned", "PL-03", "mux_raw_symbol_forwarding_not_implemented")
			if _, err := ValidateReport(c, reserved, base.Identity); err == nil {
				t.Error("former reservation admitted")
			}
		})
	}
	for _, id := range []string{"UDP-AD05", "TCP-AD08", "UARTENH-AD12", "ENS-PX09", "ENH-PX05"} {
		if _, err := ValidateReport(c, set(t, id, "pass", "", ""), base.Identity); err == nil {
			t.Errorf("pass on reserved cell %s admitted", id)
		}
	}
}

func TestHandoffMutationControls(t *testing.T) {
	c := loadCatalog(t)
	source := string(repoFile(t, "docs/testing/consolidated-candidate-handoff.md"))
	first := ""
	for _, line := range strings.Split(source, "\n") {
		if strings.HasPrefix(line, "| AD01 |") {
			first = line
			break
		}
	}
	if first == "" {
		t.Fatal("missing mutation control row")
	}
	for name, changed := range map[string]string{
		"delete":     strings.Replace(source, first, "", 1),
		"rename":     strings.Replace(source, "| AD01 |", "| O22-AD-renamed |", 1),
		"add":        strings.Replace(source, first, first+"\n"+strings.Replace(first, "| AD01 |", "| O22-new-gate |", 1), 1),
		"case-range": strings.Replace(source, "| T01–T04 |", "| T01–T03 |", 1),
	} {
		t.Run(name, func(t *testing.T) {
			if reflect.DeepEqual(handoffRows(changed), c.HandoffRows) {
				t.Fatal("handoff inventory mutation not detected")
			}
		})
	}
}

func TestFull88ExpectedFailures(t *testing.T) {
	c := loadCatalog(t)
	// The cell map records the topology and the default expectation of each case.
	want := map[string]string{}
	for _, line := range strings.Split(string(repoFile(t, "matrix/M7-adaptermux-conformance-cell-map.md")), "\n") {
		p := strings.Split(line, "|")
		if len(p) != 9 || strings.TrimSpace(p[3]) != "xfail" {
			continue
		}
		category := "FULL88-XF-04"
		switch topology := p[2]; {
		case !strings.Contains(topology, "proxy dual-client"):
			category = "FULL88-XF-01"
		case strings.Contains(topology, "proxy → adapter UDP-plain"):
			category = "FULL88-XF-02"
		case strings.Contains(topology, "proxy → adapter TCP-plain"):
			category = "FULL88-XF-03"
		}
		want[strings.TrimSpace(p[1])] = category
	}
	got := map[string]string{}
	for _, cat := range c.Full88ExpectedFailures {
		if cat.Outcome != "xfail" {
			t.Fatal("full88 category must be an expected failure")
		}
		for _, id := range cat.Cases {
			if _, exists := got[id]; exists {
				t.Fatal("duplicate full88 expected failure")
			}
			got[id] = cat.ID
		}
	}
	equal(t, got, want)
	if len(got) != 40 {
		t.Fatal("full88 expected failure inventory changed")
	}
	full := formAsActive(c, "full88")
	for _, source := range []string{"synthetic", "live"} {
		t.Run(source, func(t *testing.T) {
			r := syntheticReport(c, "full88")
			r.Source = source
			first := -1
			for i := range r.Records {
				record := &r.Records[i]
				record.Source = source
				for _, cat := range c.Full88ExpectedFailures {
					if contains(cat.Cases, record.CaseID) {
						record.Outcome, record.Category, record.Reason = cat.Outcome, cat.ID, cat.Reason
						record.EvidenceGrade = "Unknown"
						if first < 0 {
							first = i
						}
					}
				}
			}
			if complete, err := ValidateReport(full, r, r.Identity); err != nil || complete {
				t.Fatalf("full88 expected failures: %v %v", complete, err)
			}
			for _, field := range []string{"Category", "Reason"} {
				changed := clone(r)
				reflect.ValueOf(&changed.Records[first]).Elem().FieldByName(field).SetString("O22-other")
				if _, err := ValidateReport(full, changed, r.Identity); err == nil {
					t.Fatalf("incorrect %s admitted", field)
				}
			}
			for _, id := range []string{"T01", "T65", "T66", "AD01"} {
				changed := clone(r)
				for i := range changed.Records {
					if changed.Records[i].CaseID == id {
						changed.Records[i].Outcome = "xfail"
						changed.Records[i].Category = r.Records[first].Category
						changed.Records[i].Reason = r.Records[first].Reason
					}
				}
				if _, err := ValidateReport(full, changed, r.Identity); err == nil {
					t.Fatalf("undeclared xfail %s admitted", id)
				}
			}
		})
	}
}

// TestCatalogVersionFour pins the active form, the retired cases, PL-04, the
// narrowed executable category, the ledger through version 4, and refusal of
// any report whose form is not the active form.
func TestCatalogVersionFour(t *testing.T) {
	c := loadCatalog(t)
	if c.Version != "4" {
		t.Fatalf("catalog version %q, want 4", c.Version)
	}
	if c.ActiveForm != "adaptermux-v2" {
		t.Fatalf("active form %q", c.ActiveForm)
	}
	equal(t, c.RetiredV2, []string{"AD11", "P03", "P04", "P05"})
	for _, id := range []string{"AD11", "P03", "P04", "P05"} {
		if contains(c.Forms[c.ActiveForm], id) {
			t.Fatalf("%s remains in the active form", id)
		}
	}
	if len(c.Forms["adaptermux-v2"]) != 217 {
		t.Fatalf("adaptermux-v2 gates = %d, want 217", len(c.Forms["adaptermux-v2"]))
	}
	equal(t, c.CategoryPrecedence, []string{"BI-02", "PL-01", "PL-02", "PL-04"})
	fifo := []string{"ENS-PX05", "ENS-PX06", "ENS-PX07", "ENS-PX08", "ENH-PX05", "ENH-PX06", "ENH-PX07", "ENH-PX08"}
	var pl04, bi01 []string
	for _, cat := range c.Categories {
		switch cat.ID {
		case "PL-04":
			if cat.Outcome != "planned" || cat.Reason != "fifo_order_superseded_by_address_priority" {
				t.Fatalf("PL-04 contract %q %q", cat.Outcome, cat.Reason)
			}
			pl04 = cat.Cases
		case "BI-01":
			bi01 = cat.Cases
		}
	}
	equal(t, pl04, fifo)
	for _, id := range fifo {
		if contains(bi01, id) {
			t.Fatalf("BI-01 still contains %s", id)
		}
	}
	page := string(repoFile(t, "docs/testing/hardware-acceptance-catalog.md"))
	rows := regexp.MustCompile(`(?m)^\| ([0-9]+) \| [A-Za-z0-9+/=]+ \|$`).FindAllStringSubmatch(page, -1)
	var versions []string
	for _, row := range rows {
		versions = append(versions, row[1])
	}
	equal(t, versions, []string{"1", "2", "3", "4"})
	for _, row := range []string{
		"| 1 | dgQZfJpvcTWqfdroLGAAKl8T+/Th28VeKtZKOyPC/70= |",
		"| 2 | wRyjMhSFWd3AJtm3OPlrL1TgZavYzPatH+u9D1eBIcU= |",
		"| 3 | sZqH2XdQaX+rFACbTkYv6onReT1u32uPWzAE4qm33sw= |",
	} {
		if !regexp.MustCompile(`(?m)^` + regexp.QuoteMeta(row) + `$`).MatchString(page) {
			t.Fatalf("earlier ledger entry changed: %s", row)
		}
	}
	if repoLedger(t)["4"] != Signature(c) {
		t.Fatal("version 4 ledger entry differs from the canonical catalog signature")
	}

	// Report.Form and Catalog.ActiveForm are the key. Each assignment below is
	// the production comparison r.Form != c.ActiveForm.
	active := syntheticReport(c, c.ActiveForm)
	if _, err := ValidateReport(c, active, active.Identity); err != nil {
		t.Fatalf("active form refused: %v", err)
	}
	shifted := clone(c)
	shifted.ActiveForm = "full88"
	if _, err := ValidateReport(shifted, active, active.Identity); err == nil || !strings.Contains(err.Error(), shifted.ActiveForm) {
		t.Fatalf("Catalog.ActiveForm mutation not refused: %v", err)
	}
	retired := syntheticReport(c, "full88")
	if _, err := ValidateReport(c, retired, retired.Identity); err == nil || !strings.Contains(err.Error(), c.ActiveForm) {
		t.Fatalf("full88 report not refused with the active form: %v", err)
	}
	unknown := clone(active)
	unknown.Form = "O22-other-form"
	if _, err := ValidateReport(c, unknown, unknown.Identity); err == nil || !strings.Contains(err.Error(), c.ActiveForm) {
		t.Fatalf("Report.Form mutation not refused with the active form: %v", err)
	}
	accepted := formAsActive(c, "full88")
	if _, err := ValidateReport(accepted, retired, retired.Identity); err != nil {
		t.Fatalf("ActiveForm field ignored: %v", err)
	}
}

// TestHandoffSessionLeavesRetiredRunSheetStepsUnrun pins the operator session
// to one report form. The run sheet may name the adaptermux-v2 cells, and the
// same paragraph must leave that sheet's retired-form steps unrun.
func TestHandoffSessionLeavesRetiredRunSheetStepsUnrun(t *testing.T) {
	source := string(repoFile(t, "docs/testing/consolidated-candidate-handoff.md"))
	const heading = "## One operator session\n"
	start := strings.Index(source, heading)
	if start < 0 {
		t.Fatal("missing operator session")
	}
	section := source[start+len(heading):]
	if end := strings.Index(section, "\n## "); end >= 0 {
		section = section[:end]
	}
	if !strings.Contains(section, "P01, P02 and P06") || !strings.Contains(section, "one report form, `adaptermux-v2`") {
		t.Fatal("session does not name the passive cases and the one report form")
	}
	required := []string{
		"hardware-session-run-sheet.md",
		"`T13`",
		"`T14`",
		"`full88`",
		"A-13",
		"B-07",
		"stay unrun",
	}
	for _, paragraph := range strings.Split(section, "\n\n") {
		flat := strings.Join(strings.Fields(paragraph), " ")
		matched := true
		for _, needle := range required {
			if !strings.Contains(flat, needle) {
				matched = false
				break
			}
		}
		if matched {
			return
		}
	}
	t.Fatal("session does not leave the run sheet's retired-form steps unrun")
}
