package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"reflect"
	"strings"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
)

func bindGrowattProjectFlags(fs *flag.FlagSet, cfg *ebusgateway.Config) {
	fs.Var(new(fieldbusFlagValue), "fieldbus-instances", "JSON array of fieldbus instances with interface and options")
	for _, family := range []struct {
		name   string
		config *ebusgateway.GrowattProjectCANConfig
	}{
		{"pcs", &cfg.GrowattPCSCANConfig}, {"link", &cfg.GrowattLINKCANConfig},
	} {
		c, prefix := family.config, "growatt-bms-"+family.name+"-can-"
		fs.BoolVar(&c.Enabled, prefix+"enabled", c.Enabled, "enable this independent family (disabled by default)")
		fs.StringVar(&c.Interface, prefix+"interface", c.Interface, "explicit SocketCAN interface; enabled CAN families require distinct interfaces")
		fs.DurationVar(&c.StaleAfter, prefix+"stale-after", c.StaleAfter, "positive native cache maximum age; required when enabled")
		fs.StringVar(&c.ProjectCode, prefix+"project-code", c.ProjectCode, "exact-case project code; LINK default only for use_default entries")
		fs.StringVar(&c.Release, prefix+"release", c.Release, "explicit four-digit release; LINK default only for use_default entries")
		fs.StringVar(&c.NativeProfile, prefix+"native-profile", c.NativeProfile, "explicit PCS profile: standard, extended19, parallel (LINK peer profile)")
		fs.StringVar(&c.Scope, prefix+"scope", c.Scope, "explicit local or aggregate scope; LINK requires local")
		fs.StringVar(&c.Bank, prefix+"bank", c.Bank, "explicit ordinary or parallel bank matching the PCS profile")
		fs.StringVar(&c.Context, prefix+"context", c.Context, "strict JSON array of explicit route and association entries, one per selection; all keys required; see docs/growatt-can-project-runtime-v1.md Gateway flags; no traffic-derived defaults; offline classifier: go run github.com/Project-Helianthus/helianthus-canbusreg/cmd/growatt-can-classify -input synthetic.txt or -input - for stdin")
	}
	fs.StringVar(&cfg.GrowattPCSCANConfig.NativeContract, "growatt-bms-pcs-can-native-contract", cfg.GrowattPCSCANConfig.NativeContract, "legacy19 or release11 when the explicit PCS selection requires disambiguation")
	fs.StringVar(&cfg.GrowattLINKCANConfig.SourceSelectors, "growatt-bms-link-can-source-selectors", cfg.GrowattLINKCANConfig.SourceSelectors, `one ordered JSON array, 1..32 entries: [{"source":1,"project_code":"QAAA","release":"0011","contract":"release11"}] or [{"source":1,"use_default":true,"contract":"release11"}]; sources 1..254 except 244,245; no omitted source inherits defaults`)
}

type growattProjectGate struct {
	Configured bool   `json:"configured"`
	Valid      bool   `json:"valid"`
	Status     string `json:"status"`
	Age        string `json:"age"`
}
type growattProjectVectorContext struct {
	Count      int                   `json:"count"`
	CountValid bool                  `json:"count_valid"`
	Gates      [4]growattProjectGate `json:"gates"`
}
type projectRouteContext struct {
	Source      uint8  `json:"source"`
	Destination uint8  `json:"destination"`
	Endpoint    string `json:"endpoint"`
	Group       string `json:"group"`
	Slot        string `json:"slot"`
	Epoch       uint64 `json:"epoch"`
	associationAssertions
}

type associationAssertions struct {
	InterfaceIndex     int                         `json:"interface_index"`
	SerialSlot         uint8                       `json:"serial_slot"`
	SerialSlotValid    bool                        `json:"serial_slot_valid"`
	NativeSlot         uint8                       `json:"native_slot"`
	NativeGroup        uint8                       `json:"native_group"`
	SlotValid          bool                        `json:"slot_valid"`
	GroupValid         bool                        `json:"group_valid"`
	PublisherResolved  bool                        `json:"publisher_resolved"`
	MeasurementValid   bool                        `json:"measurement_valid"`
	TemperatureValid   bool                        `json:"temperature_valid"`
	TopologyAssociated bool                        `json:"topology_associated"`
	FieldAge           string                      `json:"field_age"`
	Cells              growattProjectVectorContext `json:"cells"`
	Sensors            growattProjectVectorContext `json:"sensors"`
}

// Reject duplicate keys at every depth, nulls and trailing values before typed
// decoding. Required exact-case keys also keep absent assertions distinct from
// explicitly false validity and zero values.
func growattProjectJSONValue(d *json.Decoder) (any, error) {
	t, err := d.Token()
	if err != nil {
		return nil, err
	}
	switch t {
	case json.Delim('{'):
		m := map[string]any{}
		for d.More() {
			k, err := d.Token()
			if err != nil {
				return nil, err
			}
			key, ok := k.(string)
			if !ok {
				return nil, errors.New("context object key required")
			}
			if _, exists := m[key]; exists {
				return nil, fmt.Errorf("duplicate context key %q", key)
			}
			v, err := growattProjectJSONValue(d)
			if err != nil {
				return nil, err
			}
			m[key] = v
		}
		_, err = d.Token()
		return m, err
	case json.Delim('['):
		a := []any{}
		for d.More() {
			v, err := growattProjectJSONValue(d)
			if err != nil {
				return nil, err
			}
			a = append(a, v)
		}
		_, err = d.Token()
		return a, err
	case nil:
		return nil, errors.New("null context assertion")
	default:
		if _, delim := t.(json.Delim); delim {
			return nil, errors.New("invalid context delimiter")
		}
		return t, nil
	}
}
func growattProjectRequired(v any, typ reflect.Type, path string) error {
	switch typ.Kind() {
	case reflect.Struct:
		m, ok := v.(map[string]any)
		if !ok {
			return fmt.Errorf("%s requires an object", path)
		}
		fields := reflect.VisibleFields(typ)
		count := 0
		for _, f := range fields {
			if f.Anonymous {
				continue
			}
			count++
			key := f.Tag.Get("json")
			item, ok := m[key]
			if !ok {
				return fmt.Errorf("%s.%s required", path, key)
			}
			if err := growattProjectRequired(item, f.Type, path+"."+key); err != nil {
				return err
			}
		}
		if len(m) != count {
			return fmt.Errorf("%s has unknown keys", path)
		}
	case reflect.Array:
		a, ok := v.([]any)
		if !ok || len(a) != typ.Len() {
			return fmt.Errorf("%s requires exactly %d entries", path, typ.Len())
		}
		for i, item := range a {
			if err := growattProjectRequired(item, typ.Elem(), fmt.Sprintf("%s[%d]", path, i)); err != nil {
				return err
			}
		}
	}
	return nil
}
func parseProjectContexts(value string) ([]projectRouteContext, error) {
	if len(value) > 131072 {
		return nil, errors.New("context exceeds input bound")
	}
	d := json.NewDecoder(strings.NewReader(value))
	d.UseNumber()
	v, err := growattProjectJSONValue(d)
	if err != nil {
		return nil, err
	}
	if _, err = d.Token(); err != io.EOF {
		return nil, errors.New("trailing context JSON")
	}
	a, ok := v.([]any)
	if !ok || len(a) < 1 || len(a) > 32 {
		return nil, errors.New("context requires 1..32 entries")
	}
	for i, item := range a {
		if err = growattProjectRequired(item, reflect.TypeOf(projectRouteContext{}), fmt.Sprintf("context[%d]", i)); err != nil {
			return nil, err
		}
	}
	raw, err := json.Marshal(a)
	if err != nil {
		return nil, err
	}
	var result []projectRouteContext
	if err = json.Unmarshal(raw, &result); err != nil {
		return nil, errors.New("context assertion has invalid type or range")
	}
	return result, nil
}

type projectDriverConfig ebusgateway.GrowattProjectCANConfig

type fieldbusConfig struct {
	v104 ebusgateway.GrowattBMSCANConfig
	pcs  projectDriverConfig
	link projectDriverConfig
}

func fieldbusConfigFrom(cfg ebusgateway.Config) fieldbusConfig {
	return fieldbusConfig{v104: cfg.GrowattBMSCANConfig, pcs: projectDriverConfig(cfg.GrowattPCSCANConfig), link: projectDriverConfig(cfg.GrowattLINKCANConfig)}
}

type fieldbusDeclaration struct {
	iface   string
	options json.RawMessage
}

type fieldbusFlagValue struct {
	text         string
	declarations []fieldbusDeclaration
}

func (value *fieldbusFlagValue) String() string { return value.text }

func (value *fieldbusFlagValue) Set(input string) error {
	declarations, err := parseFieldbusDeclarations(input)
	if err != nil {
		return err
	}
	*value = fieldbusFlagValue{text: input, declarations: declarations}
	return nil
}

func declaredFieldbusInstances(fs *flag.FlagSet) []fieldbusDeclaration {
	if input := fs.Lookup("fieldbus-instances"); input != nil {
		if value, ok := input.Value.(*fieldbusFlagValue); ok {
			return value.declarations
		}
	}
	return nil
}

func parseFieldbusDeclarations(input string) ([]fieldbusDeclaration, error) {
	input = strings.TrimSpace(input)
	if input == "" {
		return nil, nil
	}
	var entries []json.RawMessage
	if input[0] != '[' || json.Unmarshal([]byte(input), &entries) != nil {
		return nil, errors.New("fieldbus instances require a JSON array")
	}
	declarations := make([]fieldbusDeclaration, 0, len(entries))
	for i, entry := range entries {
		declaration, err := parseFieldbusDeclaration(entry)
		if err != nil {
			return nil, fmt.Errorf("fieldbus instance %d: %w", i+1, err)
		}
		declarations = append(declarations, declaration)
	}
	return declarations, nil
}

func parseFieldbusDeclaration(entry json.RawMessage) (fieldbusDeclaration, error) {
	decoder := json.NewDecoder(bytes.NewReader(entry))
	if first, err := decoder.Token(); err != nil || first != json.Delim('{') {
		return fieldbusDeclaration{}, errors.New("entry must be an object")
	}
	members := make(map[string]json.RawMessage, 2)
	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			return fieldbusDeclaration{}, err
		}
		key, ok := token.(string)
		if !ok || (key != "interface" && key != "options") {
			return fieldbusDeclaration{}, errors.New("entry contains an unknown member")
		}
		if _, exists := members[key]; exists {
			return fieldbusDeclaration{}, fmt.Errorf("duplicate %q member", key)
		}
		var raw json.RawMessage
		if err := decoder.Decode(&raw); err != nil {
			return fieldbusDeclaration{}, err
		}
		members[key] = raw
	}
	var iface *string
	if err := json.Unmarshal(members["interface"], &iface); err != nil || iface == nil {
		return fieldbusDeclaration{}, errors.New("interface must be a string")
	}
	options := members["options"]
	if len(options) == 0 || options[0] != '{' {
		return fieldbusDeclaration{}, errors.New("options must be an object")
	}
	return fieldbusDeclaration{iface: *iface, options: options}, nil
}
