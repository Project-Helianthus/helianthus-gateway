package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"reflect"
	"slices"
	"sort"
	"testing"
)

func TestDriversComposeThreeConfiguredInstances(t *testing.T) {
	cfg := fieldbusConfigFrom(cx21Combined(t))
	instances, err := configuredFieldbusInstances(cfg)
	if err != nil {
		t.Fatal(err)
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

func TestDriversHostInstanceDocuments(t *testing.T) {
	raw, err := os.ReadFile("testdata/fieldbus-host-instances-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		Name           string                     `json:"name"`
		GatewayOptions map[string]json.RawMessage `json:"gateway_options"`
		Instance       json.RawMessage            `json:"instance"`
	}
	if err := json.Unmarshal(raw, &cases); err != nil {
		t.Fatal(err)
	}
	for _, tc := range cases {
		t.Run(tc.Name, func(t *testing.T) {
			args := make([]string, 0, len(tc.GatewayOptions))
			for name, raw := range tc.GatewayOptions {
				value := string(raw)
				if len(raw) > 0 && raw[0] == '"' {
					if err := json.Unmarshal(raw, &value); err != nil {
						t.Fatal(err)
					}
				}
				args = append(args, "-"+name+"="+value)
			}
			sort.Strings(args)
			cfg := parseGatewayFlags(t, args...)
			instances, err := configuredFieldbusInstances(fieldbusConfigFrom(cfg))
			if err != nil {
				t.Fatal(err)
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
