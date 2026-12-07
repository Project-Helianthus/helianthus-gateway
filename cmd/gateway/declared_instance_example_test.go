package main

import (
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

func TestDeclaredInstanceExampleIsPlanned(t *testing.T) {
	page, err := os.ReadFile("../../docs/architecture/managed-sidecar-composition.md")
	if err != nil {
		t.Fatal(err)
	}
	_, rest, found := strings.Cut(string(page), "\ngateway -host-instances='")
	if !found {
		t.Fatal("operator page is missing the host declaration")
	}
	raw, _, found := strings.Cut(rest, "'\n```\n")
	if !found {
		t.Fatal("operator page has an unterminated host declaration")
	}
	_, flags := parseGatewayFlagSet(t, "-host-instances="+raw)
	declarations := declaredHostInstances(flags)
	if len(declarations) != 1 {
		t.Fatalf("got %d declarations, want one", len(declarations))
	}
	entry := declarations[0]
	kind := driver.DriverKind(entry.Kind)
	factories := gatewayDriverFactories()
	index := slices.IndexFunc(factories, func(factory driver.Factory) bool {
		return slices.Contains(factory.Descriptor().Kinds, kind)
	})
	if index < 0 {
		t.Fatalf("no registered driver for %q", kind)
	}
	plans, err := factories[index].Plan(driver.Config{
		Instance: entry.Instance, Enabled: entry.Enabled, Transport: entry.Transport, Options: entry.Options,
	})
	if err != nil || len(plans) != 1 {
		t.Fatalf("expected one plan for %s/%s, got %d: %v", kind, entry.Instance, len(plans), err)
	}
	if err := plans[0].Validate(); err != nil {
		t.Fatal(err)
	}
}
