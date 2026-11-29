package main

import (
	"encoding/json"
	"errors"
	"fmt"

	fieldbus "github.com/Project-Helianthus/helianthus-canbusreg/driver"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

const fieldbusLINKProfile = fieldbus.ProfileLINK

type fieldbusFamily int

const (
	fieldbusV104 fieldbusFamily = iota
	fieldbusPCS
	fieldbusLINK
)

func gatewayDriverFactories() []driver.Factory {
	return []driver.Factory{fieldbus.NewFactory()}
}

func configuredFieldbusInstances(cfg fieldbusConfig) ([]gatewayHostInstance, []fieldbusFamily) {
	v104 := cfg.v104
	families := [...]struct {
		enabled  bool
		active   bool
		iface    string
		instance func() (gatewayHostInstance, error)
	}{
		fieldbusV104: {v104.Enabled, v104.Interface != "" || v104.StaleAfter != 0, v104.Interface, func() (gatewayHostInstance, error) {
			return fieldbusHostInstance(v104.Interface, fieldbus.Options{Profile: fieldbus.ProfileV104, CacheAge: v104.StaleAfter})
		}},
		fieldbusPCS: {cfg.pcs.Enabled, cfg.pcs != (projectDriverConfig{}), cfg.pcs.Interface, func() (gatewayHostInstance, error) {
			return projectHostInstance(cfg.pcs, fieldbus.ProfilePCS)
		}},
		fieldbusLINK: {cfg.link.Enabled, cfg.link != (projectDriverConfig{}), cfg.link.Interface, func() (gatewayHostInstance, error) {
			return projectHostInstance(cfg.link, fieldbus.ProfileLINK)
		}},
	}
	useCount := make(map[string]int, len(families))
	for _, family := range families {
		if family.enabled {
			useCount[family.iface]++
		}
	}
	var instances []gatewayHostInstance
	var refused []fieldbusFamily
	for i, family := range families {
		if !family.enabled {
			if family.active {
				refused = append(refused, fieldbusFamily(i))
			}
			continue
		}
		instance, err := family.instance()
		if err != nil || useCount[family.iface] > 1 {
			refused = append(refused, fieldbusFamily(i))
			continue
		}
		instances = append(instances, instance)
	}
	return instances, refused
}

func fieldbusHostInstance(iface string, options fieldbus.Options) (gatewayHostInstance, error) {
	transport, err := json.Marshal(fieldbus.TransportConfig{Interface: iface})
	if err != nil {
		return gatewayHostInstance{}, err
	}
	raw, err := json.Marshal(options)
	if err != nil {
		return gatewayHostInstance{}, err
	}
	if _, err := fieldbus.ParseConfig(transport, raw); err != nil {
		return gatewayHostInstance{}, err
	}
	return gatewayHostInstance{
		Kind: string(fieldbus.Kind), Instance: string(options.Profile), Enabled: true,
		Transport: transport, Options: raw,
	}, nil
}

func projectHostInstance(cfg projectDriverConfig, profile fieldbus.Profile) (gatewayHostInstance, error) {
	flavor, err := cfg.selectionFlavor()
	if err != nil {
		return gatewayHostInstance{}, err
	}
	contexts, err := parseProjectContexts(cfg.Context)
	if err != nil {
		return gatewayHostInstance{}, err
	}

	options := fieldbus.Options{Profile: profile, CacheAge: cfg.StaleAfter}
	if profile == fieldbus.ProfileLINK {
		if cfg.NativeContract != "" || cfg.Scope != "local" {
			return gatewayHostInstance{}, errors.New("LINK requires local scope and per-source contract")
		}
		options.Sources, err = fieldbus.ParseLINKSourceSelectors(cfg.SourceSelectors, cfg.ProjectCode, cfg.Release)
		if err != nil {
			return gatewayHostInstance{}, err
		}
		if len(options.Sources) != len(contexts) {
			return gatewayHostInstance{}, errors.New("one explicit context per selection required")
		}
		for i := range options.Sources {
			entry, route := &options.Sources[i], contexts[i]
			if route.Source != entry.Source {
				return gatewayHostInstance{}, fmt.Errorf("context[%d].source must match ordered selection", i)
			}
			if !route.validLINKDestination() {
				return gatewayHostInstance{}, errors.New("invalid LINK context")
			}
			entry.PCSFlavor, entry.Direction = flavor, "module-to-coordinator"
			entry.Scope, entry.Bank = cfg.Scope, cfg.Bank
			entry.Endpoint, entry.Group, entry.Slot, entry.Epoch = route.Endpoint, route.Group, route.Slot, route.Epoch
			entry.RouteSet, entry.Destination = true, route.Destination
		}
	} else {
		if cfg.SourceSelectors != "" {
			return gatewayHostInstance{}, errors.New("PCS cannot contain LINK source selectors")
		}
		route := contexts[0]
		options.PCS = &fieldbus.PCSSelection{
			Flavor: flavor, ProjectCode: cfg.ProjectCode, Release: cfg.Release, Choice: cfg.NativeContract,
			Direction: "bms-to-pcs", Scope: cfg.Scope, Bank: cfg.Bank,
			Endpoint: route.Endpoint, Group: route.Group, Slot: route.Slot, Epoch: route.Epoch,
			RouteSet: true, Source: route.Source, Destination: route.Destination,
		}
	}
	assertions := make([]associationAssertions, len(contexts))
	for i, route := range contexts {
		assertions[i] = route.associationAssertions
	}
	options.Context, err = json.Marshal(assertions)
	if err != nil {
		return gatewayHostInstance{}, err
	}
	instance, err := fieldbusHostInstance(cfg.Interface, options)
	if err != nil {
		return gatewayHostInstance{}, err
	}
	// The driver can retain an unresolved selection. Explicit gateway
	// enablement requires a resolved native contract for every selection.
	if err := requireResolvedSelections(cfg.Interface, contexts[0].InterfaceIndex, options); err != nil {
		return gatewayHostInstance{}, err
	}
	return instance, nil
}

func requireResolvedSelections(iface string, index int, options fieldbus.Options) error {
	identity, err := projectInterfaceIdentity(iface, index)
	if err != nil {
		return err
	}
	if options.PCS != nil {
		selection, err := fieldbus.NewPCSSelection(identity, *options.PCS)
		if err != nil {
			return err
		}
		if selection.SelectionGroup() == "" {
			return errors.New("unsupported explicit native selection")
		}
		return nil
	}
	selections, err := fieldbus.NewLINKSelections(identity, options.Sources)
	if err != nil {
		return err
	}
	for i, entry := range selections.Entries {
		if entry.Selection.SelectionGroup() == "" {
			return fmt.Errorf("context[%d]: unsupported explicit native selection", i)
		}
	}
	return nil
}
