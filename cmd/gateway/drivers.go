package main

import (
	"encoding/json"
	"fmt"
	"log"

	fieldbus "github.com/Project-Helianthus/helianthus-canbusreg/driver"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

const fieldbusLINKProfile = fieldbus.ProfileLINK

func gatewayDriverFactories() []driver.Factory {
	return []driver.Factory{fieldbus.NewFactory()}
}

func configuredDriverInstances(cfg fieldbusConfig) []gatewayHostInstance {
	instances, err := configuredFieldbusInstances(cfg)
	if err != nil {
		log.Printf("driver configuration refused: %v", err)
	}
	return instances
}

func configuredFieldbusInstances(cfg fieldbusConfig) ([]gatewayHostInstance, error) {
	if err := cfg.validateInterfaces(); err != nil {
		return nil, err
	}
	var instances []gatewayHostInstance
	v104 := cfg.v104
	if v104.Enabled {
		options := fieldbus.Options{Profile: fieldbus.ProfileV104, CacheAge: v104.StaleAfter}
		instance, err := fieldbusHostInstance(v104.Interface, options)
		if err != nil {
			return nil, err
		}
		instances = append(instances, instance)
	}

	for _, project := range []struct {
		cfg     projectDriverConfig
		profile fieldbus.Profile
	}{
		{cfg.pcs, fieldbus.ProfilePCS},
		{cfg.link, fieldbus.ProfileLINK},
	} {
		if !project.cfg.Enabled {
			if project.cfg != (projectDriverConfig{}) {
				return nil, fmt.Errorf("%s: disabled profile has active fields", project.profile)
			}
			continue
		}
		instance, err := projectHostInstance(project.cfg, project.profile)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", project.profile, err)
		}
		instances = append(instances, instance)
	}
	return instances, nil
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
	specs, contexts, err := cfg.selections(profile == fieldbus.ProfileLINK)
	if err != nil {
		return gatewayHostInstance{}, err
	}
	assertions := make([]associationAssertions, 0, len(contexts))
	options := fieldbus.Options{Profile: profile, CacheAge: cfg.StaleAfter}
	for i, spec := range specs {
		assertions = append(assertions, contexts[i].associationAssertions)
		if profile == fieldbus.ProfileLINK {
			options.Sources = append(options.Sources, fieldbus.LINKSourceSelection{
				PCSFlavor: spec.PCSFlavor, ProjectCode: spec.ProjectCode, Release: spec.Release, Choice: spec.Choice,
				Direction: spec.Direction, Scope: spec.Scope, Bank: spec.Bank,
				Endpoint: spec.Endpoint, Group: spec.Group, Slot: spec.Slot, Epoch: spec.Epoch,
				RouteSet: spec.RouteSet, Source: spec.Source, Destination: spec.Destination,
			})
		} else {
			options.PCS = &fieldbus.PCSSelection{
				Flavor: spec.Flavor, ProjectCode: spec.ProjectCode, Release: spec.Release, Choice: spec.Choice,
				Direction: spec.Direction, Scope: spec.Scope, Bank: spec.Bank,
				Endpoint: spec.Endpoint, Group: spec.Group, Slot: spec.Slot, Epoch: spec.Epoch,
				RouteSet: spec.RouteSet, Source: spec.Source, Destination: spec.Destination,
			}
		}
	}
	options.Context, err = json.Marshal(assertions)
	if err != nil {
		return gatewayHostInstance{}, err
	}
	return fieldbusHostInstance(cfg.Interface, options)
}
