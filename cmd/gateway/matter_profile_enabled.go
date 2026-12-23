//go:build !nomatter

package main

import (
	"context"
	"flag"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-gateway/portal/catalogv1"
	bridge "github.com/Project-Helianthus/helianthus-matterreg/driver"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

const matterProfileEnabled = true

func matterProfileAvailable(ebusgateway.Config) bool { return true }

func bindMatterProfile(fs *flag.FlagSet) func(func(context.Context, ebusgateway.Config) error) func(context.Context, ebusgateway.Config) error {
	factory := bridge.NewFactory()
	configured := factory.BindFlags(fs)
	return func(next func(context.Context, ebusgateway.Config) error) func(context.Context, ebusgateway.Config) error {
		return func(ctx context.Context, cfg ebusgateway.Config) error {
			return runWithProfileDriver(ctx, cfg, factory, configured, next)
		}
	}
}

// runWithProfileDriver runs the gateway lifecycle with the driver of the build
// profile and hands over the flag's value. Startup decides from the saved choice
// and that value whether the driver is registered. A registered driver takes the
// path of a declared host instance, so the host plans, starts, recovers and
// stops it, and options it refuses are reported as a refused instance.
func runWithProfileDriver(ctx context.Context, cfg ebusgateway.Config, factory driver.Factory, configured func() (bool, driver.Config), next func(context.Context, ebusgateway.Config) error) error {
	enabled, options := configured()
	previous := activeProfileDriver
	activeProfileDriver = &profileDriver{factory: factory, instance: gatewayHostInstance{
		Kind: string(factory.Descriptor().Kinds[0]), Instance: options.Instance, Enabled: enabled,
		Transport: options.Transport, Options: options.Options,
	}}
	defer func() { activeProfileDriver = previous }()
	return next(ctx, cfg)
}

func newProfileM2MRuntime(cfg ebusgateway.Config, _ catalogv1.SourceCapture, bindings *managedSidecarBindings) (*m2mGraphQLRuntime, error) {
	return newM2MGraphQLRuntimeWithRoutes(cfg, bindings, nil)
}
