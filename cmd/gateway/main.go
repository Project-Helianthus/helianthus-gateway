package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/host"
)

func main() {
	// The local worker branch is selected from argv alone, before any gateway
	// configuration, flag, listener or job exists.
	if code, selected := dispatchEBusLocalWorker(os.Args, newEBusLocalWorkerChildPorts); selected {
		os.Exit(code)
	}
	// A command of a selected driver is likewise dispatched from argv alone.
	if code, selected := dispatchEarly(os.Args); selected {
		os.Exit(code)
	}

	cfg := ebusgateway.DefaultConfig()
	inputs := bindFlags(flag.CommandLine, &cfg)
	activePeer = bindPeerDriver(flag.CommandLine)
	profile := bindMatterProfile(flag.CommandLine)
	flag.Parse()
	if err := resolveModbusEndpointFile(&cfg.ModbusTCPConfig, inputs.modbusEndpointFile); err != nil {
		log.Fatalf("gateway: %v", err)
	}
	applyTransportSourcePolicy(&cfg)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	run := profile(run)
	if err := run(ctx, cfg); err != nil {
		if inputs.modbusEndpointFile != "" {
			err = redactFileSourcedModbusError(err, cfg.ModbusTCPConfig.Endpoint)
		}
		log.Fatalf("gateway: %v", err)
	}
}

func run(ctx context.Context, cfg ebusgateway.Config) error {
	previous := activeHeatingFactory
	activeHeatingFactory = newOwningHeatingFactory()
	defer func() { activeHeatingFactory = previous }()
	return runGatewayLifecycle(ctx, cfg)
}

// dispatchEarly offers argv to the drivers of ordinary startup. It reports the
// exit status and whether a driver took the command or failed on it.
func dispatchEarly(argv []string) (int, bool) {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	selected := append(gatewayDriverFactories(), newOwningHeatingFactory())
	handled, code, err := host.DispatchEarly(ctx, argv, selected...)
	if err != nil {
		log.Printf("gateway: %v", err)
		if code == 0 {
			code = 1
		}
		return code, true
	}
	return code, handled
}
