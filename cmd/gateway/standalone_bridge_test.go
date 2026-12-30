//go:build !nomatter

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestStandaloneBridgeRead(t *testing.T) {
	binary := os.Getenv("HELIANTHUS_STANDALONE_BINARY")
	if binary == "" {
		t.Skip("HELIANTHUS_STANDALONE_BINARY names no built gateway")
	}
	state := t.TempDir()
	reader := os.Getenv("HELIANTHUS_STANDALONE_READER")
	gatewayArgs := standaloneArgs(t, "HELIANTHUS_STANDALONE_GATEWAY_ARGS")
	readerArgs := standaloneArgs(t, "HELIANTHUS_STANDALONE_READER_ARGS")
	if !filepath.IsAbs(binary) || !filepath.IsAbs(reader) {
		t.Fatal("gateway and reader executable paths must be absolute")
	}

	device := h08ServePeer(t, "127.0.0.1:0")
	setInverterImage(device, recordedPVImage())
	probe, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	address := probe.LocalAddr().(*net.UDPAddr)
	if err := probe.Close(); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	replacements := strings.NewReplacer("@BRIDGE@", address.String(), "@DEVICE@", device.endpoint())
	for _, args := range [][]string{gatewayArgs, readerArgs} {
		for i, arg := range args {
			args[i] = replacements.Replace(arg)
		}
	}
	exited := startStandaloneGateway(t, binary, state, gatewayArgs)
	awaitStandaloneBridge(ctx, t, address, exited)

	command := exec.CommandContext(ctx, reader, readerArgs...)
	command.Dir, command.Stderr = state, os.Stderr
	output, err := command.Output()
	if err != nil {
		t.Fatalf("commission and read: %v", err)
	}
	if err := checkStandaloneBridgeReading(output); err != nil {
		t.Fatalf("%v\n%s", err, output)
	}
	t.Logf("commissioned bridge and read recorded inverter power:\n%s", output)
}

func standaloneArgs(t *testing.T, name string) []string {
	t.Helper()
	var args []string
	if err := json.Unmarshal([]byte(os.Getenv(name)), &args); err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	return args
}

func startStandaloneGateway(t *testing.T, binary, state string, args []string) <-chan struct{} {
	t.Helper()
	output, err := os.Create(filepath.Join(state, "gateway.log"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = output.Close()
		if t.Failed() {
			log, _ := os.ReadFile(output.Name())
			t.Logf("gateway output:\n%s", log)
		}
	})
	command := exec.Command(binary, args...)
	command.Dir, command.Stdout, command.Stderr = state, output, output
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan struct{})
	go func() {
		_ = command.Wait()
		close(exited)
	}()
	t.Cleanup(func() {
		_ = command.Process.Signal(syscall.SIGTERM)
		select {
		case <-exited:
		case <-time.After(30 * time.Second):
			_ = command.Process.Kill()
			<-exited
		}
	})
	return exited
}

func awaitStandaloneBridge(ctx context.Context, t *testing.T, address *net.UDPAddr, exited <-chan struct{}) {
	t.Helper()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-exited:
			t.Fatal("gateway exited before the bridge listened")
		case <-ctx.Done():
			t.Fatal("bridge did not listen")
		case <-ticker.C:
		}
		probe, err := net.ListenUDP("udp4", address)
		if errors.Is(err, syscall.EADDRINUSE) {
			return
		}
		if err != nil {
			t.Fatalf("check bridge listener: %v", err)
		}
		_ = probe.Close()
	}
}

func checkStandaloneBridgeReading(output []byte) error {
	type deviceType struct {
		Name string
	}
	type endpoint struct {
		Number      int          `json:"endpoint"`
		DeviceTypes []deviceType `json:"device_types"`
	}
	type sensorRef struct {
		number, parent int
	}
	type powerReading struct {
		sensor sensorRef
		value  *int64
	}
	const recordedPower = -4_321_500 // 4321.5 W of generation, in mW with import positive.
	alternating := map[sensorRef]bool{}
	var powers []powerReading
	decoder := json.NewDecoder(bytes.NewReader(output))
	for {
		var reading struct {
			endpoint
			PartOf    *endpoint `json:"part_of"`
			Cluster   string
			Attribute string
			Value     json.RawMessage
		}
		if err := decoder.Decode(&reading); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			return fmt.Errorf("decode reader output: %w", err)
		}
		if reading.PartOf == nil || !slices.Contains(reading.PartOf.DeviceTypes, deviceType{Name: "SolarPower"}) ||
			!slices.Contains(reading.DeviceTypes, deviceType{Name: "ElectricalSensor"}) ||
			reading.Number <= 0 || reading.PartOf.Number <= 0 || reading.Number == reading.PartOf.Number {
			continue
		}
		sensor := sensorRef{number: reading.Number, parent: reading.PartOf.Number}
		switch {
		case reading.Cluster == "Descriptor" && reading.Attribute == "TagList":
			// The alternating-current sensor carries Common Number tag 1.
			type semanticTag struct {
				Namespace int `json:"1"`
				Number    int `json:"2"`
			}
			var tags []semanticTag
			if err := json.Unmarshal(reading.Value, &tags); err != nil {
				return fmt.Errorf("decode sensor %d tags: %w", sensor.number, err)
			}
			if slices.Contains(tags, semanticTag{Namespace: 7, Number: 1}) {
				alternating[sensor] = true
			}
		case reading.Cluster == "ElectricalPowerMeasurement" && reading.Attribute == "ActivePower":
			var value *int64
			if err := json.Unmarshal(reading.Value, &value); err != nil {
				return fmt.Errorf("decode sensor %d power: %w", sensor.number, err)
			}
			powers = append(powers, powerReading{sensor: sensor, value: value})
		}
	}
	var matched int
	for _, power := range powers {
		if !alternating[power.sensor] {
			continue
		}
		if power.value == nil {
			return fmt.Errorf("inverter sensor %d ActivePower is null, want %d mW", power.sensor.number, recordedPower)
		}
		if *power.value != recordedPower {
			return fmt.Errorf("inverter sensor %d ActivePower is %d mW, want %d mW", power.sensor.number, *power.value, recordedPower)
		}
		matched++
	}
	if len(alternating) != 1 || matched != 1 {
		return fmt.Errorf("expected one alternating-current inverter sensor and one power reading, got %d sensors and %d readings", len(alternating), matched)
	}
	return nil
}

func TestStandaloneBridgeReading(t *testing.T) {
	const endpoint = `"endpoint":4,"device_types":[{"name":"ElectricalSensor"}],"part_of":{"endpoint":2,"device_types":[{"name":"SolarPower"}]}`
	const tag = `{` + endpoint + `,"cluster":"Descriptor","attribute":"TagList","value":[{"0":null,"1":7,"2":1}]}` + "\n"
	const reading = `{` + endpoint + `,"cluster":"ElectricalPowerMeasurement","attribute":"ActivePower","value":-4321500}` + "\n"

	for _, tc := range []struct {
		name, output string
		valid        bool
	}{
		{name: "recorded power", output: reading + tag, valid: true},
		{name: "also has direct-current sensor", output: reading + tag +
			strings.ReplaceAll(strings.ReplaceAll(tag, `"endpoint":4`, `"endpoint":5`), `"2":1`, `"2":2`) +
			strings.ReplaceAll(reading, `"endpoint":4`, `"endpoint":5`), valid: true},
		{name: "different value", output: tag + strings.ReplaceAll(reading, "-4321500", "-4321499")},
		{name: "null value", output: tag + strings.ReplaceAll(reading, "-4321500", "null")},
		{name: "different sensor", output: tag + strings.ReplaceAll(reading, `"endpoint":4`, `"endpoint":5`)},
		{name: "different parent", output: tag + strings.ReplaceAll(reading, `"endpoint":2`, `"endpoint":3`)},
		{name: "different sensor type", output: tag + strings.ReplaceAll(reading, "ElectricalSensor", "PowerSource")},
		{name: "different parent type", output: tag + strings.ReplaceAll(reading, "SolarPower", "BatteryStorage")},
		{name: "different tag namespace", output: reading + strings.ReplaceAll(tag, `"1":7`, `"1":8`)},
		{name: "different tag number", output: reading + strings.ReplaceAll(tag, `"2":1`, `"2":2`)},
		{name: "different cluster", output: tag + strings.ReplaceAll(reading, "ElectricalPowerMeasurement", "Descriptor")},
		{name: "different attribute", output: tag + strings.ReplaceAll(reading, "ActivePower", "Frequency")},
		{name: "duplicate reading", output: tag + reading + reading},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := checkStandaloneBridgeReading([]byte(tc.output))
			if (err == nil) != tc.valid {
				t.Fatalf("valid reading = %t, want %t (error: %v)", err == nil, tc.valid, err)
			}
		})
	}
}
