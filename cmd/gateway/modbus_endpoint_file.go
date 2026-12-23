package main

import (
	"errors"
	"flag"
	"io"
	"net"
	"net/url"
	"os"
	"sort"
	"strings"
	"syscall"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
)

const maxModbusEndpointFileBytes = 512

const (
	redactedModbusEndpoint  = "[REDACTED_MODBUS_ENDPOINT]"
	redactedNetworkEndpoint = "[REDACTED_NETWORK_ENDPOINT]"
)

type gatewayFlagInputs struct {
	modbusEndpointFile  string
	modbusEndpointsFile string
	// flags is the set these inputs were bound to; it tells explicitly set
	// flags from defaults when the configuration is selected.
	flags *flag.FlagSet
}

// resolveModbusEndpointFile resolves the Modbus TCP configuration after flag
// parsing. When the configuration was bound with -modbus-tcp-endpoints-file
// set, it selects configuration v2; otherwise the single-line v1 path below
// runs exactly as before.
func resolveModbusEndpointFile(config *ebusgateway.ModbusTCPConfig, path string) error {
	if config == nil {
		return errors.New("invalid Modbus TCP endpoint file configuration")
	}
	if inputs, ok := takeModbusTCPFlagBinding(config); ok && inputs.explicit(modbusEndpointsFlag) {
		return resolveModbusEndpointsDocument(config, inputs.modbusEndpointsFile, inputs.explicit(modbusTCPV1Flags...))
	}
	if !config.Enabled {
		// TCP endpoint inputs remain inert while disabled, but the independent
		// explicitly configured Growatt RTU observer shares this composition
		// boundary and must survive TCP endpoint normalization.
		growatt, tesla := config.GrowattBMSRS485, config.TeslaGen3HSC
		*config = ebusgateway.ModbusTCPConfig{GrowattBMSRS485: growatt, TeslaGen3HSC: tesla}
		return nil
	}
	if path == "" {
		return nil
	}
	if config.Endpoint != "" {
		return errors.New("modbus TCP endpoint inputs are mutually exclusive")
	}

	content, err := readProtectedModbusFile(path, maxModbusEndpointFileBytes)
	if err != nil {
		return errors.New("invalid Modbus TCP endpoint file")
	}
	endpoint := string(content)
	if err := ValidateTCPEndpoint(endpoint); err != nil {
		return errors.New("invalid Modbus TCP endpoint file")
	}
	config.Endpoint = endpoint
	return nil
}

// ValidateTCPEndpoint applies the endpoint grammar of a TCP connection without
// opening one.
func ValidateTCPEndpoint(endpoint string) error {
	_, err := dialAddress(endpoint)
	return err
}

func dialAddress(endpoint string) (string, error) {
	parsed, err := url.Parse(endpoint)
	if err != nil || parsed.Scheme != "tcp" || parsed.Host == "" ||
		parsed.User != nil || parsed.Path != "" || parsed.RawQuery != "" ||
		parsed.Fragment != "" {
		return "", errors.New("invalid TCP endpoint")
	}
	if _, _, err := net.SplitHostPort(parsed.Host); err != nil {
		return "", errors.New("invalid TCP endpoint")
	}
	return parsed.Host, nil
}

var errProtectedModbusFile = errors.New("unsafe or unreadable protected Modbus file")

// readProtectedModbusFile reads one protected Modbus input: a regular file
// that is not a link, owned by the effective user, with mode 0400 or 0600,
// between 1 and maxBytes bytes. Every refusal is the same categorical error.
func readProtectedModbusFile(path string, maxBytes int64) ([]byte, error) {
	before, err := os.Lstat(path)
	if err != nil || !before.Mode().IsRegular() {
		return nil, errProtectedModbusFile
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, errProtectedModbusFile
	}
	defer func() { _ = file.Close() }()
	after, err := file.Stat()
	if err != nil || !after.Mode().IsRegular() || !os.SameFile(before, after) {
		return nil, errProtectedModbusFile
	}
	if permissions := after.Mode().Perm(); permissions != 0o400 && permissions != 0o600 {
		return nil, errProtectedModbusFile
	}
	stat, ok := after.Sys().(*syscall.Stat_t)
	if !ok || stat.Uid != uint32(os.Geteuid()) {
		return nil, errProtectedModbusFile
	}
	if after.Size() < 1 || after.Size() > maxBytes {
		return nil, errProtectedModbusFile
	}
	content, err := io.ReadAll(io.LimitReader(file, maxBytes+1))
	if err != nil || len(content) < 1 || int64(len(content)) > maxBytes {
		return nil, errProtectedModbusFile
	}
	return content, nil
}

func redactFileSourcedModbusError(err error, endpoint string) error {
	return redactFileSourcedModbusEndpoints(err, endpoint)
}

// redactFileSourcedModbusEndpoints redacts every file-sourced endpoint, its
// host and its host name from err: the single v1 endpoint or every entry of
// the configuration v2 document.
func redactFileSourcedModbusEndpoints(err error, endpoints ...string) error {
	values := make(map[string]string)
	for _, endpoint := range endpoints {
		if endpoint == "" {
			continue
		}
		addEndpointRedaction(values, endpoint, redactedModbusEndpoint)
		if parsed, parseErr := url.Parse(endpoint); parseErr == nil {
			addEndpointRedaction(values, parsed.Host, redactedModbusEndpoint)
			addEndpointRedaction(values, parsed.Hostname(), redactedModbusEndpoint)
		}
	}
	if err == nil || len(values) == 0 {
		return err
	}
	collectEndpointRedactions(err, values, 0)
	ordered := make([]string, 0, len(values))
	for value := range values {
		ordered = append(ordered, value)
	}
	sort.Slice(ordered, func(i, j int) bool { return len(ordered[i]) > len(ordered[j]) })
	message := err.Error()
	for _, value := range ordered {
		message = strings.ReplaceAll(message, value, values[value])
	}
	return errors.New(message)
}

func addEndpointRedaction(values map[string]string, value, marker string) {
	if value == "" {
		return
	}
	if current, exists := values[value]; exists && current != marker {
		values[value] = redactedNetworkEndpoint
		return
	}
	values[value] = marker
}

func collectEndpointRedactions(err error, values map[string]string, depth int) {
	if err == nil || depth > 32 {
		return
	}
	if networkError, ok := err.(*net.OpError); ok && networkError.Addr != nil {
		addEndpointRedaction(values, networkError.Addr.String(), redactedNetworkEndpoint)
	}
	if dnsError, ok := err.(*net.DNSError); ok && dnsError.Name != "" {
		addEndpointRedaction(values, dnsError.Name, redactedNetworkEndpoint)
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		for _, child := range joined.Unwrap() {
			collectEndpointRedactions(child, values, depth+1)
		}
		return
	}
	if wrapped, ok := err.(interface{ Unwrap() error }); ok {
		collectEndpointRedactions(wrapped.Unwrap(), values, depth+1)
	}
}
