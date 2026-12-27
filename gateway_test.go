package ebusgateway

import (
	"errors"
	"testing"

	ebuserrors "github.com/Project-Helianthus/helianthus-ebusgo/errors"
	"github.com/Project-Helianthus/helianthus-ebusgo/transport"
)

func TestNormalizeTransportConfigRejectsUnsupportedEndpointScheme(t *testing.T) {
	_, err := normalizeTransportConfig(TransportConfig{
		Address: "unsupported://127.0.0.1:9999",
	})
	if err == nil {
		t.Fatalf("expected error for unsupported endpoint scheme")
	}
}

func TestNormalizeTransportConfigRejectsNetworkURIWithoutHostPort(t *testing.T) {
	for _, endpoint := range []string{
		"enh://adapter.invalid",
		"ens://adapter.invalid",
		"tcp://adapter.invalid",
		"tcp-plain://adapter.invalid",
		"udp-plain://adapter.invalid",
		"ebusd://adapter.invalid",
		"ebusd-tcp://adapter.invalid",
		"adapter-direct://adapter.invalid",
		"adapter-direct-ens://adapter.invalid",
		"tcp-plain://:9999",
		"tcp-plain://adapter.invalid:",
		"tcp-plain://adapter.invalid:notaport",
	} {
		t.Run(endpoint, func(t *testing.T) {
			_, err := normalizeTransportConfig(TransportConfig{Address: endpoint})
			if !errors.Is(err, ebuserrors.ErrInvalidPayload) {
				t.Fatalf("normalizeTransportConfig(%q) error = %v, want ErrInvalidPayload", endpoint, err)
			}
		})
	}
}

func TestNormalizeTransportConfigENHUnixEndpoint(t *testing.T) {
	cfg, err := normalizeTransportConfig(TransportConfig{
		Address: "enh:///var/run/ebusd/ebusd.socket",
	})
	if err != nil {
		t.Fatalf("normalizeTransportConfig error = %v", err)
	}
	if cfg.Protocol != TransportENH {
		t.Fatalf("protocol = %q; want %q", cfg.Protocol, TransportENH)
	}
	if cfg.Network != "unix" {
		t.Fatalf("network = %q; want unix", cfg.Network)
	}
	if cfg.Address != "/var/run/ebusd/ebusd.socket" {
		t.Fatalf("address = %q; want /var/run/ebusd/ebusd.socket", cfg.Address)
	}
}

func TestNormalizeTransportConfigUDPPlainEndpoint(t *testing.T) {
	cfg, err := normalizeTransportConfig(TransportConfig{
		Address: "udp-plain://127.0.0.1:9999",
	})
	if err != nil {
		t.Fatalf("normalizeTransportConfig error = %v", err)
	}
	if cfg.Protocol != TransportUDPPlain {
		t.Fatalf("protocol = %q; want %q", cfg.Protocol, TransportUDPPlain)
	}
	if cfg.Network != "udp" {
		t.Fatalf("network = %q; want udp", cfg.Network)
	}
	if cfg.Address != "127.0.0.1:9999" {
		t.Fatalf("address = %q; want 127.0.0.1:9999", cfg.Address)
	}
}

func TestNormalizeTransportConfigTCPPlainEndpoint(t *testing.T) {
	cfg, err := normalizeTransportConfig(TransportConfig{
		Address: "tcp-plain://127.0.0.1:9999",
	})
	if err != nil {
		t.Fatalf("normalizeTransportConfig error = %v", err)
	}
	if cfg.Protocol != TransportTCPPlain {
		t.Fatalf("protocol = %q; want %q", cfg.Protocol, TransportTCPPlain)
	}
	if cfg.Network != "tcp" {
		t.Fatalf("network = %q; want tcp", cfg.Network)
	}
	if cfg.Address != "127.0.0.1:9999" {
		t.Fatalf("address = %q; want 127.0.0.1:9999", cfg.Address)
	}
}

func TestNormalizeTransportConfigAdapterDirectEndpoints(t *testing.T) {
	tests := []struct {
		name         string
		endpoint     string
		wantProtocol TransportProtocol
	}{
		{name: "enh family", endpoint: "adapter-direct://adapter.local:9999", wantProtocol: TransportAdapterDirect},
		{name: "ens family", endpoint: "adapter-direct-ens://adapter.local:9999", wantProtocol: transportAdapterDirectENS},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cfg, err := normalizeTransportConfig(TransportConfig{
				Protocol: TransportENH,
				Network:  "unix",
				Address:  test.endpoint,
			})
			if err != nil {
				t.Fatalf("normalizeTransportConfig() error = %v", err)
			}
			if cfg.Protocol != test.wantProtocol || cfg.Network != "tcp" || cfg.Address != "adapter.local:9999" {
				t.Fatalf("normalized tuple = %q/%q/%q, want %q/tcp/adapter.local:9999", cfg.Protocol, cfg.Network, cfg.Address, test.wantProtocol)
			}
			if got := EBusDriverTransportProtocol(TransportConfig{Protocol: TransportENH, Network: "unix", Address: test.endpoint}); got != TransportAdapterDirect {
				t.Fatalf("EBusDriverTransportProtocol() = %q, want stable adapter-direct shape", got)
			}
			if path, special := ResolveAdmissionPath(cfg.Protocol); path != TransportAdmissionSourceSelectionCapable || !special {
				t.Fatalf("ResolveAdmissionPath(%q) = %q/%v, want source-selection-capable/true", cfg.Protocol, path, special)
			}
		})
	}
}

func TestNormalizeTransportConfigCanonicalizesEbusdAlias(t *testing.T) {
	cfg, err := normalizeTransportConfig(TransportConfig{
		Protocol: TransportProtocol("ebusd"),
		Network:  "tcp",
		Address:  "127.0.0.1:9999",
	})
	if err != nil {
		t.Fatalf("normalizeTransportConfig error = %v", err)
	}
	if cfg.Protocol != TransportEbusdTCP {
		t.Fatalf("protocol = %q; want %q", cfg.Protocol, TransportEbusdTCP)
	}
}

func TestPassiveTransportSupported(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		cfg  Config
		want bool
	}{
		{
			name: "protocol field ebusd-tcp",
			cfg: Config{
				TransportConfig: TransportConfig{
					Protocol: TransportEbusdTCP,
					Network:  "tcp",
					Address:  "127.0.0.1:8888",
				},
			},
			want: false,
		},
		{
			name: "endpoint scheme ebusd",
			cfg: Config{
				TransportConfig: TransportConfig{
					Address: "ebusd://127.0.0.1:8888",
				},
			},
			want: false,
		},
		{
			name: "enh transport",
			cfg: Config{
				TransportConfig: TransportConfig{
					Protocol: TransportENH,
					Network:  "tcp",
					Address:  "127.0.0.1:9999",
				},
			},
			want: true,
		},
		{
			name: "direct enh remote adapter unsupported",
			cfg: Config{
				TransportConfig: TransportConfig{
					Protocol: TransportENH,
					Network:  "tcp",
					Address:  "192.168.100.2:9999",
				},
			},
			want: false,
		},
		{
			name: "direct ens remote adapter unsupported",
			cfg: Config{
				TransportConfig: TransportConfig{
					Protocol: TransportENS,
					Network:  "tcp",
					Address:  "192.168.100.2:9999",
				},
			},
			want: false,
		},
		{
			name: "direct enh remote adapter hostname unsupported",
			cfg: Config{
				TransportConfig: TransportConfig{
					Protocol: TransportENH,
					Network:  "tcp",
					Address:  "adapter.local:9999",
				},
			},
			want: false,
		},
		{
			name: "remote ens proxy-like endpoint supported",
			cfg: Config{
				TransportConfig: TransportConfig{
					Protocol: TransportENS,
					Network:  "tcp",
					Address:  "192.168.100.4:19001",
				},
			},
			want: true,
		},
		{
			name: "remote ens proxy-like hostname endpoint supported",
			cfg: Config{
				TransportConfig: TransportConfig{
					Protocol: TransportENS,
					Network:  "tcp",
					Address:  "proxy.local:19001",
				},
			},
			want: true,
		},
		{
			name: "local ens proxy endpoint supported",
			cfg: Config{
				TransportConfig: TransportConfig{
					Protocol: TransportENS,
					Network:  "tcp",
					Address:  "127.0.0.1:19001",
				},
			},
			want: true,
		},
		{
			name: "loopback endpoint uri supported",
			cfg: Config{
				TransportConfig: TransportConfig{
					Address: "ens://127.0.0.1:19001",
				},
			},
			want: true,
		},
		{
			name: "remote endpoint uri unsupported",
			cfg: Config{
				TransportConfig: TransportConfig{
					Address: "enh://192.168.100.2:9999",
				},
			},
			want: false,
		},
		{
			name: "remote endpoint hostname uri unsupported",
			cfg: Config{
				TransportConfig: TransportConfig{
					Address: "ens://adapter.local:9999",
				},
			},
			want: false,
		},
		{
			name: "remote proxy-like endpoint uri supported",
			cfg: Config{
				TransportConfig: TransportConfig{
					Address: "ens://192.168.100.4:19001",
				},
			},
			want: true,
		},
		{
			name: "remote proxy-like hostname endpoint uri supported",
			cfg: Config{
				TransportConfig: TransportConfig{
					Address: "ens://proxy.local:19001",
				},
			},
			want: true,
		},
		{
			name: "unix endpoint unchanged",
			cfg: Config{
				TransportConfig: TransportConfig{
					Protocol: TransportENH,
					Network:  "unix",
					Address:  "/var/run/adapter.sock",
				},
			},
			want: true,
		},
		{
			name: "pre-wired passive transport overrides heuristic",
			cfg: Config{
				PassiveTransport: transport.NewLoopback(),
				TransportConfig: TransportConfig{
					Protocol: TransportENH,
					Network:  "tcp",
					Address:  "192.168.100.2:9999",
				},
			},
			want: true,
		},
		{
			name: "pre-wired passive transport overrides ebusd-tcp",
			cfg: Config{
				PassiveTransport: transport.NewLoopback(),
				TransportConfig: TransportConfig{
					Protocol: TransportEbusdTCP,
					Network:  "tcp",
					Address:  "127.0.0.1:8888",
				},
			},
			want: true,
		},
	}

	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			if got := PassiveTransportSupported(test.cfg); got != test.want {
				t.Fatalf("PassiveTransportSupported() = %v; want %v", got, test.want)
			}
		})
	}
}
