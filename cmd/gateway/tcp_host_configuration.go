package main

import (
	"encoding/json"
	"time"
)

type tcpHostTransport struct {
	Endpoint    string        `json:"endpoint"`
	DialTimeout time.Duration `json:"dial_timeout"`
}

type tcpHostOptions struct {
	Label  string         `json:"label"`
	Family string         `json:"family"`
	Units  []int          `json:"units,omitempty"`
	Pacing *tcpHostPacing `json:"pacing,omitempty"`
}

type tcpHostPacing struct {
	Gap            time.Duration `json:"gap"`
	Settle         time.Duration `json:"settle"`
	Cycle          time.Duration `json:"cycle"`
	BackoffFloor   time.Duration `json:"backoff_floor"`
	BackoffCeiling time.Duration `json:"backoff_ceiling"`
}

func tcpHostRecord(kind, instance string, endpoint tcpHostTransport, label, family string, units []byte, pacing *tcpHostPacing) (gatewayHostInstance, error) {
	transport, err := json.Marshal(endpoint)
	if err != nil {
		return gatewayHostInstance{}, err
	}
	options := tcpHostOptions{Label: label, Family: family, Pacing: pacing}
	for _, unit := range units {
		options.Units = append(options.Units, int(unit))
	}
	raw, err := json.Marshal(options)
	if err != nil {
		return gatewayHostInstance{}, err
	}
	return gatewayHostInstance{
		Kind: kind, Instance: instance, Enabled: true, Transport: transport, Options: raw,
	}, nil
}
