package main

import (
	"context"
	"encoding/json"

	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-modbusreg/tesla"
)

// The two charger tools read the retained state of the charger instance of the
// host. Neither read sends a request to the charger.

// chargerProfileReads serves the retained profile tool.
type chargerProfileReads struct {
	bindings   *managedSidecarBindings
	configured bool
}

// chargerLimitReads serves the current-limit tool.
type chargerLimitReads struct{ bindings *managedSidecarBindings }

type chargerStatusAnswer struct {
	Disposition     string                       `json:"disposition"`
	Compatibility   string                       `json:"compatibility"`
	OutboundAllowed bool                         `json:"outbound_allowed"`
	NativeRecords   []mcp.TeslaHSCV1NativeRecord `json:"native_records"`
}

// TeslaHSCV1 returns the profile state and the retained payloads of the
// configured charger. Without one it returns the disabled profile.
func (p chargerProfileReads) TeslaHSCV1(ctx context.Context) (mcp.TeslaHSCV1Result, error) {
	if !p.configured {
		const unknown = "unknown"
		profile, err := tesla.NewHSCProfile(tesla.HSCProfileConfig{Node: 0x10, CompatibilityVersion: unknown})
		if err != nil {
			return mcp.TeslaHSCV1Result{}, err
		}
		return mcp.TeslaHSCV1Result{Disposition: string(profile.Disposition()), Compatibility: unknown, OutboundAllowed: profile.OutboundAllowed()}, nil
	}
	var answer chargerStatusAnswer
	if err := p.bindings.nativeRead(ctx, managedChargerID, "read-charger-status", struct{}{}, &answer); err != nil {
		return mcp.TeslaHSCV1Result{}, err
	}
	return mcp.TeslaHSCV1Result(answer), nil
}

type chargerLimitsAnswer struct {
	OperationVersion string `json:"operation_version"`
	Persistent       struct {
		Present              bool   `json:"present"`
		MaxOutputCurrentAmps uint32 `json:"max_output_current_amps"`
		RequestPayload       []byte `json:"request_payload"`
		TerminalPayload      []byte `json:"terminal_payload"`
	} `json:"persistent"`
	Provisional struct {
		Present                 bool   `json:"present"`
		LimitCurrentMaxAmps     uint32 `json:"limit_current_max_amps"`
		LimitTimeoutSeconds     uint32 `json:"limit_timeout_s"`
		InhibitCharging         bool   `json:"inhibit_charging"`
		SetRequestPayload       []byte `json:"set_request_payload"`
		AckPayload              []byte `json:"ack_payload"`
		ReadbackRequestPayload  []byte `json:"readback_request_payload"`
		ReadbackTerminalPayload []byte `json:"readback_terminal_payload"`
	} `json:"provisional"`
}

// TeslaGen3EVSECurrentLimitV1 returns the limits the charger instance holds. A
// limit that the driver does not report as present stays absent.
func (p chargerLimitReads) TeslaGen3EVSECurrentLimitV1(ctx context.Context) (mcp.TeslaGen3EVSECurrentLimitV1Source, error) {
	var answer chargerLimitsAnswer
	if err := p.bindings.nativeRead(ctx, managedChargerID, "read-current-limits", struct{}{}, &answer); err != nil {
		return mcp.TeslaGen3EVSECurrentLimitV1Source{}, err
	}
	return answer.source()
}

func (a chargerLimitsAnswer) source() (mcp.TeslaGen3EVSECurrentLimitV1Source, error) {
	var out mcp.TeslaGen3EVSECurrentLimitV1Source
	if held := a.Persistent; held.Present {
		limit, err := tesla.NewGen3PersistentCurrentLimit(tesla.Gen3PersistentCurrentLimitSpec{
			OperationVersion: a.OperationVersion, MaxOutputCurrentAmps: held.MaxOutputCurrentAmps,
			RequestPayload: held.RequestPayload, TerminalPayload: held.TerminalPayload,
		})
		if err != nil {
			return mcp.TeslaGen3EVSECurrentLimitV1Source{}, err
		}
		out.Persistent = &limit
	}
	if held := a.Provisional; held.Present {
		limit, err := tesla.NewGen3ProvisionalCurrentLimit(tesla.Gen3ProvisionalCurrentLimitSpec{
			OperationVersion: a.OperationVersion, LimitCurrentMaxAmps: held.LimitCurrentMaxAmps,
			LimitTimeoutSeconds: held.LimitTimeoutSeconds, InhibitCharging: held.InhibitCharging,
			SetRequestPayload: held.SetRequestPayload, AckPayload: held.AckPayload,
			ReadbackRequestPayload: held.ReadbackRequestPayload, ReadbackTerminalPayload: held.ReadbackTerminalPayload,
		})
		if err != nil {
			return mcp.TeslaGen3EVSECurrentLimitV1Source{}, err
		}
		out.Provisional = &limit
	}
	if out.Persistent == nil && out.Provisional == nil {
		return out, mcp.ErrTeslaGen3EVSECurrentLimitV1ProviderUnavailable
	}
	return out, nil
}

// chargerCurrentRead is the typed charger read. The host assigns the asset of
// the charger instance and the driver takes no asset operand, so the configured
// charger asset names that instance here.
func (b *managedSidecarBindings) chargerCurrentRead(ctx context.Context, asset string) (json.RawMessage, bool) {
	if b != nil && b.sidecars != nil {
		for _, record := range b.sidecars.hostInstances {
			if record.statusID == managedChargerID && record.asset != "" && record.asset == asset {
				asset = string(managedInstanceAsset(managedChargerID))
				break
			}
		}
	}
	return hostSemanticCurrentRead(b.hostTree, hostEVSEPack, b.now)(ctx, asset)
}
