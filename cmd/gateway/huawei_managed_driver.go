package main

import (
	"context"
	"errors"
	"strings"

	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/mcp"
	"github.com/Project-Helianthus/helianthus-modbusreg/huawei"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

var errHuaweiInstanceUnavailable = errors.New("huawei instance unavailable")

// huaweiStatusTool reports whether tool is the status tool of a configured
// Huawei family. Its name carries the family.
func (p hostModbusMCPProvider) huaweiStatusTool(tool string) bool {
	for _, entry := range p.cfg.Endpoints {
		name := strings.ReplaceAll(entry.Family, ".", "_")
		if strings.HasPrefix(name, "huawei_") && tool == "modbus_v1_"+name+"_status_get" {
			return p.huaweiConfigured(modbusTCPFamily(entry.Family), entry.Label)
		}
	}
	return false
}

// huaweiConfigured reports whether a valid endpoint set holds the entry.
func (p hostModbusMCPProvider) huaweiConfigured(family modbusTCPFamily, label string) bool {
	if records, err := modbusTCPHostInstances(p.cfg); err != nil || len(records) == 0 {
		return false
	}
	for _, entry := range p.cfg.Endpoints {
		if modbusTCPFamily(entry.Family) == family && entry.Label == label {
			return true
		}
	}
	return false
}

type huaweiInstanceAnswer struct {
	Disposition string `json:"disposition"`
	Qualified   bool   `json:"qualified"`
	Children    []struct {
		Unit                uint8             `json:"unit"`
		Family              string            `json:"family"`
		Profile             string            `json:"profile"`
		Evidence            string            `json:"evidence"`
		Reason              string            `json:"reason"`
		Resource            semreg.ResourceID `json:"resource"`
		IdentityLinkState   string            `json:"identity_link_state"`
		BindingIncarnations int               `json:"binding_incarnations"`
		Refusal             string            `json:"refusal"`
	} `json:"children"`
	PublishedResources []semreg.ResourceID `json:"published_resources"`
	Loss               []string            `json:"loss"`
}

// HuaweiInstanceStatus returns the status of one configured instance. The
// driver publishes the children of an instance as resources of one asset, so a
// published child and the published list both name the asset of the instance.
func (p hostModbusMCPProvider) HuaweiInstanceStatus(ctx context.Context, family, label string) (mcp.HuaweiInstanceStatus, error) {
	out := mcp.HuaweiInstanceStatus{Instance: label, Family: family, Children: []mcp.HuaweiInstanceChildStatus{}, PublishedAssetIDs: []string{}, Loss: []string{}}
	id, ok := modbusTCPDriverID(modbusTCPFamily(family), label)
	if !ok || !p.huaweiConfigured(modbusTCPFamily(family), label) {
		return out, errHuaweiInstanceUnavailable
	}
	if entry := p.bindings.entry(id); entry != nil && entry.withheld != nil {
		return out, entry.withheld
	}
	var answer huaweiInstanceAnswer
	if err := p.bindings.nativeRead(ctx, id, "read-instance-status", struct{}{}, &answer); err != nil {
		return out, err
	}
	out.Disposition, out.Qualified = answer.Disposition, answer.Qualified
	if out.Disposition == "" {
		out.Disposition = string(huawei.ProviderCycleIncomplete)
	}
	asset := string(managedInstanceAsset(id))
	sources := p.bindings.assetSources(ctx, id)
	for _, child := range answer.Children {
		status := mcp.HuaweiInstanceChildStatus{
			Unit: child.Unit, Family: child.Family, Profile: child.Profile, Evidence: child.Evidence, Reason: child.Reason,
			Refusal: child.Refusal, IdentityLinkState: child.IdentityLinkState, BindingIncarnations: child.BindingIncarnations,
		}
		if child.IdentityLinkState != "" {
			status.SourceDescriptors = sources
		}
		if child.IdentityLinkState == mcp.HuaweiIdentityLinkQualified {
			status.AssetID = asset
		}
		out.Children = append(out.Children, status)
	}
	if len(answer.PublishedResources) != 0 {
		out.PublishedAssetIDs = append(out.PublishedAssetIDs, asset)
	}
	out.Loss = append(out.Loss, answer.Loss...)
	return out, nil
}

// assetSources counts the source descriptors of the asset of an instance.
func (b *managedSidecarBindings) assetSources(ctx context.Context, id runtimecontrol.DriverID) int {
	graph := b.hostTree()
	if graph == nil {
		return 0
	}
	filter := driver.Filter{Assets: []semreg.AssetID{managedInstanceAsset(id)}}
	cut, err := graph.SemanticInput(filter).Capture(ctx, filter)
	if err != nil {
		return 0
	}
	count := 0
	for _, snapshot := range cut.Snapshots {
		count += len(snapshot.Sources)
	}
	return count
}
