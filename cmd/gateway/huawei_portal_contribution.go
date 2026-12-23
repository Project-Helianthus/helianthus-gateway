package main

import (
	"github.com/Project-Helianthus/helianthus-gateway/portal/catalogv1"
	"github.com/Project-Helianthus/helianthus-gateway/portal/contributionv1"
)

// huaweiPortalNativeContract is the typed native contract that the Huawei
// instance contribution's diagnostics reference: the instance status that the
// driver method read-instance-status returns. A member is a JSON path of it.
var huaweiPortalNativeContract = contributionv1.NativeContractRef{Owner: "helianthus-ebusgateway", Contract: "huawei-instance-status", Version: "2.0.0"}

// huaweiPortalManifestID is the per-instance contribution. Its owner is the
// instance driver, so every instance contributes under its own identity.
const huaweiPortalManifestID = "portal.huawei.instance"

// huaweiPortalDiagnostics is the closed member set: gateway identity class,
// child routing (routed unit and class), freshness, withheld reasons and
// resource IDs. Every member is a field of the instance status; none of them
// describes decoding, a register or a route.
var huaweiPortalDiagnostics = []struct{ id, member, label string }{
	{"gateway_family", "family", "Gateway identity class"},
	{"gateway_qualified", "qualified", "Gateway identified"},
	{"disposition", "disposition", "Cycle disposition"},
	{"child_unit", "children.unit", "Routed unit"},
	{"child_family", "children.family", "Child class"},
	{"child_evidence", "children.evidence", "Child freshness"},
	{"child_reason", "children.reason", "Child withheld reason"},
	{"child_refusal", "children.refusal", "Publication refusal"},
	{"child_resource", "children.resource", "Child resource"},
	{"published_resources", "published_resources", "Published resources"},
	{"loss", "loss", "Withheld items"},
}

// huaweiPortalNativeMember admits exactly the Huawei status members, and only
// as typed fields of the Huawei native contract.
func huaweiPortalNativeMember(contract contributionv1.NativeContractRef, kind, member string) bool {
	if contract != huaweiPortalNativeContract || kind != "field" {
		return false
	}
	for _, item := range huaweiPortalDiagnostics {
		if item.member == member {
			return true
		}
	}
	return false
}

// gatewayPortalHuaweiDescriptor is one instance's contribution. It carries
// native diagnostics only: the PV assets the instance publishes are SemReg
// assets and render through the generic semantic surfaces, never through a
// Huawei product view.
func gatewayPortalHuaweiDescriptor(driver string) contributionv1.Manifest {
	const group = "instance"
	diagnostics := make([]contributionv1.Diagnostic, 0, len(huaweiPortalDiagnostics))
	ids := make([]string, 0, len(huaweiPortalDiagnostics))
	for order, item := range huaweiPortalDiagnostics {
		diagnostics = append(diagnostics, contributionv1.Diagnostic{ID: item.id, Group: group, Label: contributionv1.Label{Key: huaweiPortalManifestID + "." + item.id, Default: item.label}, MemberID: item.member, Kind: "field", Order: int32(order)})
		ids = append(ids, item.id)
	}
	return contributionv1.Manifest{Contract: contributionv1.Contract, ManifestID: huaweiPortalManifestID, ManifestVersion: "1.0.0",
		Contributor: contributionv1.Contributor{DriverID: driver, NativeContract: huaweiPortalNativeContract},
		Requires:    contributionv1.Requirements{SemanticKernel: contributionv1.SemanticKernel, Packs: []contributionv1.PackRef{catalogv1.FivePacks[1]}},
		Groups:      []contributionv1.Group{{ID: group, Label: contributionv1.Label{Key: huaweiPortalManifestID + ".group", Default: "Instance"}, ResourceContext: group}},
		Fields:      []contributionv1.Field{},
		Views:       []contributionv1.View{{ID: huaweiPortalManifestID + ".routing", Group: group, Label: contributionv1.Label{Key: huaweiPortalManifestID + ".routing", Default: "Routing"}, Renderer: "evidence_table", Slot: "native_diagnostics", FieldIDs: []string{}, DiagnosticIDs: ids}},
		Actions:     []contributionv1.Action{}, Diagnostics: diagnostics}
}
