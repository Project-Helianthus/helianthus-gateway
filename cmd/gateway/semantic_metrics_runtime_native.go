package main

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	ebusgateway "github.com/Project-Helianthus/helianthus-gateway"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/tree"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
)

// namespaceUnit is the quantity and the unit name a published unit identifier
// stands for in the native renderer. The renderer converts the value into the
// unit its family fixes; the published value and unit stay as they are in the
// namespace.
type namespaceUnit struct {
	quantity string
	unit     string
}

var namespaceUnits = map[semreg.DefinitionID]namespaceUnit{
	"unit.kelvin":                 {"temperature", "kelvin"},
	"unit.celsius":                {"temperature", "celsius"},
	"unit.pascal":                 {"pressure", "pascal"},
	"unit.bar":                    {"pressure", "bar"},
	"unit.cubic_metre_per_second": {"volume_flow", "cubic_meter_per_second"},
	"unit.litre_per_minute":       {"volume_flow", "litre_per_minute"},
	"unit.joule":                  {"energy", "joule"},
	"unit.kilowatt_hour":          {"energy", "kilowatt_hour"},
	"unit.watt":                   {"power", "watt"},
	"unit.second":                 {"time", "second"},
	"unit.ratio":                  {"ratio", "ratio"},
	"unit.percent":                {"ratio", "percent"},
	"unit.count":                  {"count", "count"},
	"unit.revolution_per_minute":  {"rotational_speed", "revolution_per_minute"},
	"unit.hertz":                  {"frequency", "hertz"},
	"unit.ampere":                 {"current", "ampere"},
	"unit.volt":                   {"voltage", "volt"},
}

// namespaceObservations reads every numeric attribute member the drivers have
// registered in their namespaces, from the retained observations of one tree
// cut. Labels come from the owning point declaration and its member binding.
// The scoped reference is used only for ownership. Unknown and stale points
// carry only their held age.
func (m *gatewaySemanticMetrics) namespaceObservations(ctx context.Context, at time.Time) ([]ebusgateway.NativeObservation, error) {
	if m.tree == nil {
		return nil, nil
	}
	changes, ok := m.tree.Registry.Since(0)
	if !ok {
		return nil, errors.New("namespace registry history unavailable")
	}
	// Without a registered member there is nothing to read, and the scrape
	// takes no second cut of the host.
	members := false
	for _, change := range changes {
		members = members || change.Kind == tree.ChangeMember
	}
	if !members {
		return nil, nil
	}
	cut, err := m.tree.Capture(ctx, tree.CutOptions{})
	if err != nil {
		return nil, fmt.Errorf("namespace capture: %w", err)
	}
	defer func() { _ = cut.Close() }()
	seen := map[tree.Ref]bool{}
	var out []ebusgateway.NativeObservation
	for _, change := range changes {
		if change.Kind != tree.ChangeMember || seen[change.Ref] {
			continue
		}
		seen[change.Ref] = true
		if point, ok := namespacePoint(ctx, cut, change.Ref, at); ok {
			out = append(out, point)
		}
	}
	return out, nil
}

func namespacePoint(ctx context.Context, cut *tree.TreeCut, ref tree.Ref, at time.Time) (ebusgateway.NativeObservation, bool) {
	descriptor, err := cut.Describe(ctx, ref)
	if err != nil || descriptor.Withdrawn {
		return ebusgateway.NativeObservation{}, false
	}
	key, err := tree.ParseKey(string(ref))
	if err != nil {
		return ebusgateway.NativeObservation{}, false
	}
	node, err := cut.Describe(ctx, tree.Ref(key.Node.String()))
	if err != nil || node.Withdrawn {
		return ebusgateway.NativeObservation{}, false
	}
	point, ok := declaredNativePoint(node, descriptor)
	if !ok {
		return ebusgateway.NativeObservation{}, false
	}
	point.Identity = string(ref)
	value, err := cut.Read(ctx, ref, tree.ReadOptions{})
	return namespaceReadObservation(point, value, err, at)
}

// A retained point contract qualifies its class in the node kind and admits
// members selected by its owning registry. The contract ID is the protocol
// label of the registry owner followed by this suffix.
const retainedPointSuffix = "reg.retained_point"

// nativeLabelDomain is the documented domain of the protocol label, one label
// to a line. It is data, so this code names no member of it.
//
//go:embed native_label_domain.txt
var nativeLabelDomain string

var nativeDeviceClass = regexp.MustCompile(`^[a-z][a-z0-9]*(_[a-z0-9]+)*$`)

func declaredNativePoint(node, member tree.Descriptor) (ebusgateway.NativeObservation, bool) {
	label, retained := strings.CutSuffix(string(node.Contract), retainedPointSuffix)
	if !retained || !slices.Contains(strings.Fields(nativeLabelDomain), label) || member.Mode != "retained" || member.Local == "" {
		return ebusgateway.NativeObservation{}, false
	}
	device, qualified := strings.CutPrefix(string(node.NodeKind), "native.device.")
	unit, knownUnit := namespaceUnits[member.Unit]
	if !qualified || !nativeDeviceClass.MatchString(device) || !knownUnit {
		return ebusgateway.NativeObservation{}, false
	}
	switch member.Schema {
	case node.Contract + ".number":
		if member.Unit == "unit.kelvin" {
			return ebusgateway.NativeObservation{}, false
		}
	case node.Contract + ".temperature", node.Contract + ".temperature_difference":
		if unit.quantity != "temperature" {
			return ebusgateway.NativeObservation{}, false
		}
		if member.Schema == node.Contract+".temperature_difference" {
			unit.quantity = "temperature_difference"
		}
	default:
		return ebusgateway.NativeObservation{}, false
	}

	point := ebusgateway.NativeObservation{
		Protocol: label,
		Device:   device, Point: member.Local, DriverInstance: string(member.Instance.Instance),
		Quantity: unit.quantity, NativeUnit: unit.unit,
	}
	if member.Channel != "" {
		index, err := strconv.ParseUint(member.Channel, 10, 64)
		if err != nil || strconv.FormatUint(index, 10) != member.Channel {
			return ebusgateway.NativeObservation{}, false
		}
		point.Index, point.Indexed = member.Channel, true
	}
	return point, true
}

func namespaceReadObservation(point ebusgateway.NativeObservation, value tree.Value, readErr error, at time.Time) (ebusgateway.NativeObservation, bool) {
	if value.Derived {
		return ebusgateway.NativeObservation{}, false
	}
	if value.Age != nil {
		if nanoseconds, err := strconv.ParseUint(string(*value.Age), 10, 64); err == nil {
			age := float64(nanoseconds) / float64(time.Second)
			point.AgeSeconds = &age
		}
	} else if value.ReceivedAt != nil && value.ReceivedAt.ClockID == "clock.utc" {
		if nanoseconds, err := strconv.ParseInt(string(value.ReceivedAt.UnixNanoseconds), 10, 64); err == nil {
			age := at.Sub(time.Unix(0, nanoseconds)).Seconds()
			point.AgeSeconds = &age
		}
	}
	if readErr != nil {
		return point, true
	}
	switch value.Status {
	case tree.StatusCurrent, tree.StatusLiveOnly, tree.StatusChanged:
		if value.Freshness != semreg.FreshnessFresh {
			return point, true
		}
		number, err := strconv.ParseFloat(strings.TrimSpace(string(value.Encoded)), 64)
		if err != nil || math.IsNaN(number) || math.IsInf(number, 0) {
			return ebusgateway.NativeObservation{}, false
		}
		point.NativeValue, point.Fresh = &number, true
	case tree.StatusStale, tree.StatusAbsent, tree.StatusUnavailable:
	default:
		return ebusgateway.NativeObservation{}, false
	}
	return point, true
}
