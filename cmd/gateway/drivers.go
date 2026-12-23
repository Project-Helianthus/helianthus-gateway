package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	fieldbus "github.com/Project-Helianthus/helianthus-canbusreg/driver"
	heating "github.com/Project-Helianthus/helianthus-ebusreg/driver"
	peer "github.com/Project-Helianthus/helianthus-eebusreg/driver"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimestate"
	"github.com/Project-Helianthus/helianthus-gateway/portal"
	managed "github.com/Project-Helianthus/helianthus-modbusreg/driver"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
	"golang.org/x/text/unicode/norm"
)

type fieldbusFamily int

const (
	fieldbusV104 fieldbusFamily = iota
	fieldbusPCS
	fieldbusLINK
)

var activeHeatingFactory *heating.Factory

// activeProfileDriver is the driver of the build profile, or nil.
var activeProfileDriver *profileDriver

func newOwningHeatingFactory() *heating.Factory {
	return heating.NewFactory()
}

func heatingFactory() *heating.Factory {
	return activeHeatingFactory
}

type heatingResponderFactory struct{ *heating.Factory }

func (factory heatingResponderFactory) responderCapability(key string) ([]byte, bool, error) {
	return factory.StandardResponderCapability(driver.InstanceKey(key))
}

// peerStatusID is the driver id that saved Portal records and status readers
// use for the peer instance configured from flags.
const peerStatusID = runtimecontrol.DriverID(peer.PrimaryInstance)

// peerMetricLabel and peerReadinessKey are the names under which the driver
// expects its transport metric and its readiness.
const (
	peerMetricLabel  = peer.MetricLabel
	peerReadinessKey = peer.ReadinessKey
)

// peerRef is the host reference of the peer instance configured from flags.
var peerRef = life.Ref{Driver: peer.Kind, Instance: peer.PrimaryInstance}

// peerDriver is a peer factory with the flags bound to it. The factory keeps
// what it planned, so the host and the operator socket use the same one.
type peerDriver struct {
	factory    *peerFactory
	configured func() (bool, driver.Config)
}

// peerFactory is the peer factory of the driver, which resolves the listener
// address of an instance while it plans. An interface may get its address only
// after the gateway has started, so an address that is not there yet does not
// refuse the configuration: each start attempt plans again, and the retry
// policy of the driver covers it.
type peerFactory struct {
	*peer.Factory
	plan  func(driver.Config) ([]driver.InstancePlan, error)
	serve func(driver.InstanceKey, http.Handler) (func(context.Context) error, error)

	mu      sync.Mutex
	configs map[driver.InstanceKey]driver.Config
	// waiting holds the instances whose address is not there yet, each with
	// the operator socket to open once it is.
	waiting map[driver.InstanceKey]*waitingOperator
}

// waitingOperator is an operator socket that opens when the driver can plan
// its instance. handler is nil until the socket is asked for and after it stops.
type waitingOperator struct {
	handler http.Handler
	stop    func(context.Context) error
}

func newPeerFactory() *peerFactory {
	factory := peer.NewFactory()
	return &peerFactory{
		Factory: factory, plan: factory.Plan, serve: factory.ServeOperator,
		configs: map[driver.InstanceKey]driver.Config{}, waiting: map[driver.InstanceKey]*waitingOperator{},
	}
}

// peerAddressMissing reports a plan refused only because the interface, or the
// one address of it that the configuration selects, is not there.
func peerAddressMissing(err error) bool {
	var lookup *net.OpError
	return errors.As(err, &lookup) || err != nil && strings.Contains(err.Error(), "unique valid addresses in configured subnets")
}

func (f *peerFactory) Plan(config driver.Config) ([]driver.InstancePlan, error) {
	key := driver.InstanceKey(config.Instance)
	f.mu.Lock()
	defer f.mu.Unlock()
	plans, err := f.plan(config)
	switch {
	case peerAddressMissing(err):
		// The plan of an unset configuration carries the same retry policy.
		_, unset := bindPeerDriver(flag.NewFlagSet("", flag.ContinueOnError)).configured()
		unset.Instance = config.Instance
		if plans, err = peer.NewFactory().Plan(unset); err != nil {
			return nil, err
		}
		if f.waiting[key] == nil {
			f.waiting[key] = new(waitingOperator)
		}
	case err != nil:
		return nil, err
	default:
		f.addressFoundLocked(key)
	}
	config.Transport, config.Options = bytes.Clone(config.Transport), bytes.Clone(config.Options)
	f.configs[key] = config
	return plans, nil
}

// Construct plans the instance again, so that every start attempt resolves the
// address anew.
func (f *peerFactory) Construct(ctx context.Context, plan driver.InstancePlan) (driver.Instance, error) {
	if err := f.replan(plan.Instance); err != nil {
		return nil, err
	}
	return f.Factory.Construct(ctx, plan)
}

func (f *peerFactory) replan(key driver.InstanceKey) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	config, ok := f.configs[key]
	if !ok {
		return nil
	}
	if _, err := f.plan(config); err != nil {
		log.Printf("driver start attempt failed driver=%s: %v", key, err)
		if peerAddressMissing(err) {
			return peerAddressError{err}
		}
		return err
	}
	f.addressFoundLocked(key)
	return nil
}

// peerAddressError enters the retry series of the host.
type peerAddressError struct{ error }

func (peerAddressError) Retryable() bool { return true }

func (failure peerAddressError) Unwrap() error { return failure.error }

func (f *peerFactory) addressFoundLocked(key driver.InstanceKey) {
	operator := f.waiting[key]
	delete(f.waiting, key)
	if operator == nil || operator.handler == nil {
		return
	}
	stop, err := f.serve(key, operator.handler)
	if err != nil {
		log.Printf("operator socket unavailable driver=%s: %v", key, err)
		return
	}
	operator.stop = stop
}

// serveOperator opens the operator socket of an instance. The driver opens it
// only for an instance it has planned, so the socket of an instance that waits
// for its address opens together with that address.
func (f *peerFactory) serveOperator(key driver.InstanceKey, handler http.Handler) (func(context.Context) error, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	operator := f.waiting[key]
	if operator == nil {
		return f.serve(key, handler)
	}
	operator.handler = handler
	return func(ctx context.Context) error {
		f.mu.Lock()
		stop := operator.stop
		operator.handler, operator.stop = nil, nil
		f.mu.Unlock()
		if stop == nil {
			return nil
		}
		return stop(ctx)
	}, nil
}

// activePeer is the peer driver of the running configuration. Until main
// selects the one bound to the command line, its flags are unset.
var activePeer = bindPeerDriver(flag.NewFlagSet("", flag.ContinueOnError))

func bindPeerDriver(fs *flag.FlagSet) *peerDriver {
	factory := newPeerFactory()
	return &peerDriver{factory: factory, configured: factory.BindFlags(fs)}
}

func (d *peerDriver) enabled() bool {
	enabled, _ := d.configured()
	return enabled
}

// hostInstance is the instance the flags describe. One that is not to run
// takes the options of unset flags, because the factory refuses a disabled
// configuration that still names active fields.
func (d *peerDriver) hostInstance(run bool) gatewayHostInstance {
	configured := d.configured
	if !run {
		configured = bindPeerDriver(flag.NewFlagSet("", flag.ContinueOnError)).configured
	}
	_, config := configured()
	return gatewayHostInstance{
		Kind: string(peer.Kind), Instance: string(peer.PrimaryInstance), Enabled: run,
		Options: config.Options, statusID: peerStatusID,
	}
}

// peerOperatorServer returns the operator socket of the peer instance when the
// instance is configured to run, and nil otherwise.
func peerOperatorServer(instances []gatewayHostInstance) operatorServer {
	if !slices.ContainsFunc(instances, func(instance gatewayHostInstance) bool {
		return instance.Enabled && hostInstanceRef(instance) == peerRef
	}) {
		return nil
	}
	factory := activePeer.factory
	return func(handler http.Handler) (func(context.Context) error, error) {
		return factory.serveOperator(peerRef.Instance, handler)
	}
}

func gatewayDriverFactories() []driver.Factory {
	factories := []driver.Factory{fieldbus.NewFactory(), new(managed.Factory), activePeer.factory}
	if factory := heatingFactory(); factory != nil {
		factories = append(factories, factory)
	}
	if profile := activeProfileDriver; profile != nil && profile.registered {
		factories = append(factories, profile.factory)
	}
	return factories
}

// managedHostKind is the driver kind of the records formed from the managed
// driver options.
func managedHostKind() string { return string(new(managed.Factory).Descriptor().Kinds[0]) }

func hostInstanceRef(instance gatewayHostInstance) life.Ref {
	return life.Ref{Driver: driver.DriverKind(instance.Kind), Instance: driver.InstanceKey(instance.Instance)}
}

func declaredHostStatusID(ref life.Ref) runtimecontrol.DriverID {
	return runtimecontrol.DriverID(fmt.Sprintf("host.instance.%x", sha256.Sum256([]byte(ref.ID()))))
}

// refusedHostInstance is one configured instance the host does not receive,
// with the reason its driver gave.
type refusedHostInstance struct {
	id     runtimecontrol.DriverID
	reason string
}

func configuredHostInstances(declared, existing []gatewayHostInstance) ([]gatewayHostInstance, []refusedHostInstance) {
	factories := gatewayDriverFactories()
	plannedClaims := make([][]driver.TransportClaim, len(declared))
	invalid := make([]string, len(declared))
	for i, instance := range declared {
		ref := hostInstanceRef(instance)
		for _, factory := range factories {
			if !slices.Contains(factory.Descriptor().Kinds, ref.Driver) {
				continue
			}
			if slices.ContainsFunc(existing, func(other gatewayHostInstance) bool { return hostInstanceRef(other) == ref }) ||
				slices.ContainsFunc(declared[:i], func(other gatewayHostInstance) bool { return hostInstanceRef(other) == ref }) {
				invalid[i] = "the kind and instance pair is already configured"
				break
			}
			plans, err := factory.Plan(driver.Config{
				Instance: instance.Instance, Enabled: instance.Enabled,
				Transport: bytes.Clone(instance.Transport), Options: bytes.Clone(instance.Options),
			})
			switch {
			case err != nil:
				invalid[i] = err.Error()
			case len(plans) != 1 || plans[0].Driver != ref.Driver || plans[0].Instance != ref.Instance:
				invalid[i] = "the driver did not plan the configured instance"
			default:
				if err := plans[0].Validate(); err != nil {
					invalid[i] = err.Error()
				} else {
					plannedClaims[i] = plans[0].Transports
				}
			}
			break
		}
	}
	conflicts := conflictingHostClaims(plannedClaims)
	var instances []gatewayHostInstance
	var refused []refusedHostInstance
	for i, instance := range declared {
		if instance.statusID == "" {
			instance.statusID = declaredHostStatusID(hostInstanceRef(instance))
		}
		if invalid[i] == "" && conflicts[i] {
			invalid[i] = "another configured instance holds the same transport"
		}
		if invalid[i] != "" {
			refused = append(refused, refusedHostInstance{id: instance.statusID, reason: invalid[i]})
			continue
		}
		instances = append(instances, instance)
	}
	return instances, refused
}

func conflictingHostClaims(planned [][]driver.TransportClaim) []bool {
	type claimGroup struct {
		instances []int
		exclusive bool
	}
	groups := make(map[[3]string]claimGroup)
	for i, claims := range planned {
		for _, claim := range claims {
			key := [3]string{norm.NFC.String(claim.Provider), norm.NFC.String(claim.ConfigKey), norm.NFC.String(claim.AccessDomain)}
			group := groups[key]
			group.instances = append(group.instances, i)
			group.exclusive = group.exclusive || claim.Share == driver.ShareExclusive
			groups[key] = group
		}
	}
	conflicts := make([]bool, len(planned))
	for _, group := range groups {
		if group.exclusive && len(group.instances) > 1 {
			for _, i := range group.instances {
				conflicts[i] = true
			}
		}
	}
	return conflicts
}

func configuredFieldbusInstances(cfg fieldbusConfig, declared ...fieldbusDeclaration) ([]gatewayHostInstance, []runtimecontrol.DriverID) {
	v104 := cfg.v104
	families := [...]struct {
		enabled  bool
		active   bool
		iface    string
		instance func() (gatewayHostInstance, error)
	}{
		fieldbusV104: {v104.Enabled, v104.Interface != "" || v104.StaleAfter != 0, v104.Interface, func() (gatewayHostInstance, error) {
			return fieldbusHostInstance(v104.Interface, fieldbus.Options{Profile: fieldbus.ProfileV104, CacheAge: v104.StaleAfter})
		}},
		fieldbusPCS: {cfg.pcs.Enabled, cfg.pcs != (projectDriverConfig{}), cfg.pcs.Interface, func() (gatewayHostInstance, error) {
			return projectHostInstance(cfg.pcs, fieldbus.ProfilePCS)
		}},
		fieldbusLINK: {cfg.link.Enabled, cfg.link != (projectDriverConfig{}), cfg.link.Interface, func() (gatewayHostInstance, error) {
			return projectHostInstance(cfg.link, fieldbus.ProfileLINK)
		}},
	}
	useCount := make(map[string]int, len(families)+len(declared))
	for _, family := range families {
		if family.enabled {
			useCount[family.iface]++
		}
	}
	for _, entry := range declared {
		useCount[entry.iface]++
	}
	var instances []gatewayHostInstance
	var refused []runtimecontrol.DriverID
	profiles := make(map[string]bool, len(families)+len(declared))
	for i, family := range families {
		if !family.enabled {
			if family.active {
				refused = append(refused, fieldbusStatusIDs[i])
			}
			continue
		}
		instance, err := family.instance()
		if err != nil || useCount[family.iface] > 1 {
			refused = append(refused, fieldbusStatusIDs[i])
			continue
		}
		instance.statusID = fieldbusStatusIDs[i]
		instances = append(instances, instance)
		profiles[instance.Instance] = true
	}
	declaredRefusals := make([]runtimecontrol.DriverID, len(declared))
	for i, entry := range declared {
		profile := declaredFieldbusProfile(entry.options)
		id := declaredFieldbusStatusID(profile, i+1)
		if useCount[entry.iface] > 1 || profiles[profile] {
			declaredRefusals[i] = id
			continue
		}
		instance, err := fieldbusHostInstanceRaw(entry.iface, profile, entry.options)
		if err != nil {
			declaredRefusals[i] = id
			continue
		}
		instance.statusID = id
		instances = append(instances, instance)
		profiles[profile] = true
	}
	listed := make(map[runtimecontrol.DriverID]bool, len(instances))
	for _, instance := range instances {
		listed[instance.statusID] = true
	}
	for i, id := range declaredRefusals {
		if id == "" {
			continue
		}
		if listed[id] {
			id = declaredFieldbusStatusID("", i+1)
		}
		refused = append(refused, id)
	}
	return instances, refused
}

func declaredFieldbusProfile(options json.RawMessage) string {
	var identity struct {
		Profile string `json:"profile"`
	}
	if json.Unmarshal(options, &identity) != nil {
		return ""
	}
	return identity.Profile
}

var fieldbusProfileToken = regexp.MustCompile(`^[a-z0-9]+(?:[.-][a-z0-9]+)*$`)

func declaredFieldbusStatusID(profile string, position int) runtimecontrol.DriverID {
	if profile == "" {
		return runtimecontrol.DriverID(fmt.Sprintf("fieldbus.entry.%d", position))
	}
	id := "fieldbus.profile." + profile
	if len(id) <= 128 && fieldbusProfileToken.MatchString(profile) {
		return runtimecontrol.DriverID(id)
	}
	return runtimecontrol.DriverID(fmt.Sprintf("fieldbus.invalid.%x", sha256.Sum256([]byte(profile))))
}

func fieldbusHostInstance(iface string, options fieldbus.Options) (gatewayHostInstance, error) {
	raw, err := json.Marshal(options)
	if err != nil {
		return gatewayHostInstance{}, err
	}
	return fieldbusHostInstanceRaw(iface, string(options.Profile), raw)
}

func fieldbusHostInstanceRaw(iface, profile string, options json.RawMessage) (gatewayHostInstance, error) {
	transport, err := json.Marshal(fieldbus.TransportConfig{Interface: iface})
	if err != nil {
		return gatewayHostInstance{}, err
	}
	parsed, err := fieldbus.ParseConfig(transport, options)
	if err != nil {
		return gatewayHostInstance{}, err
	}
	if err := parsed.RequireResolvedSelections(); err != nil {
		return gatewayHostInstance{}, err
	}
	if profile == "" {
		return gatewayHostInstance{}, errors.New("fieldbus options require a profile")
	}
	return gatewayHostInstance{
		Kind: string(fieldbus.Kind), Instance: profile, Enabled: true,
		Transport: transport, Options: options,
	}, nil
}

func projectHostInstance(cfg projectDriverConfig, profile fieldbus.Profile) (gatewayHostInstance, error) {
	flavor, err := cfg.selectionFlavor()
	if err != nil {
		return gatewayHostInstance{}, err
	}
	contexts, err := parseProjectContexts(cfg.Context)
	if err != nil {
		return gatewayHostInstance{}, err
	}

	options := fieldbus.Options{Profile: profile, CacheAge: cfg.StaleAfter}
	if profile == fieldbus.ProfileLINK {
		if cfg.NativeContract != "" || cfg.Scope != "local" {
			return gatewayHostInstance{}, errors.New("LINK requires local scope and per-source contract")
		}
		options.Sources, err = fieldbus.ParseLINKSourceSelectors(cfg.SourceSelectors, cfg.ProjectCode, cfg.Release)
		if err != nil {
			return gatewayHostInstance{}, err
		}
		if len(options.Sources) != len(contexts) {
			return gatewayHostInstance{}, errors.New("one explicit context per selection required")
		}
		for i := range options.Sources {
			entry, route := &options.Sources[i], contexts[i]
			if route.Source != entry.Source {
				return gatewayHostInstance{}, fmt.Errorf("context[%d].source must match ordered selection", i)
			}
			if route.Destination != 244 && route.Destination != 245 {
				return gatewayHostInstance{}, errors.New("invalid LINK context")
			}
			entry.PCSFlavor, entry.Direction = flavor, "module-to-coordinator"
			entry.Scope, entry.Bank = cfg.Scope, cfg.Bank
			entry.Endpoint, entry.Group, entry.Slot, entry.Epoch = route.Endpoint, route.Group, route.Slot, route.Epoch
			entry.RouteSet, entry.Destination = true, route.Destination
		}
	} else {
		if cfg.SourceSelectors != "" {
			return gatewayHostInstance{}, errors.New("PCS cannot contain LINK source selectors")
		}
		route := contexts[0]
		options.PCS = &fieldbus.PCSSelection{
			Flavor: flavor, ProjectCode: cfg.ProjectCode, Release: cfg.Release, Choice: cfg.NativeContract,
			Direction: "bms-to-pcs", Scope: cfg.Scope, Bank: cfg.Bank,
			Endpoint: route.Endpoint, Group: route.Group, Slot: route.Slot, Epoch: route.Epoch,
			RouteSet: true, Source: route.Source, Destination: route.Destination,
		}
	}
	assertions := make([]associationAssertions, len(contexts))
	for i, route := range contexts {
		assertions[i] = route.associationAssertions
	}
	options.Context, err = json.Marshal(assertions)
	if err != nil {
		return gatewayHostInstance{}, err
	}
	return fieldbusHostInstance(cfg.Interface, options)
}

func (c projectDriverConfig) selectionFlavor() (string, error) {
	flavor := ""
	switch c.NativeProfile {
	case "standard":
		flavor = "pcs-standard"
	case "extended19":
		flavor = "pcs-extended19"
	case "parallel":
		flavor = "pcs-parallel"
	default:
		return "", errors.New("explicit native-profile standard, extended19 or parallel required")
	}
	if (flavor == "pcs-parallel" && c.Bank != "parallel") || (flavor != "pcs-parallel" && c.Bank != "ordinary") {
		return "", errors.New("explicit matching bank required")
	}
	return flavor, nil
}

type heatingRuntimeState struct{ manager *runtimestate.Manager }

func (state heatingRuntimeState) State() []heating.KnownBusMember {
	current := knownRuntimeMembers(state.manager)
	members := make([]heating.KnownBusMember, 0, len(current))
	for _, member := range current {
		var identity *heating.KnownBusMemberIdentity
		if member.Identity != nil {
			identity = &heating.KnownBusMemberIdentity{
				Manufacturer: member.Identity.Manufacturer, DeviceID: member.Identity.DeviceID, SN: member.Identity.SN,
			}
		}
		members = append(members, heating.KnownBusMember{
			Addr: member.Addr, CompanionAddr: member.CompanionAddr, Identity: identity,
			LastSeenAt: member.LastSeenAt, LastSource: string(member.LastSource), Confidence: string(member.Confidence),
		})
	}
	return members
}

func (state heatingRuntimeState) UpsertKnownBusMember(member heating.KnownBusMember) {
	var identity *runtimestate.Identity
	if member.Identity != nil {
		identity = &runtimestate.Identity{
			Manufacturer: member.Identity.Manufacturer, DeviceID: member.Identity.DeviceID, SN: member.Identity.SN,
		}
	}
	state.manager.UpsertKnownBusMember(runtimestate.KnownBusMember{
		Addr: member.Addr, CompanionAddr: member.CompanionAddr, Identity: identity,
		LastSeenAt: member.LastSeenAt, LastSource: runtimestate.LastSource(member.LastSource),
		Confidence: runtimestate.Confidence(member.Confidence),
	})
}

func (state heatingRuntimeState) RefreshKnownBusMemberPresence(addr byte, at time.Time, source string) {
	state.manager.RefreshKnownBusMemberPresence(addr, at, runtimestate.LastSource(source))
}

func (state heatingRuntimeState) EvictKnownBusMember(addr byte) {
	state.manager.EvictKnownBusMember(addr)
}

func (state heatingRuntimeState) UpdateSelf(self heating.RuntimeBusSelf) {
	state.manager.UpdateSelf(runtimestate.Self{
		LastAdmittedSource: self.LastAdmittedSource, LastAdmittedAt: self.LastAdmittedAt,
		SelectionMethod: runtimestate.SelectionMethod(self.SelectionMethod), CompanionTarget: self.CompanionTarget,
	})
}

func bindHeatingRuntimeState(factory *heating.Factory, key driver.InstanceKey, manager *runtimestate.Manager) error {
	return factory.AttachRuntimeState(key, heatingRuntimeState{manager})
}

type explorerReader struct{ factory *heating.Factory }

func ownedExplorerReads() portal.ExplorerReads {
	return explorerReader{factory: heatingFactory()}
}

func explorerResult(data []byte, err error) ([]byte, error) {
	if heating.ExplorerSourceUnavailable(err) {
		return nil, fmt.Errorf("%w: %v", portal.ErrExplorerSourceUnavailable, err)
	}
	if errors.Is(err, heating.ErrExplorerEmptyResponse) {
		return nil, errors.New("empty response")
	}
	return data, err
}

func (r explorerReader) Group(ctx context.Context, source, target, opcode, group byte) ([]byte, error) {
	return explorerResult(r.factory.ExplorerB524GroupDescriptor(heatingInstanceKey, ctx, source, target, opcode, group))
}

func (r explorerReader) Instance(ctx context.Context, source, target, opcode, group, instance byte) ([]byte, error) {
	return explorerResult(r.factory.ExplorerB524Instance(heatingInstanceKey, ctx, source, target, opcode, group, instance))
}

func (r explorerReader) Register(ctx context.Context, source, target, opcode, group, instance byte, addr uint16) ([]byte, error) {
	return explorerResult(r.factory.ExplorerB524Register(heatingInstanceKey, ctx, source, target, opcode, group, instance, addr))
}

func (r explorerReader) SettingsRegister(ctx context.Context, source, target, opcode byte, addr uint16) ([]byte, error) {
	return explorerResult(r.factory.ExplorerB509Register(heatingInstanceKey, ctx, source, target, opcode, addr))
}

func (r explorerReader) Identification(ctx context.Context, source, target, chunk byte) ([]byte, error) {
	return explorerResult(r.factory.ExplorerIdentificationChunk(heatingInstanceKey, ctx, source, target, chunk))
}
