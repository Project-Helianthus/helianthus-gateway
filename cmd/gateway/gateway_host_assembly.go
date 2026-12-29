package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/Project-Helianthus/helianthus-gateway/internal/drivermanager"
	"github.com/Project-Helianthus/helianthus-gateway/internal/portalconfig"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimecontrol"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/host"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

// gatewayRuntimeStateFile is the runtime-state file used when RuntimeStatePath
// is empty. The host receives the directory of that file.
const gatewayRuntimeStateFile = "/data/runtime_state.json"

// gatewayHostInstance is one configured driver option as host enablement.
// Kind is the driver id, Instance is the configured key, and Enabled is the
// option's eligibility before a portal record narrows it.
type gatewayHostInstance struct {
	Kind      string
	Instance  string
	Enabled   bool
	Transport json.RawMessage
	Options   json.RawMessage
	statusID  runtimecontrol.DriverID
	withheld  bool
	// asset is the configured asset of an option block. The host publishes the
	// instance under it.
	asset string
	// portalLens selects the lens for the configured instance's summary.
	portalLens string
	// addressUnset marks an instance that is not enabled because no adapter
	// address is set.
	addressUnset bool
}

// gatewayHost is the process's SemReg host.
// An enabled option with no factory is reported unmatched and is not started.
type gatewayHost struct {
	site         *host.Site
	stateDir     string
	declarations *declaredInstanceSnapshots
	// recovered names the host-owned sources whose records the closed host would
	// recover. It starts no instance.
	recovered func(context.Context) ([]host.HostPublicationGrant, error)
	// configured holds the instances in the order of the configuration.
	configured   []life.Ref
	portalLenses map[life.Ref]string
	// driverHomes names the one driver instance that publishes in a home. A home
	// that several instances share is not in it.
	driverHomes map[semreg.AssetID]life.Ref
}

// transportMetricsSource is a driver factory that renders the transport event
// counts of its running instances in the metrics text format.
type transportMetricsSource interface{ TransportMetrics() string }

// startupRequirementSource is a driver factory that states the time one start
// attempt of a configured instance needs, given an allowance for publication and
// cleanup.
type startupRequirementSource interface {
	StartupRequirement(driver.Config, time.Duration) (time.Duration, error)
}

type declaredInstanceSnapshots struct {
	refs     map[runtimecontrol.DriverID]life.Ref
	assets   instanceAssets
	withheld map[life.Ref]bool
	// addressUnset names the instances without an adapter address.
	addressUnset map[life.Ref]bool
	snapshot     func(life.Ref) (life.Status, error)
	watch        func() (life.Catalog, <-chan struct{})
	setDesired   func(context.Context, life.Ref, life.Method, life.DesiredRevision) (life.DesiredView, error)
	unmatched    []string
	primary      *driverInstanceView
	// transports are the factories that count native transport events.
	transports []transportMetricsSource
}

// transportMetrics is the driver's own text, unchanged.
func (d *declaredInstanceSnapshots) transportMetrics() string {
	if d == nil {
		return ""
	}
	var text strings.Builder
	for _, source := range d.transports {
		text.WriteString(source.TransportMetrics())
	}
	return text.String()
}

func (opened *gatewayHost) bindPrimaryInstanceView(id, hostID runtimecontrol.DriverID, service *runtimecontrol.Service) *driverInstanceView {
	view := &driverInstanceView{id: id, service: service}
	if opened != nil && opened.declarations != nil {
		declarations := opened.declarations
		view.instances = declarations
		if ref, ok := declarations.refs[hostID]; ok {
			view.declarations, view.ref = declarations, ref
			declarations.primary = view
		}
	}
	return view
}

func (d *declaredInstanceSnapshots) status(id runtimecontrol.DriverID, ref life.Ref, revision runtimecontrol.CatalogRevision) runtimecontrol.DriverStatus {
	status, err := d.snapshot(ref)
	return d.projectStatus(id, ref, status, err == nil, revision)
}

func (d *declaredInstanceSnapshots) projectStatus(id runtimecontrol.DriverID, ref life.Ref, status life.Status, found bool, revision runtimecontrol.CatalogRevision) runtimecontrol.DriverStatus {
	out := runtimecontrol.DriverStatus{DriverID: id, Revision: revision}
	if !found {
		out.Enabled = true
		out.DesiredState = runtimecontrol.DesiredRunning
		out.ObservedState = drivermanager.ObservedFailed
		out.Reason = drivermanager.ReasonInternalError
		if slices.Contains(d.unmatched, ref.String()) {
			out.Reason = drivermanager.ReasonConfigInvalid
		}
		return out
	}
	out.Enabled = status.Enabled
	out.DesiredState = runtimecontrol.DesiredState(status.DesiredState)
	out.DesiredRevision = runtimecontrol.DesiredRevision(status.DesiredRevision)
	out.ObservedState = drivermanager.ObservedState(status.ObservedState)
	out.Reason = drivermanager.ReasonCode(status.Reason)
	out.SafetyQuarantined = status.SafetyQuarantined
	out.NextAttempt = status.NextAttempt
	out.NextAttemptUTC = status.NextAttemptUTC
	out.LastFailureClass = drivermanager.FailureClass(status.LastFailureClass)
	out.LastFailureCause = status.LastFailureCause
	if d.withheld[ref] {
		out.ObservedState = drivermanager.ObservedFailed
		out.Reason = drivermanager.ReasonConfigInvalid
	}
	// An instance without an address was never started, whatever else holds.
	if d.addressUnset[ref] {
		out.ObservedState = drivermanager.ObservedDisabled
		out.Reason = reasonAddressNotSet
	}
	return out
}

func gatewayRuntimeStateDir(path string) string {
	if path == "" {
		path = gatewayRuntimeStateFile
	}
	return filepath.Dir(path)
}

func hostInstancesFromDescriptors(descriptors []runtimecontrol.Descriptor) []gatewayHostInstance {
	instances := make([]gatewayHostInstance, 0, len(descriptors))
	for _, descriptor := range descriptors {
		instances = append(instances, gatewayHostInstance{
			Kind:     string(descriptor.DriverID),
			Instance: "primary",
			Enabled:  descriptor.Disposition == runtimecontrol.DispositionEnabled,
		})
	}
	return instances
}

// gatewayStartupBudget is the time one start may take. A driver reads its device
// once inside the start, at the request rhythm that device needs, and the
// slowest supported rhythm takes about five minutes for each unit behind one
// endpoint. The host default of 30 seconds ends such a start as failed.
var gatewayStartupBudget = 30 * time.Minute

// hostRetainedObservations is the largest retained reservation the semantic
// kernel contract admits for one asset, so the gateway adds no limit of its own.
const hostRetainedObservations = 4096

func gatewayHostConfig(statePath string, instances []gatewayHostInstance) host.Config {
	cfg := host.Config{StateDir: gatewayRuntimeStateDir(statePath), RetainedObservationCapacity: hostRetainedObservations, StartupBudget: gatewayStartupBudget}
	for _, instance := range instances {
		key := instance.Instance
		if key == "" {
			key = "primary"
		}
		cfg.Instances = append(cfg.Instances, host.InstanceConfig{
			Kind:      driver.DriverKind(instance.Kind),
			Instance:  driver.InstanceKey(key),
			Enabled:   instance.Enabled,
			Transport: append(json.RawMessage(nil), instance.Transport...),
			Options:   append(json.RawMessage(nil), instance.Options...),
			AssetID:   semreg.AssetID(instance.asset),
		})
	}
	return cfg
}

// applyStartupRequirements raises the host's startup budget to the longest
// requirement a factory states for an enabled instance. Without a requirement
// the host keeps its default. A configuration its factory rejects is left to
// that factory's plan, which refuses the instance.
func applyStartupRequirements(cfg *host.Config, factories []driver.Factory) {
	for _, instance := range cfg.Instances {
		if !instance.Enabled {
			continue
		}
		for _, factory := range factories {
			source, ok := factory.(startupRequirementSource)
			if !ok || !slices.Contains(factory.Descriptor().Kinds, instance.Kind) {
				continue
			}
			required, err := source.StartupRequirement(driver.Config{
				Instance: string(instance.Instance), Enabled: true,
				Transport: append(json.RawMessage(nil), instance.Transport...),
				Options:   append(json.RawMessage(nil), instance.Options...),
			}, life.DefaultOperationBudget)
			if err == nil {
				cfg.StartupBudget = max(cfg.StartupBudget, required)
			}
		}
	}
}

// gatewayTrustedHost holds the host-local declarations read when the Portal
// configuration root opens. The Portal runtime clears them on close.
var gatewayTrustedHost struct {
	mu                sync.Mutex
	statements        []runtime.OperatorIdentityStatement
	observationGrants []runtime.ObservationGrant
	grantError        error
	homeGrants        []operatorHomeGrant
	homeGrantError    error
}

func bindGatewayTrustedHost(root string) {
	statements := loadGatewayTrustedJoins(root)
	grants, err := portalconfig.LoadTrustedObservationGrants(root)
	homes, homesErr := loadOperatorHomeGrants(root)
	gatewayTrustedHost.mu.Lock()
	defer gatewayTrustedHost.mu.Unlock()
	gatewayTrustedHost.statements = statements
	gatewayTrustedHost.observationGrants = gatewayObservationGrants(grants)
	gatewayTrustedHost.grantError = err
	gatewayTrustedHost.homeGrants, gatewayTrustedHost.homeGrantError = homes, homesErr
}

// operatorHomeGrantsFile, in the Portal configuration root, names the driver
// homes in which the installation lets the configuration provider publish. Only
// the local installation operator supplies it. Without it no driver home is
// granted.
const operatorHomeGrantsFile = "publication_grants.json"

// operatorHomeGrant opens the home of one configured driver instance to the
// configured relations.
type operatorHomeGrant struct {
	owner life.Ref
	home  semreg.AssetID
}

func loadOperatorHomeGrants(root string) ([]operatorHomeGrant, error) {
	if root == "" {
		return nil, nil
	}
	file, err := os.OpenFile(filepath.Join(root, operatorHomeGrantsFile), os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("%s cannot be opened", operatorHomeGrantsFile)
	}
	defer func() { _ = file.Close() }()
	if info, err := file.Stat(); err != nil || !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%s is not a regular file", operatorHomeGrantsFile)
	}
	data, err := io.ReadAll(io.LimitReader(file, portalconfig.MaxBytes+1))
	if err != nil || len(data) > portalconfig.MaxBytes {
		return nil, fmt.Errorf("%s cannot be read", operatorHomeGrantsFile)
	}
	grants, err := decodeOperatorHomeGrants(data)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", operatorHomeGrantsFile, err)
	}
	return grants, nil
}

// decodeOperatorHomeGrants reads an array of objects that hold exactly the
// strings driver, instance and home, each once.
func decodeOperatorHomeGrants(data []byte) ([]operatorHomeGrant, error) {
	invalid := errors.New("not an array of driver, instance and home")
	if !utf8.Valid(data) {
		return nil, invalid
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	next := func(want json.Token) bool {
		token, err := decoder.Token()
		return err == nil && token == want
	}
	if !next(json.Delim('[')) {
		return nil, invalid
	}
	var grants []operatorHomeGrant
	for decoder.More() {
		if !next(json.Delim('{')) {
			return nil, invalid
		}
		fields := map[string]string{}
		for decoder.More() {
			name, nameErr := decoder.Token()
			value, valueErr := decoder.Token()
			key, _ := name.(string)
			text, ok := value.(string)
			if _, repeated := fields[key]; nameErr != nil || valueErr != nil || !ok || text == "" || repeated ||
				!slices.Contains([]string{"driver", "instance", "home"}, key) {
				return nil, invalid
			}
			fields[key] = text
		}
		if !next(json.Delim('}')) || len(fields) != 3 {
			return nil, invalid
		}
		grants = append(grants, operatorHomeGrant{
			owner: life.Ref{Driver: driver.DriverKind(fields["driver"]), Instance: driver.InstanceKey(fields["instance"])},
			home:  semreg.AssetID(fields["home"]),
		})
	}
	if !next(json.Delim(']')) {
		return nil, invalid
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return nil, invalid
	}
	return grants, nil
}

// instanceHomes names the configured instances that publish in each home.
func instanceHomes(instances []gatewayHostInstance) map[semreg.AssetID][]life.Ref {
	assets, homes := configuredInstanceAssets(instances), map[semreg.AssetID][]life.Ref{}
	for _, instance := range instances {
		ref := hostInstanceRef(instance)
		if home := assets.of(ref); !slices.Contains(homes[home], ref) {
			homes[home] = append(homes[home], ref)
		}
	}
	return homes
}

// trustedOperatorHomes returns the driver homes that the installation granted to
// the configuration provider. Each grant has to name a configured instance and
// the home which that instance alone publishes in.
func trustedOperatorHomes(homes map[semreg.AssetID][]life.Ref) ([]semreg.AssetID, error) {
	gatewayTrustedHost.mu.Lock()
	defer gatewayTrustedHost.mu.Unlock()
	if gatewayTrustedHost.homeGrantError != nil {
		return nil, gatewayTrustedHost.homeGrantError
	}
	var trusted []semreg.AssetID
	for _, grant := range gatewayTrustedHost.homeGrants {
		if grant.home == installationHome || !slices.Equal(homes[grant.home], []life.Ref{grant.owner}) || slices.Contains(trusted, grant.home) {
			return nil, fmt.Errorf("%s: %s is not the only publisher of %s, or the home is named twice", operatorHomeGrantsFile, grant.owner, grant.home)
		}
		trusted = append(trusted, grant.home)
	}
	return trusted, nil
}

func loadGatewayTrustedJoins(root string) []runtime.OperatorIdentityStatement {
	joins, err := portalconfig.LoadTrustedCertifiedJoins(root)
	var statements []runtime.OperatorIdentityStatement
	if err == nil {
		statements, err = gatewayOperatorStatements(joins)
	}
	if err != nil {
		log.Printf("portal configuration: trusted certified joins did not load (%s); none handed to the host", portalconfig.SafeOperatorRecordError(err).Code)
		return nil
	}
	return statements
}

func clearGatewayTrustedHost() {
	gatewayTrustedHost.mu.Lock()
	gatewayTrustedHost.statements = nil
	gatewayTrustedHost.observationGrants = nil
	gatewayTrustedHost.grantError = nil
	gatewayTrustedHost.homeGrants, gatewayTrustedHost.homeGrantError = nil, nil
	gatewayTrustedHost.mu.Unlock()
}

func gatewayTrustedHostConfig(cfg *host.Config) error {
	gatewayTrustedHost.mu.Lock()
	defer gatewayTrustedHost.mu.Unlock()
	if gatewayTrustedHost.grantError != nil {
		return gatewayTrustedHost.grantError
	}
	cfg.OperatorIdentityStatements = append([]runtime.OperatorIdentityStatement(nil), gatewayTrustedHost.statements...)
	cfg.ObservationGrants = append([]runtime.ObservationGrant(nil), gatewayTrustedHost.observationGrants...)
	return nil
}

func gatewayObservationGrants(grants []portalconfig.ObservationGrant) []runtime.ObservationGrant {
	if len(grants) == 0 {
		return nil
	}
	out := make([]runtime.ObservationGrant, len(grants))
	for index, grant := range grants {
		out[index] = runtime.ObservationGrant{
			Owner: life.Ref(grant.Owner), Observer: life.Ref(grant.Observer), Resource: grant.Resource,
			Keys: grant.Keys, Priority: grant.Priority, Freshness: grant.Freshness,
		}
	}
	return out
}

func gatewayOperatorStatements(joins []portalconfig.TrustedCertifiedJoin) ([]runtime.OperatorIdentityStatement, error) {
	if len(joins) == 0 {
		return nil, nil
	}
	out := make([]runtime.OperatorIdentityStatement, 0, len(joins))
	for _, item := range joins {
		statement := runtime.OperatorIdentityStatement{
			Action: runtime.OperatorAction(item.Join.Action),
			Join: driver.CertifiedJoin{
				A:        driver.NodeRef{Bridge: driver.BridgeID(item.Join.A.Bridge), ID: semreg.ResourceID(item.Join.A.ID)},
				B:        driver.NodeRef{Bridge: driver.BridgeID(item.Join.B.Bridge), ID: semreg.ResourceID(item.Join.B.ID)},
				Survivor: driver.NodeRef{Bridge: driver.BridgeID(item.Join.Survivor.Bridge), ID: semreg.ResourceID(item.Join.Survivor.ID)},
				Statement: driver.StatementRef{
					Revision: semreg.Uint64(item.Join.Revision),
					Evidence: item.Evidence,
				},
			},
		}
		if item.Join.Action == portalconfig.CertifiedJoinRevoke {
			statement.TargetRevision = semreg.Uint64(item.Join.TargetRevision)
		}
		if err := statement.Validate(); err != nil {
			return nil, err
		}
		out = append(out, statement)
	}
	return out, nil
}

func openGatewayHost(ctx context.Context, statePath string, instances []gatewayHostInstance, factories ...driver.Factory) (*gatewayHost, error) {
	return openGatewayHostWithRestore(ctx, statePath, instances, nil, nil, factories...)
}

// hostPublicationGrants gives the heating source and its subject source the home
// of the heating instance, and the configuration provider the homes the hub has
// admitted it to and the driver homes the installation granted it. Every other
// source and home stays refused.
func hostPublicationGrants(heating semreg.SourceID, instances []gatewayHostInstance, operatorHomes []semreg.AssetID) []host.HostPublicationGrant {
	var grants []host.HostPublicationGrant
	if heating != "" && slices.ContainsFunc(instances, func(instance gatewayHostInstance) bool { return hostInstanceRef(instance) == heatingRef }) {
		home := configuredInstanceAssets(instances).of(heatingRef)
		grants = append(grants, host.HostPublicationGrant{Source: heating, Assets: []semreg.AssetID{home}})
	}
	if len(operatorHomes) != 0 {
		grants = append(grants, host.HostPublicationGrant{Source: operatorRecordSource, Assets: operatorHomes})
	}
	return grants
}

// hostPublicationNote, in the runtime-state directory, names the sources and
// homes whose records the host can still hold. A process that ended without a
// withdrawal leaves them there, and the next start can have another source or
// home. The host withdraws a record only under a grant for its own source and
// home.
const hostPublicationNote = "host-publication.json"

// readHostPublicationNote returns an error for a missing note too, because the
// host can hold records without it.
func readHostPublicationNote(stateDir string) ([]host.HostPublicationGrant, error) {
	data, err := os.ReadFile(filepath.Join(stateDir, hostPublicationNote))
	if err != nil {
		return nil, err
	}
	var held []host.HostPublicationGrant
	if err := json.Unmarshal(data, &held); err != nil {
		return nil, fmt.Errorf("%s: %w", hostPublicationNote, err)
	}
	// The host does not open with an invalid grant.
	named := map[semreg.SourceID]bool{}
	for _, grant := range held {
		homes := slices.Clone(grant.Assets)
		slices.Sort(homes)
		if named[grant.Source] || !hostOwnedSource(grant.Source) || len(homes) == 0 || len(slices.Compact(homes)) != len(grant.Assets) ||
			slices.ContainsFunc(grant.Assets, func(home semreg.AssetID) bool { return home.Validate() != nil || home == installationHome }) {
			return nil, fmt.Errorf("%s: the entry of source %q is not a publication grant", hostPublicationNote, grant.Source)
		}
		named[grant.Source] = true
	}
	return held, nil
}

// hostOwnedSource reports whether the host lets the gateway publish under the
// source. The others are the host's own: the installation and the instances with
// their observations.
func hostOwnedSource(source semreg.SourceID) bool {
	return source.Validate() == nil && source != "source:installation" &&
		!strings.HasPrefix(string(source), "source:instance:") && !strings.HasPrefix(string(source), "source:observation:")
}

// hostJournalRestoresNothing reports that no record can come back from the host's
// journal: there is none yet, or the host refuses to start from its content.
func hostJournalRestoresNothing(stateDir string) bool {
	store, err := life.OpenFileStore(filepath.Join(stateDir, "lifecycle"))
	if err != nil {
		return errors.Is(err, os.ErrNotExist)
	}
	defer store.Release()
	defer store.Close()
	load, _ := store.ControlLoad()
	return load == life.ControlLoadMissing || load == life.ControlLoadCorrupt || load == life.ControlLoadUnsupported
}

// recoveredHostPublications reads from the host's own recovery which host-owned
// sources are current, and in which homes. The host calls its restore hook after
// it recovered its records and before it starts an instance. The context ends
// there, so this start opens nothing.
func recoveredHostPublications(ctx context.Context, cfg host.Config, factories []driver.Factory) ([]host.HostPublicationGrant, error) {
	startCtx, stop := context.WithCancel(ctx)
	defer stop()
	var site *host.Site
	var held []host.HostPublicationGrant
	readErr := errors.New("the host did not recover its records")
	cfg.RestoreBeforeStart = func(ctx context.Context) ([]life.Ref, error) {
		defer stop()
		filter := driver.Filter{}
		cut, err := site.Tree().SemanticInput(filter).Capture(ctx, filter)
		if readErr = err; err != nil {
			return nil, err
		}
		for _, snapshot := range cut.Snapshots {
			for _, source := range snapshot.Sources {
				if snapshot.AssetID != installationHome && source.State == semreg.SourceCurrent && hostOwnedSource(source.SourceID) {
					held = withEarlierGrants(held, []host.HostPublicationGrant{{Source: source.SourceID, Assets: []semreg.AssetID{snapshot.AssetID}}})
				}
			}
		}
		return nil, nil
	}
	site, err := host.Open(ctx, cfg, factories...)
	if err != nil {
		return nil, err
	}
	startErr := site.Start(startCtx)
	if err := site.Close(ctx); err != nil {
		return nil, err
	}
	if readErr != nil {
		return nil, errors.Join(readErr, startErr)
	}
	return held, nil
}

func writeHostPublicationNote(stateDir string, held []host.HostPublicationGrant) error {
	data, err := json.Marshal(held)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(stateDir, 0o700); err != nil {
		return err
	}
	file, err := os.CreateTemp(stateDir, hostPublicationNote+".*")
	if err != nil {
		return err
	}
	_, err = file.Write(data)
	if err = errors.Join(err, file.Sync(), file.Close()); err == nil {
		err = os.Rename(file.Name(), filepath.Join(stateDir, hostPublicationNote))
	}
	if err != nil {
		_ = os.Remove(file.Name())
		return err
	}
	return syncHeatingNoteDir(stateDir)
}

// openNotedGatewayHost opens the host with the grants of this start and those of
// the note. The opened host holds the lock of the state directory, or it cannot
// start. Another process can have changed the note before the lock was taken, so
// the note is read again afterwards and a changed one opens the host again. A note
// that is missing or cannot be read names nothing, so the host's own recovery names
// the sources and homes instead. When that fails too, no host opens, because it
// could serve a record that nothing can withdraw. A missing note needs no recovery
// when the host's journal restores nothing, as at the first start. It returns what
// the grants cover beside those of this start, and leaves the note as it is.
func openNotedGatewayHost(ctx context.Context, stateDir string, granted []host.HostPublicationGrant, open func([]host.HostPublicationGrant) (*gatewayHost, error)) (*gatewayHost, []host.HostPublicationGrant, error) {
	noted, err := readHostPublicationNote(stateDir)
	nothing := errors.Is(err, os.ErrNotExist) && hostJournalRestoresNothing(stateDir)
	if !nothing {
		logHostPublication(err)
	}
	recovered := false
	for {
		opened, err := open(withEarlierGrants(granted, noted))
		if err != nil || opened == nil {
			return opened, noted, err
		}
		now, noteErr := readHostPublicationNote(stateDir)
		if noteErr != nil && (recovered || nothing && errors.Is(noteErr, os.ErrNotExist)) || noteErr == nil && reflect.DeepEqual(now, noted) {
			return opened, noted, nil
		}
		if err := opened.Close(ctx); err != nil {
			return nil, noted, err
		}
		if recovered = noteErr != nil; recovered {
			if now, err = opened.recovered(ctx); err != nil {
				return nil, noted, fmt.Errorf("semreg host: the sources to withdraw are unknown: %w", errors.Join(noteErr, err))
			}
		}
		noted = now
	}
}

// grantedHomes are the homes that the grants give to one source.
func grantedHomes(grants []host.HostPublicationGrant, source semreg.SourceID) []semreg.AssetID {
	for _, grant := range grants {
		if grant.Source == source {
			return grant.Assets
		}
	}
	return nil
}

// notedGrants keeps the sources and homes that the stored note already names.
func notedGrants(grants, noted []host.HostPublicationGrant) []host.HostPublicationGrant {
	var out []host.HostPublicationGrant
	for _, grant := range grants {
		held := grantedHomes(noted, grant.Source)
		homes := slices.DeleteFunc(slices.Clone(grant.Assets), func(home semreg.AssetID) bool { return !slices.Contains(held, home) })
		if len(homes) != 0 {
			out = append(out, host.HostPublicationGrant{Source: grant.Source, Assets: homes})
		}
	}
	return out
}

// withEarlierGrants adds the noted sources and homes to the grants of this
// start, so that their records can be withdrawn.
func withEarlierGrants(now, noted []host.HostPublicationGrant) []host.HostPublicationGrant {
	out := slices.Clone(now)
	for _, held := range noted {
		at := slices.IndexFunc(out, func(grant host.HostPublicationGrant) bool { return grant.Source == held.Source })
		if at < 0 {
			out = append(out, held)
			continue
		}
		homes := slices.Clone(out[at].Assets)
		for _, home := range held.Assets {
			if !slices.Contains(homes, home) {
				homes = append(homes, home)
			}
		}
		out[at].Assets = homes
	}
	return out
}

func openGatewayHostWithRestore(ctx context.Context, statePath string, instances []gatewayHostInstance, grants []host.HostPublicationGrant, restore func(context.Context) ([]life.Ref, error), factories ...driver.Factory) (*gatewayHost, error) {
	cfg := gatewayHostConfig(statePath, instances)
	cfg.RestoreBeforeStart = restore
	cfg.HostPublicationGrants = grants
	applyStartupRequirements(&cfg, factories)
	if err := gatewayTrustedHostConfig(&cfg); err != nil {
		return nil, err
	}
	site, err := host.Open(ctx, cfg, factories...)
	if err != nil {
		return nil, err
	}
	opened := &gatewayHost{
		site:         site,
		stateDir:     cfg.StateDir,
		portalLenses: make(map[life.Ref]string),
		driverHomes:  soleDriverHomes(instances, site.Runtime().Plan().Instances),
		recovered: func(ctx context.Context) ([]host.HostPublicationGrant, error) {
			return recoveredHostPublications(ctx, cfg, factories)
		},
	}
	refs := make(map[runtimecontrol.DriverID]life.Ref)
	withheld := make(map[life.Ref]bool)
	addressUnset := make(map[life.Ref]bool)
	for _, instance := range instances {
		ref := hostInstanceRef(instance)
		opened.configured = append(opened.configured, ref)
		if instance.portalLens != "" {
			opened.portalLenses[ref] = instance.portalLens
		}
		if instance.statusID != "" {
			refs[instance.statusID] = ref
			if instance.withheld {
				withheld[ref] = true
			}
			if instance.addressUnset {
				addressUnset[ref] = true
			}
		}
	}
	if len(refs) != 0 {
		opened.declarations = &declaredInstanceSnapshots{
			refs: refs, assets: configuredInstanceAssets(instances), withheld: withheld, snapshot: site.Snapshot, watch: site.WatchLifecycleCatalog,
			addressUnset: addressUnset,
			setDesired:   site.SetDesired, unmatched: site.Unmatched(),
		}
		for _, factory := range factories {
			if source, ok := factory.(transportMetricsSource); ok {
				opened.declarations.transports = append(opened.declarations.transports, source)
			}
		}
	}
	return opened, nil
}

// soleDriverHomes keeps the homes in which one instance publishes, of those that
// are configured and those that the factories planned.
func soleDriverHomes(instances []gatewayHostInstance, planned []life.PlannedInstance) map[semreg.AssetID]life.Ref {
	homes := instanceHomes(instances)
	for _, instance := range planned {
		home := instance.Asset
		if home == "" {
			home = gatewayInstanceAsset(instance.Ref.Driver, instance.Ref.Instance)
		}
		if !slices.Contains(homes[home], instance.Ref) {
			homes[home] = append(homes[home], instance.Ref)
		}
	}
	sole := map[semreg.AssetID]life.Ref{}
	for home, refs := range homes {
		if len(refs) == 1 {
			sole[home] = refs[0]
		}
	}
	return sole
}

func (opened *gatewayHost) Start(ctx context.Context) error {
	return opened.site.Start(ctx)
}

// A refused control store has already published the served instances as
// failed. Retain the host for reads and its typed decision refusals.
func (opened *gatewayHost) controlStoreWithheld(err error) bool {
	var refusal *life.Refusal
	if !errors.As(err, &refusal) || refusal.Code != life.RefusalFailedPrecondition || refusal.Row != 3 {
		return false
	}
	catalog, _ := opened.site.WatchLifecycleCatalog()
	if len(catalog.Drivers) == 0 {
		return false
	}
	for _, status := range catalog.Drivers {
		if status.ObservedState != life.ObservedFailed || status.Reason != life.ReasonInternalError {
			return false
		}
	}
	return true
}

func (opened *gatewayHost) Close(ctx context.Context) error {
	if opened == nil || opened.site == nil {
		return nil
	}
	return opened.site.Close(ctx)
}

func (opened *gatewayHost) Unmatched() []string {
	if opened == nil || opened.site == nil {
		return nil
	}
	return opened.site.Unmatched()
}

func (opened *gatewayHost) planned() []string {
	if opened == nil || opened.site == nil {
		return nil
	}
	set := opened.site.Runtime().Plan()
	planned := make([]string, 0, len(set.Instances))
	for _, instance := range set.Instances {
		planned = append(planned, instance.Ref.String())
	}
	return planned
}

// gatewayHostStateDirUnavailable reports an error from creating or opening the
// state directory itself: a mkdir below it that failed, a path through it that
// is not a directory, or a write refused by a directory that is already there.
// An absent directory and one that is present but not writable have the same
// outcome. Runtime-state load already continues in that case. Any other error
// is not this one.
func gatewayHostStateDirUnavailable(err error, stateDir string) bool {
	var pathErr *os.PathError
	if !errors.As(err, &pathErr) {
		return false
	}
	rel, relErr := filepath.Rel(stateDir, pathErr.Path)
	if relErr != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(os.PathSeparator)) {
		return false
	}
	if pathErr.Op == "mkdir" || errors.Is(pathErr.Err, syscall.ENOTDIR) {
		return true
	}
	return errors.Is(pathErr.Err, os.ErrPermission) || errors.Is(pathErr.Err, syscall.EROFS)
}
