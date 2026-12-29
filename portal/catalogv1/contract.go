// Package catalogv1 owns the immutable, detached Portal catalog contract.
// It has no transport, driver, or native acquisition dependency.
package catalogv1

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sort"
	"sync"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway/portal/contributionv1"
)

const Contract = "helianthus.gateway.portal-catalog/v1"

var ErrCatalogChanged = errors.New("portal catalog changed during detached capture")
var ErrUnauthorized = errors.New("portal action is not authorized")
var ErrStale = errors.New("portal action claims are stale")

type Identity struct {
	DriverID        string `json:"driver_id"`
	ManifestID      string `json:"manifest_id"`
	ManifestVersion string `json:"manifest_version"`
	Digest          string `json:"digest"`
}

const DescriptorVersion = "helianthus.gateway.portal-descriptor/v1"

// ReadDescriptor carries admitted presentation metadata, never action authority.
type ReadDescriptor struct {
	Identity
	DescriptorVersion string                      `json:"descriptor_version"`
	Groups            []contributionv1.Group      `json:"groups"`
	Fields            []contributionv1.Field      `json:"fields"`
	Views             []contributionv1.View       `json:"views"`
	Diagnostics       []contributionv1.Diagnostic `json:"diagnostics"`
}

type Domain struct {
	Pack        contributionv1.PackRef `json:"pack"`
	SourceState string                 `json:"source_state"`
	Reason      string                 `json:"reason,omitempty"`
}
type Source struct {
	AssetID          string `json:"asset_id"`
	SnapshotID       string `json:"snapshot_id"`
	Revision         string `json:"revision"`
	EvaluationDigest string `json:"evaluation_digest"`
	BindingID        string `json:"binding_id"`
	SourceEpoch      string `json:"source_epoch"`
	DriverGeneration uint64 `json:"driver_generation,string"`
	// These detached records retain the evidence-bearing SemReg tuple.  The
	// scalar fence members above are for admission claims; they never replace
	// provenance, disposition, loss, quality, binding, or revision data.
	Snapshot   json.RawMessage `json:"snapshot"`
	Evaluation json.RawMessage `json:"evaluation"`
	Selections json.RawMessage `json:"selections"`
	Projection json.RawMessage `json:"projection"`
}

// ReasonNativeTargetAmbiguous is the reason of an action whose native member acts
// on several resources without a selector.
const ReasonNativeTargetAmbiguous = "native_target_ambiguous"

type Resource struct {
	ID                          string `json:"resource_id"`
	Domain                      string `json:"domain"`
	ServiceID                   string `json:"service_id"`
	CapabilityID                string `json:"capability_id"`
	ContributionDriverID        string `json:"contribution_driver_id"`
	ContributionManifestID      string `json:"contribution_manifest_id"`
	ContributionManifestVersion string `json:"contribution_manifest_version"`
	Source                      Source `json:"source"`
	State                       string `json:"state"`
	// Groups are the groups of the contribution that the host bound to this
	// resource at the cut. Without any, a group binds by its resource context.
	// They are not served.
	Groups []string `json:"-"`
	// SharedNativeMembers are the native members that the host cannot direct to
	// this resource alone. Their actions are not enabled. They are not served.
	SharedNativeMembers []string `json:"-"`
}
type Field struct {
	ID                          string          `json:"id"`
	ResourceID                  string          `json:"resource_id"`
	DefinitionID                string          `json:"definition_id"`
	UnitID                      string          `json:"unit_id"`
	ContributionDriverID        string          `json:"contribution_driver_id"`
	ContributionManifestID      string          `json:"contribution_manifest_id"`
	ContributionManifestVersion string          `json:"contribution_manifest_version"`
	QuantityKind                string          `json:"quantity_kind,omitempty"`
	Value                       json.RawMessage `json:"value"`
	Quality                     string          `json:"quality"`
	Projection                  string          `json:"projection"`
}
type Action struct {
	ID                          string `json:"id"`
	ResourceID                  string `json:"resource_id"`
	ServiceID                   string `json:"service_id"`
	CapabilityID                string `json:"capability_id"`
	OperationID                 string `json:"operation_id,omitempty"`
	NativeMemberID              string `json:"native_member_id,omitempty"`
	ContributionDriverID        string `json:"contribution_driver_id"`
	ContributionManifestID      string `json:"contribution_manifest_id"`
	ContributionManifestVersion string `json:"contribution_manifest_version"`
	Source                      Source `json:"source"`
	Discoverable                bool   `json:"discoverable"`
	Enabled                     bool   `json:"enabled"`
	Reason                      string `json:"reason,omitempty"`
}
type Quarantine struct {
	DriverID        string `json:"driver_id"`
	ManifestID      string `json:"manifest_id"`
	ManifestVersion string `json:"manifest_version"`
	Reason          string `json:"reason"`
}
type Catalog struct {
	Contract          string           `json:"contract"`
	CatalogRevision   string           `json:"catalog_revision"`
	CatalogDigest     string           `json:"catalog_digest"`
	EvaluationInstant time.Time        `json:"evaluation_instant"`
	Domains           []Domain         `json:"domains"`
	Contributions     []Identity       `json:"contributions"`
	Descriptors       []ReadDescriptor `json:"descriptors"`
	Resources         []Resource       `json:"resources"`
	Fields            []Field          `json:"fields"`
	Actions           []Action         `json:"actions"`
	Quarantines       []Quarantine     `json:"quarantines"`
}

// Descriptor is a validated contribution plus its host-computed digest.
type Descriptor struct {
	Manifest contributionv1.Manifest
	Digest   string
}

// Capture is the host's detached presentation data for a single served cut.
// Domains come from the element catalog and membership from the lens reads of
// that cut. Presentation rows and manifest groups do not establish membership.
type Capture struct {
	Domains     []contributionv1.PackRef
	LensMembers map[string][]LensMember
	Resources   []Resource
	Fields      []Field
	Omissions   []Omission
}

// Omission names a resource that the host did not keep and why. DriverID and
// ManifestID name the descriptor that asked for it. The catalog does not serve
// omissions.
type Omission struct {
	Domain     string `json:"domain"`
	AssetID    string `json:"asset_id"`
	ResourceID string `json:"resource_id"`
	DriverID   string `json:"driver_id"`
	ManifestID string `json:"manifest_id"`
	Reason     string `json:"reason"`
}

type LensMember struct {
	ResourceID string
	AssetID    string
}

type SourceCapture interface {
	Capture(at time.Time) (Capture, error)
}

// FencedSourceCapture exposes a stable, detached source/lifecycle vector. The
// composer compares it before and after capture and never publishes a mixed view.
type FencedSourceCapture interface {
	SourceCapture
	Fence() string
}
type Invoker interface {
	Invoke(action Action, claim Claims) (json.RawMessage, error)
}
type Revalidator interface {
	Revalidate(action Action, claim Claims) error
}
type Claims struct {
	CatalogRevision  string    `json:"catalog_revision"`
	Digest           string    `json:"digest"`
	DriverID         string    `json:"driver_id"`
	ManifestID       string    `json:"manifest_id"`
	ManifestVersion  string    `json:"manifest_version"`
	ActionID         string    `json:"action_id"`
	ResourceID       string    `json:"resource_id"`
	CapabilityID     string    `json:"capability_id"`
	SnapshotID       string    `json:"snapshot_id"`
	Revision         string    `json:"revision"`
	BindingID        string    `json:"binding_id"`
	SourceEpoch      string    `json:"source_epoch"`
	IdempotencyKey   string    `json:"idempotency_key"`
	DriverGeneration uint64    `json:"driver_generation"`
	Deadline         time.Time `json:"deadline"`
}

type Composer struct {
	mu          sync.RWMutex
	index       contributionv1.SemanticIndex
	descriptors map[identity]Descriptor
	quarantined map[identity]bool
	revision    uint64
	source      SourceCapture
	now         func() time.Time
	invoker     Invoker
	revalidator Revalidator
}

func (c *Composer) SetRevalidator(r Revalidator) { c.mu.Lock(); defer c.mu.Unlock(); c.revalidator = r }

// SetClock replaces the catalog evaluation clock; nil restores the process
// clock. It exists for deterministic offline evidence.
func (c *Composer) SetClock(now func() time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if now == nil {
		now = func() time.Time { return time.Now().UTC() }
	}
	c.now = now
}

type identity struct{ driver, manifest, version string }

func New(index contributionv1.SemanticIndex, source SourceCapture, invoker Invoker) *Composer {
	return &Composer{index: index, descriptors: make(map[identity]Descriptor), quarantined: make(map[identity]bool), source: source, invoker: invoker, now: func() time.Time { return time.Now().UTC() }}
}

// Publish validates and binds the digest itself. A same identity with divergent
// content remains quarantined until that manifest identity/version changes.
func (c *Composer) Publish(m contributionv1.Manifest) error {
	canonical, err := contributionv1.Canonicalize(m, c.index)
	if err != nil {
		return err
	}
	raw, err := json.Marshal(canonical)
	if err != nil {
		return err
	}
	detached, err := contributionv1.Decode(raw)
	if err != nil {
		return err
	}
	digest, err := contributionv1.CanonicalDigest(detached, c.index)
	if err != nil {
		return err
	}
	k := identity{detached.Contributor.DriverID, detached.ManifestID, detached.ManifestVersion}
	c.mu.Lock()
	defer c.mu.Unlock()
	if old, ok := c.descriptors[k]; ok {
		if old.Digest == digest {
			return nil
		}
		delete(c.descriptors, k)
		c.quarantined[k] = true
		c.revision++
		return nil
	}
	if c.quarantined[k] {
		return errors.New("contribution identity quarantined")
	}
	c.descriptors[k] = Descriptor{Manifest: detached, Digest: digest}
	c.revision++
	return nil
}
func (c *Composer) Withdraw(driver, manifest, version string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	k := identity{driver, manifest, version}
	_, descriptorExists := c.descriptors[k]
	_, quarantineExists := c.quarantined[k]
	if !descriptorExists && !quarantineExists {
		return
	}
	delete(c.descriptors, k)
	delete(c.quarantined, k)
	c.revision++
}

// InstallDetachedRegistrySnapshot replaces the catalog's descriptor view with
// one Gateway registry snapshot. Callers must supply Registry.Snapshot output:
// that boundary has already canonicalized and detached the manifests from a
// driver's memory. Replacing the complete view makes generation withdrawal
// atomic for a catalog capture while preserving registry quarantines.
func (c *Composer) InstallDetachedRegistrySnapshot(accepted []contributionv1.AcceptedDescriptor, quarantined []contributionv1.DescriptorKey) error {
	if c == nil || c.index == nil {
		return errors.New("catalog composer missing")
	}
	nextDescriptors := make(map[identity]Descriptor, len(accepted))
	for _, item := range accepted {
		digest, err := contributionv1.CanonicalDigest(item.Manifest, c.index)
		if err != nil {
			return err
		}
		if digest != item.Digest {
			return errors.New("detached descriptor digest does not match manifest")
		}
		key := identity{item.Key.DriverID, item.Key.ManifestID, item.Key.ManifestVersion}
		if _, exists := nextDescriptors[key]; exists {
			return errors.New("duplicate detached descriptor identity")
		}
		if key != (identity{item.Manifest.Contributor.DriverID, item.Manifest.ManifestID, item.Manifest.ManifestVersion}) {
			return errors.New("detached descriptor key does not match manifest")
		}
		nextDescriptors[key] = Descriptor{Manifest: clone(item.Manifest), Digest: item.Digest}
	}
	nextQuarantined := make(map[identity]bool, len(quarantined))
	for _, item := range quarantined {
		key := identity{item.DriverID, item.ManifestID, item.ManifestVersion}
		if _, accepted := nextDescriptors[key]; accepted {
			return errors.New("detached descriptor is both accepted and quarantined")
		}
		nextQuarantined[key] = true
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.descriptors = nextDescriptors
	c.quarantined = nextQuarantined
	c.revision++
	return nil
}

func canonical(v any) ([]byte, error) { return json.Marshal(v) }
func hash(v any) (string, error) {
	b, err := canonical(v)
	if err != nil {
		return "", err
	}
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:]), nil
}
func clone[T any](v T) T { b, _ := json.Marshal(v); var out T; _ = json.Unmarshal(b, &out); return out }
func sortCatalog(c *Catalog) {
	sort.Slice(c.Domains, func(i, j int) bool {
		return less(c.Domains[i].Pack.ID, c.Domains[i].Pack.Version, c.Domains[j].Pack.ID, c.Domains[j].Pack.Version)
	})
	sort.Slice(c.Contributions, func(i, j int) bool {
		return less(c.Contributions[i].DriverID, c.Contributions[i].ManifestID, c.Contributions[i].ManifestVersion, c.Contributions[j].DriverID, c.Contributions[j].ManifestID, c.Contributions[j].ManifestVersion)
	})
	sort.Slice(c.Descriptors, func(i, j int) bool {
		a, b := c.Descriptors[i], c.Descriptors[j]
		return less(a.DriverID, a.ManifestID, a.ManifestVersion, b.DriverID, b.ManifestID, b.ManifestVersion)
	})
	sort.Slice(c.Resources, func(i, j int) bool {
		a, b := c.Resources[i], c.Resources[j]
		return less(a.ContributionDriverID, a.ContributionManifestID, a.ContributionManifestVersion, a.ID, a.ServiceID, a.CapabilityID, b.ContributionDriverID, b.ContributionManifestID, b.ContributionManifestVersion, b.ID, b.ServiceID, b.CapabilityID)
	})
	sort.Slice(c.Fields, func(i, j int) bool {
		a, b := c.Fields[i], c.Fields[j]
		return less(a.ContributionDriverID, a.ContributionManifestID, a.ContributionManifestVersion, a.ResourceID, a.ID, a.DefinitionID, a.UnitID, b.ContributionDriverID, b.ContributionManifestID, b.ContributionManifestVersion, b.ResourceID, b.ID, b.DefinitionID, b.UnitID)
	})
	sort.Slice(c.Actions, func(i, j int) bool {
		a, b := c.Actions[i], c.Actions[j]
		return less(a.ContributionDriverID, a.ContributionManifestID, a.ContributionManifestVersion, a.ResourceID, a.ID, a.ServiceID, a.CapabilityID, a.OperationID, b.ContributionDriverID, b.ContributionManifestID, b.ContributionManifestVersion, b.ResourceID, b.ID, b.ServiceID, b.CapabilityID, b.OperationID)
	})
	sort.Slice(c.Quarantines, func(i, j int) bool {
		return less(c.Quarantines[i].DriverID, c.Quarantines[i].ManifestID, c.Quarantines[i].ManifestVersion, c.Quarantines[j].DriverID, c.Quarantines[j].ManifestID, c.Quarantines[j].ManifestVersion)
	})
}
func less(a ...string) bool {
	n := len(a) / 2
	for i := 0; i < n; i++ {
		if a[i] == a[n+i] {
			continue
		}
		return a[i] < a[n+i]
	}
	return false
}
