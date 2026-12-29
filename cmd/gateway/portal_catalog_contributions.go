package main

import (
	"cmp"
	"errors"
	"fmt"
	"log"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/Project-Helianthus/helianthus-gateway/portal/catalogv1"
	"github.com/Project-Helianthus/helianthus-gateway/portal/contributionv1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/tree"
	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

// gatewayPortalCatalogContributions is the long-lived Gateway-owned admission
// boundary for complete driver descriptor generations. It has no source or
// transport access: drivers publish already-detached manifests here as part of
// their lifecycle, and each catalog request snapshots this registry.
type gatewayPortalCatalogContributions struct {
	index       *gatewayPortalSemanticIndex
	registry    *contributionv1.Registry
	admissionMu sync.RWMutex
	invoker     catalogv1.Invoker
	revalidator catalogv1.Revalidator
	// pagesMu serializes registry mutations with the corresponding hosted page
	// bindings and with native action admission.
	pagesMu sync.RWMutex
	// pages names the hosted instance behind each accepted hosted generation.
	pages map[string]driverPageInstance
}

// driverPageInstance is the instance behind one driver page.
type driverPageInstance struct {
	ref  life.Ref
	rank int
	// option marks an instance of the options. The runtime list names it by
	// its key; it names a declared instance by a digest.
	option bool
	// epoch is the source epoch the instance publishes in, and generation the
	// instance generation that the page was published for.
	epoch      semreg.SourceEpochID
	generation life.DriverGeneration
	// publication is the registry generation, independent of the instance's.
	publication uint64
}

// publishes reports that a claim names the epoch and the generation of the page.
// An owner without an instance has neither.
func (i driverPageInstance) publishes(claim catalogv1.Claims) bool {
	return i.ref.Instance == "" || string(i.epoch) == claim.SourceEpoch && uint64(i.generation) == claim.DriverGeneration
}

// unlabelledSiblingOf reports that other's key extends this instance's key by a
// label, both being instances of the options. Declared instances are
// independent, also where one key extends the other by a dot.
func (i driverPageInstance) unlabelledSiblingOf(other driverPageInstance) bool {
	label, extends := strings.CutPrefix(string(other.ref.Instance), string(i.ref.Instance)+".")
	return i.option && other.option && i.ref.Driver == other.ref.Driver && extends && !strings.Contains(label, ".")
}

// driverPanel is one admitted driver page that shows a value of its instance.
type driverPanel struct {
	descriptor contributionv1.Manifest
	instance   driverPageInstance
}

func newGatewayPortalCatalogContributions() (*gatewayPortalCatalogContributions, error) {
	index, err := newGatewayPortalSemanticIndex()
	if err != nil {
		return nil, err
	}
	return &gatewayPortalCatalogContributions{index: index, registry: contributionv1.NewRegistry(index)}, nil
}

// PublishGeneration is the driver-start/replacement admission path. The
// contribution registry validates, canonicalizes, deep-detaches, generation
// fences, and quarantines before this method returns.
func (c *gatewayPortalCatalogContributions) PublishGeneration(owner contributionv1.DriverGeneration, manifests []contributionv1.Manifest) error {
	_, err := c.replaceGeneration(owner, manifests, nil)
	return err
}

// replaceGeneration reports whether this publication installed a generation.
// A replay leaves the revision unchanged. An installed quarantine advances it
// even though ReplaceGeneration returns a digest conflict.
func (c *gatewayPortalCatalogContributions) replaceGeneration(owner contributionv1.DriverGeneration, manifests []contributionv1.Manifest, page *driverPageInstance) (bool, error) {
	if c == nil || c.registry == nil {
		return false, fmt.Errorf("portal contribution registry unavailable")
	}
	c.pagesMu.Lock()
	defer c.pagesMu.Unlock()
	before := c.revision()
	err := c.registry.ReplaceGeneration(owner, manifests)
	if c.revision() == before {
		return false, err
	}
	delete(c.pages, owner.DriverID)
	if err == nil && page != nil {
		if c.pages == nil {
			c.pages = make(map[string]driverPageInstance)
		}
		instance := *page
		instance.publication = owner.Generation
		c.pages[owner.DriverID] = instance
	}
	return true, err
}

// WithdrawGeneration is the matching driver-stop path. A stale stop cannot
// remove a successor because Registry checks the exact driver generation.
func (c *gatewayPortalCatalogContributions) WithdrawGeneration(owner contributionv1.DriverGeneration) bool {
	if c == nil || c.registry == nil {
		return false
	}
	c.pagesMu.Lock()
	defer c.pagesMu.Unlock()
	if !c.registry.WithdrawGeneration(owner) {
		return false
	}
	delete(c.pages, owner.DriverID)
	return true
}

func (c *gatewayPortalCatalogContributions) snapshot() contributionv1.RegistrySnapshot {
	if c == nil || c.registry == nil {
		return contributionv1.RegistrySnapshot{}
	}
	return c.registry.Snapshot()
}

func (c *gatewayPortalCatalogContributions) revision() uint64 { return c.snapshot().Revision }

// bindHostTree supplies the namespace registry the semantic index reads.
func (c *gatewayPortalCatalogContributions) bindHostTree(graph *tree.Tree) {
	if c == nil || c.index == nil {
		return
	}
	c.index.bindHostTree(graph)
}

// bindInstanceAssets supplies the configured assets of the host instances.
func (c *gatewayPortalCatalogContributions) bindInstanceAssets(assets instanceAssets) {
	if c == nil || c.index == nil {
		return
	}
	c.index.bindInstanceAssets(assets)
}

// bindDrivers supplies the factories whose declared replies the semantic index
// reads.
func (c *gatewayPortalCatalogContributions) bindDrivers(factories []driver.Factory) {
	if c == nil || c.index == nil {
		return
	}
	c.index.bindDrivers(factories)
}

func portalClaimPublication(accepted []contributionv1.AcceptedDescriptor, claim catalogv1.Claims) uint64 {
	key := contributionv1.DescriptorKey{DriverID: claim.DriverID, ManifestID: claim.ManifestID, ManifestVersion: claim.ManifestVersion}
	for _, descriptor := range accepted {
		if descriptor.Key == key && descriptor.Digest == claim.Digest {
			return descriptor.Generation
		}
	}
	return 0
}

// actionOwner resolves the exact accepted publication in the claim. A hosted
// binding belongs to that generation. Direct contributions name a driver kind
// and have no instance binding.
func (c *gatewayPortalCatalogContributions) actionOwner(claim catalogv1.Claims) (driverPageInstance, bool) {
	if c == nil {
		return driverPageInstance{}, false
	}
	c.pagesMu.RLock()
	defer c.pagesMu.RUnlock()
	publication := portalClaimPublication(c.snapshot().Accepted, claim)
	if publication == 0 {
		return driverPageInstance{}, false
	}
	if page, hosted := c.pages[claim.DriverID]; hosted {
		if page.publication != publication {
			return driverPageInstance{}, false
		}
		return page, true
	}
	return driverPageInstance{ref: life.Ref{Driver: driver.DriverKind(claim.DriverID)}, publication: publication}, true
}

// driverPanels lists the admitted driver pages that have a field, in the order
// of their instances. Without a published page it reads no registry.
func (c *gatewayPortalCatalogContributions) driverPanels() []driverPanel {
	c.pagesMu.RLock()
	defer c.pagesMu.RUnlock()
	if len(c.pages) == 0 {
		return nil
	}
	var panels []driverPanel
	for _, accepted := range c.snapshot().Accepted {
		if instance, ok := c.pages[accepted.Key.DriverID]; ok && instance.publication == accepted.Generation && len(accepted.Manifest.Fields) != 0 {
			panels = append(panels, driverPanel{descriptor: accepted.Manifest, instance: instance})
		}
	}
	slices.SortStableFunc(panels, func(a, b driverPanel) int { return cmp.Compare(a.instance.rank, b.instance.rank) })
	return panels
}

// bindActionAdmission installs the host invoker and revalidator both catalog
// composers read. A nil pair leaves actions undiscoverable.
func (c *gatewayPortalCatalogContributions) bindActionAdmission(invoker catalogv1.Invoker, revalidator catalogv1.Revalidator) {
	if c == nil {
		return
	}
	c.admissionMu.Lock()
	c.invoker, c.revalidator = invoker, revalidator
	c.admissionMu.Unlock()
}

func (c *gatewayPortalCatalogContributions) actionAdmission() (catalogv1.Invoker, catalogv1.Revalidator) {
	if c == nil {
		return nil, nil
	}
	c.admissionMu.RLock()
	defer c.admissionMu.RUnlock()
	return c.invoker, c.revalidator
}

func (c *gatewayPortalCatalogContributions) accepts(driver, manifest string) bool {
	for _, descriptor := range c.snapshot().Accepted {
		if descriptor.Key.DriverID == driver && descriptor.Key.ManifestID == manifest {
			return true
		}
	}
	return false
}

func (c *gatewayPortalCatalogContributions) composer(source catalogv1.SourceCapture) (*catalogv1.Composer, error) {
	if c == nil || c.index == nil || c.registry == nil {
		return nil, fmt.Errorf("portal contribution registry unavailable")
	}
	snapshot := c.snapshot()
	// The wrapper binds the registry revision across source capture. A provider
	// replacement or withdrawal cannot publish an old descriptor snapshot beside
	// newly captured source rows.
	boundSource := &gatewayPortalCatalogBoundCapture{source: source, contributions: c, revision: snapshot.Revision}
	invoker, revalidator := c.actionAdmission()
	if admission, ok := invoker.(gatewayHostActionAdmission); ok {
		admission.accepted = snapshot.Accepted
		invoker = admission
	}
	composer := catalogv1.New(c.index, boundSource, invoker)
	composer.SetRevalidator(revalidator)
	if err := composer.InstallDetachedRegistrySnapshot(snapshot.Accepted, snapshot.Quarantined); err != nil {
		return nil, err
	}
	return composer, nil
}

type gatewayPortalCatalogBoundCapture struct {
	source        catalogv1.SourceCapture
	contributions *gatewayPortalCatalogContributions
	revision      uint64
}

func (c *gatewayPortalCatalogBoundCapture) Capture(at time.Time) (catalogv1.Capture, error) {
	if c == nil || c.source == nil || c.contributions == nil || c.contributions.revision() != c.revision {
		return catalogv1.Capture{}, catalogv1.ErrCatalogChanged
	}
	captured, err := c.source.Capture(at)
	if err != nil {
		return catalogv1.Capture{}, err
	}
	if c.contributions.revision() != c.revision {
		return catalogv1.Capture{}, catalogv1.ErrCatalogChanged
	}
	return captured, nil
}

func (c *gatewayPortalCatalogBoundCapture) Fence() string {
	return fmt.Sprintf("contributions:%d", c.revision)
}

// gatewayPortalContributionLifecycle binds an admitted generation to the
// owning runtime's shutdown sequence. It intentionally exposes only the exact
// publish/withdraw operations needed by a driver lifecycle.
type gatewayPortalContributionLifecycle struct {
	registry *gatewayPortalCatalogContributions
	owner    contributionv1.DriverGeneration
}

func startGatewayPortalContributionLifecycle(registry *gatewayPortalCatalogContributions, owner contributionv1.DriverGeneration, manifests []contributionv1.Manifest) (*gatewayPortalContributionLifecycle, error) {
	if err := registry.PublishGeneration(owner, manifests); err != nil {
		if !errors.Is(err, contributionv1.ErrLensReference) {
			return nil, err
		}
		// Missing catalog presentation must not stop the driver. Publish an
		// empty set so the generation still fences out any predecessor's views.
		if err := registry.PublishGeneration(owner, nil); err != nil {
			return nil, err
		}
		log.Printf("portal contribution generation withheld: %v", err)
	}
	return &gatewayPortalContributionLifecycle{registry: registry, owner: owner}, nil
}

func (l *gatewayPortalContributionLifecycle) Stop() {
	if l != nil {
		l.registry.WithdrawGeneration(l.owner)
	}
}
