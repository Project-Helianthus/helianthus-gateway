package main

import (
	"cmp"
	"errors"
	"fmt"
	"log"
	"maps"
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
	// pages names, by contributor, the instance that published a driver page.
	pagesMu sync.RWMutex
	pages   map[string]driverPageInstance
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
	if c == nil || c.registry == nil {
		return fmt.Errorf("portal contribution registry unavailable")
	}
	return c.registry.ReplaceGeneration(owner, manifests)
}

// WithdrawGeneration is the matching driver-stop path. A stale stop cannot
// remove a successor because Registry checks the exact driver generation.
func (c *gatewayPortalCatalogContributions) WithdrawGeneration(owner contributionv1.DriverGeneration) bool {
	return c != nil && c.registry != nil && c.registry.WithdrawGeneration(owner)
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

func (c *gatewayPortalCatalogContributions) rememberDriverPage(contributor string, instance driverPageInstance) {
	if c == nil {
		return
	}
	c.pagesMu.Lock()
	defer c.pagesMu.Unlock()
	if c.pages == nil {
		c.pages = map[string]driverPageInstance{}
	}
	c.pages[contributor] = instance
}

func (c *gatewayPortalCatalogContributions) forgetDriverPage(contributor string) {
	if c == nil {
		return
	}
	c.pagesMu.Lock()
	defer c.pagesMu.Unlock()
	delete(c.pages, contributor)
}

// actionOwner returns the owner of the actions of an accepted manifest: the
// instance behind its page or, for a contributor that no followed instance
// publishes, the driver kind that the contributor names, without an instance. It
// finds none once the manifest is withdrawn.
//
// The host remembers a page before the registry accepts it and forgets it only
// after the withdrawal. While pagesMu is held, an accepted manifest without a
// page is therefore not one of a followed instance.
func (c *gatewayPortalCatalogContributions) actionOwner(contributor, manifest string) (driverPageInstance, bool) {
	if c == nil {
		return driverPageInstance{}, false
	}
	c.pagesMu.RLock()
	defer c.pagesMu.RUnlock()
	if !c.accepts(contributor, manifest) {
		return driverPageInstance{}, false
	}
	if page, hosted := c.pages[contributor]; hosted {
		return page, true
	}
	return driverPageInstance{ref: life.Ref{Driver: driver.DriverKind(contributor)}}, true
}

// driverPanels lists the admitted driver pages that have a field, in the order
// of their instances. Without a published page it reads no registry.
func (c *gatewayPortalCatalogContributions) driverPanels() []driverPanel {
	c.pagesMu.RLock()
	pages := maps.Clone(c.pages)
	c.pagesMu.RUnlock()
	if len(pages) == 0 {
		return nil
	}
	var panels []driverPanel
	for _, accepted := range c.snapshot().Accepted {
		if instance, ok := pages[accepted.Key.DriverID]; ok && len(accepted.Manifest.Fields) != 0 {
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
