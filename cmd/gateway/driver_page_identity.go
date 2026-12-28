package main

import (
	"cmp"
	"crypto/sha256"
	"fmt"
	"maps"
	"slices"
	"unicode/utf8"

	"github.com/Project-Helianthus/helianthus-gateway/portal/contributionv1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/life"
)

// driverPageIdentities assigns the public contributor of each hosted page. The
// registry holds one generation per contributor, and a driver chooses the
// contributor of its description without knowing the other instances, so two
// pages can name the same one. An assigned contributor belongs to its instance
// for as long as the host follows the pages: a stop, a failure or a replacement
// of the instance does not free it for another one.
type driverPageIdentities struct {
	owners map[string]*driverPage
	// keys are the instance keys of all pages. No generated name takes one.
	keys map[string]bool
}

// newDriverPageIdentities reads the descriptions of all pages and assigns their
// contributors before the first page is published, so the assignment follows
// the configuration and not the order in which the instances start. A page
// that names its own instance key goes before a page that derives the same
// name. Otherwise the instance configured first keeps a shared name. An
// instance that gives no description yet reserves its key.
func newDriverPageIdentities(followed map[life.InstanceID]*driverPage) *driverPageIdentities {
	identities := &driverPageIdentities{owners: map[string]*driverPage{}, keys: map[string]bool{}}
	pages := slices.SortedFunc(maps.Values(followed), func(a, b *driverPage) int {
		// An instance outside the configured list has rank -1 and goes last.
		return cmp.Or(cmp.Compare(uint(a.rank), uint(b.rank)), cmp.Compare(a.ref().ID(), b.ref().ID()))
	})
	described := map[*driverPage]string{}
	for _, page := range pages {
		described[page] = page.describedContributor()
		identities.keys[string(page.key)] = true
	}
	claim := func(name string, page *driverPage) {
		if identities.owners[name] == nil {
			identities.owners[name] = page
		}
	}
	for _, page := range pages {
		if name := described[page]; name == "" || name == string(page.key) {
			claim(string(page.key), page)
		}
	}
	for _, page := range pages {
		if name := described[page]; name != "" {
			claim(name, page)
		}
	}
	// The described names are all held now, so no generated name takes one.
	for _, page := range pages {
		if name := described[page]; name != "" {
			identities.contributor(page, name)
		}
	}
	return identities
}

// contributor returns the contributor under which page publishes a description
// that names described. It is described itself, unless another instance holds
// that name. The page then contributes under its whole instance reference, or
// under a digest of it where the reference is too long or held as well. An
// invalid name stays as it is, and the registry refuses it.
func (i *driverPageIdentities) contributor(page *driverPage, described string) string {
	if !validContributor(described) {
		return described
	}
	if owner := i.owners[described]; owner == nil || owner == page {
		i.owners[described] = page
		return described
	}
	name := string(page.ref().ID())
	if !validContributor(name) {
		name = string(declaredHostStatusID(page.ref()))
	}
	for i.owners[name] != page && (i.owners[name] != nil || i.keys[name]) {
		name = fmt.Sprintf("host.instance.%x", sha256.Sum256([]byte(name)))
	}
	i.owners[name] = page
	return name
}

// validContributor applies the identifier rule of the contribution contract.
func validContributor(name string) bool {
	return name != "" && utf8.RuneCountInString(name) <= 128
}

func (p *driverPage) ref() life.Ref { return life.Ref{Driver: p.kind, Instance: p.key} }

// describedContributor is the contributor the driver names for the instance,
// or empty where it gives no usable description.
func (p *driverPage) describedContributor() string {
	document, err := p.describer.PortalContribution(p.key)
	if err != nil {
		return ""
	}
	manifest, err := contributionv1.Decode(document)
	if err != nil || !validContributor(manifest.Contributor.DriverID) {
		return ""
	}
	return manifest.Contributor.DriverID
}
