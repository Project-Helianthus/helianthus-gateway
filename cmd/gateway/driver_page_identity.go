package main

import (
	"cmp"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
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
// of the instance does not free it for another one. Only a name under which the
// page was never published passes on.
type driverPageIdentities struct {
	owners map[string]*driverPage
	// freed reports a name that was given up since the last retry.
	freed bool
	// heirs are the pages that a name passed to since the last call of moved.
	heirs []*driverPage
	// pages are all pages in the order of the configuration.
	pages []*driverPage
	// keys are the instance keys of all pages. No generated name takes one.
	keys map[string]bool
}

// newDriverPageIdentities reads the descriptions of all pages and assigns their
// contributors before the first page is published, so the assignment follows
// the configuration and not the order in which the instances start. A page
// that names its own instance key goes before a page that derives the same
// name. Otherwise the instance configured first keeps a shared name. An
// instance that gives no description yet, or one that the contract refuses,
// reserves its key and no other name.
func newDriverPageIdentities(followed map[life.InstanceID]*driverPage, index *gatewayPortalSemanticIndex) *driverPageIdentities {
	pages := slices.SortedFunc(maps.Values(followed), func(a, b *driverPage) int {
		// An instance outside the configured list has rank -1 and goes last.
		return cmp.Or(cmp.Compare(uint(a.rank), uint(b.rank)), cmp.Compare(a.ref().ID(), b.ref().ID()))
	})
	identities := &driverPageIdentities{owners: map[string]*driverPage{}, pages: pages, keys: map[string]bool{}}
	room := map[*driverPage]int{}
	for _, page := range pages {
		page.described, room[page] = page.describedContributor(index)
		identities.keys[string(page.key)] = true
	}
	claim := func(name string, page *driverPage) {
		if identities.owners[name] == nil {
			identities.owners[name] = page
		}
	}
	for _, page := range pages {
		if name := page.described; name == "" || name == string(page.key) {
			claim(string(page.key), page)
		}
	}
	for _, page := range pages {
		if name := page.described; name != "" {
			claim(name, page)
		}
	}
	// The described names are all held now, so no generated name takes one.
	for _, page := range pages {
		if name := page.described; name != "" {
			identities.contributor(page, name, room[page])
		}
	}
	return identities
}

// contributor returns the contributor under which page publishes an admissible
// description that names described. It is described itself, unless another
// instance holds that name. The page then contributes under its whole instance
// reference, or under a digest of it where the reference is too long or held as
// well. room is the encoded length the manifest leaves for the name. A name
// that exceeds it is replaced by a short one. Where every short name is held
// the page is unnamed, and the registry refuses the returned name for the size
// of the manifest.
func (i *driverPageIdentities) contributor(page *driverPage, described string, room int) string {
	page.unnamed = false
	if i.available(described, page) {
		// The described name can be the generated one, so the claim comes last.
		i.release(page)
		i.owners[described] = page
		return described
	}
	name := string(page.ref().ID())
	if !validContributor(name) {
		name = string(declaredHostStatusID(page.ref()))
	}
	for i.held(name, page) {
		name = fmt.Sprintf("host.instance.%x", sha256.Sum256([]byte(name)))
	}
	if encodedLength(name) > room {
		short, found := i.shortContributor(page, room)
		if !found {
			i.release(page)
			page.unnamed = true
			return name
		}
		name = short
	}
	if name != page.generated {
		i.release(page)
		page.generated = name
	}
	i.owners[name] = page
	return name
}

// available reports that page may publish under a name it describes.
func (i *driverPageIdentities) available(described string, page *driverPage) bool {
	return i.owners[described] == nil || i.owners[described] == page
}

// release gives up the generated name of a page that does not use it. A name
// under which the page was published stays with it.
func (i *driverPageIdentities) release(page *driverPage) {
	if name := page.generated; name != "" && name != string(page.key) && !page.used[name] {
		delete(i.owners, name)
		page.generated, i.freed = "", true
	}
}

// retry has the host handle the unnamed pages again if a name was given up
// since the last call. It reports whether there are any.
func (i *driverPageIdentities) retry() bool {
	again := false
	for _, page := range i.pages {
		if i.freed && page.unnamed {
			page.epoch, page.generation, again = "", 0, true
		}
	}
	i.freed = false
	return again
}

// refused withdraws the claims of a page whose publication failed on the names
// it never published. Whether an instance registers every native member it
// describes is known only then. A generated name becomes free and a described
// name passes on. A page keeps its own instance key. An unnamed page has no
// claim to withdraw and stays a candidate.
func (i *driverPageIdentities) refused(page *driverPage) {
	if page.unnamed {
		return
	}
	name := page.described
	page.described = ""
	i.release(page)
	if name == "" || name == string(page.key) || i.owners[name] != page || page.used[name] {
		return
	}
	i.passOn(page, name)
}

// changed gives up the names that a page held for an earlier description, or
// for want of one, and under which it was never published. The page keeps the
// name it describes now and the one it contributes under.
func (i *driverPageIdentities) changed(page *driverPage) {
	for name, owner := range i.owners {
		if owner == page && name != page.described && name != page.contributor && !page.used[name] {
			i.passOn(page, name)
		}
	}
}

// passOn gives a released name to the next literal claimant in configuration
// order. Ordinarily it goes to the first page that describes it, with unnamed
// pages first among those without a literal claim.
func (i *driverPageIdentities) passOn(page *driverPage, name string) {
	delete(i.owners, name)
	if page.generated == name {
		page.generated = ""
	}
	i.freed = true
	var heir *driverPage
	for _, next := range i.pages {
		if next == page {
			continue
		}
		if string(next.key) == name && (next.described == name || next.described == "") {
			heir = next
			break
		}
		if next.described == name && (heir == nil || next.unnamed && !heir.unnamed) {
			heir = next
		}
	}
	if heir != nil {
		i.release(heir)
		i.owners[name] = heir
		if heir.described == name {
			i.heirs = append(i.heirs, heir)
		}
	}
}

// moved returns the published pages that a name passed to since the last call.
func (i *driverPageIdentities) moved() []*driverPage {
	heirs := slices.DeleteFunc(i.heirs, func(page *driverPage) bool { return !page.accepted })
	i.heirs = nil
	return heirs
}

// held reports that a generated name is not free for page.
func (i *driverPageIdentities) held(name string, page *driverPage) bool {
	return i.owners[name] != page && (i.owners[name] != nil || i.keys[name])
}

// shortAlphabets are the digits of short names, each with the most digits a
// uint64 always holds. The second one has every visible character that takes one
// byte in a manifest, for the case that all names of the first one are held. The
// last one adds the space and the delete character, which the contract admits as
// well, so no page is left out while a name of one byte is free.
var shortAlphabets = []struct {
	characters string
	digits     int
}{{"0123456789abcdefghijklmnopqrstuvwxyz", 12}, {singleByteCharacters('!', '~'), 9}, {singleByteCharacters(0, utf8.RuneSelf-1), 9}}

// singleByteCharacters returns the characters from first to last that take one
// byte in a manifest.
func singleByteCharacters(first, last byte) string {
	var characters []byte
	for c := first; c <= last; c++ {
		if encodedLength(string(rune(c))) == 1 {
			characters = append(characters, c)
		}
	}
	return string(characters)
}

// shortContributor returns the generated name the page already has if room
// holds it, and otherwise the first free number that room holds, counted from
// the digest of the instance reference. It finds none where every number is
// held.
func (i *driverPageIdentities) shortContributor(page *driverPage, room int) (string, bool) {
	if page.generated != "" && encodedLength(page.generated) <= room {
		return page.generated, true
	}
	digest := sha256.Sum256([]byte(page.ref().ID()))
	start := binary.BigEndian.Uint64(digest[:])
	for _, alphabet := range shortAlphabets {
		base, numbers := uint64(len(alphabet.characters)), uint64(1)
		for range min(room, alphabet.digits) {
			numbers *= base
		}
		for n := range numbers {
			var name []byte
			for number := (start%numbers + n) % numbers; number != 0 || len(name) == 0; number /= base {
				name = append(name, alphabet.characters[number%base])
			}
			slices.Reverse(name)
			if !i.held(string(name), page) {
				return string(name), true
			}
		}
	}
	return "", false
}

// encodedLength is the length of a name in the JSON encoding of a manifest.
func encodedLength(name string) int {
	encoded, _ := json.Marshal(name) // A string always has an encoding.
	return len(encoded) - len(`""`)
}

// contributorRoom is the longest encoded name that keeps the canonical manifest
// within its size limit.
func contributorRoom(manifest contributionv1.Manifest) int {
	manifest.Contributor.DriverID = ""
	encoded, _ := json.Marshal(manifest) // A manifest holds only strings and numbers.
	return contributionv1.MaxManifestBytes - len(encoded)
}

// validContributor applies the identifier rule of the contribution contract.
func validContributor(name string) bool {
	return name != "" && utf8.RuneCountInString(name) <= 128
}

func (p *driverPage) ref() life.Ref { return life.Ref{Driver: p.kind, Instance: p.key} }

// manifest reads the description of the instance and fills in its configured
// lens.
func (p *driverPage) manifest() (contributionv1.Manifest, error) {
	document, err := p.describer.PortalContribution(p.key)
	if err != nil {
		return contributionv1.Manifest{}, err
	}
	manifest, err := contributionv1.Decode(document)
	if err != nil {
		return contributionv1.Manifest{}, err
	}
	if p.lens != "" {
		for i := range manifest.Views {
			if view := &manifest.Views[i]; view.Slot == "lens" && view.Lens == "" {
				view.Lens = p.lens
			}
		}
	}
	return manifest, nil
}

// describedContributor is the contributor the driver names for the instance
// and the room its manifest leaves for a name, or empty where it gives no
// description that can be admitted.
func (p *driverPage) describedContributor(index *gatewayPortalSemanticIndex) (string, int) {
	manifest, err := p.manifest()
	if err != nil {
		return "", 0
	}
	if _, err := contributionv1.CanonicalDigest(manifest, describedIndex{index}); err != nil {
		return "", 0
	}
	return manifest.Contributor.DriverID, contributorRoom(manifest)
}

// describedIndex resolves the references of a description whose instance need
// not run yet. An instance registers its native members when it starts, so a
// member that no declared reply decides does not refuse the description here.
// Otherwise the contributors would follow the start order.
type describedIndex struct{ *gatewayPortalSemanticIndex }

func (i describedIndex) HasNativeMember(contract contributionv1.NativeContractRef, kind, member string) bool {
	if kind == "field" {
		if found, declared := driverReplyDeclares(i.driverFactories(), contract.Owner, contract.Contract, contract.Version, member); declared {
			return found
		}
	}
	return true
}
