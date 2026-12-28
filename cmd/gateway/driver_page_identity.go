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
// of the instance does not free it for another one. Only a described name whose
// page is refused before it was ever published passes on.
type driverPageIdentities struct {
	owners map[string]*driverPage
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
// that exceeds it is replaced by a short one.
func (i *driverPageIdentities) contributor(page *driverPage, described string, room int) string {
	if owner := i.owners[described]; owner == nil || owner == page {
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
		name = i.shortContributor(page, room, name)
	}
	i.owners[name] = page
	return name
}

// refused withdraws the claim of a page whose publication failed on a described
// name it never published. Whether an instance registers every native member it
// describes is known only then, and the name goes where it would have gone had
// the refusal been known before the first publication: to the next page of the
// configuration that describes it. The new owner is returned. A page keeps its
// own instance key. A page that published before and is not published now is
// passed over, because it keeps the name of that publication.
func (i *driverPageIdentities) refused(page *driverPage) *driverPage {
	name := page.described
	page.described = ""
	if name == "" || name == string(page.key) || i.owners[name] != page || slices.Contains(slices.Collect(maps.Values(page.names)), name) {
		return nil
	}
	delete(i.owners, name)
	for _, next := range i.pages {
		if next.described == name && (next.owner != nil || len(next.names) == 0) {
			i.owners[name] = next
			return next
		}
	}
	return nil
}

// held reports that a generated name is not free for page.
func (i *driverPageIdentities) held(name string, page *driverPage) bool {
	return i.owners[name] != page && (i.owners[name] != nil || i.keys[name])
}

// shortAlphabets are the digits of short names, each with the most digits a
// uint64 always holds. The second one has every visible character that takes one
// byte in a manifest, for the case that all names of the first one are held.
var shortAlphabets = []struct {
	characters string
	digits     int
}{{"0123456789abcdefghijklmnopqrstuvwxyz", 12}, {visibleCharacters(), 9}}

func visibleCharacters() string {
	var characters []byte
	for c := byte('!'); c <= '~'; c++ {
		if encodedLength(string(rune(c))) == 1 {
			characters = append(characters, c)
		}
	}
	return string(characters)
}

// shortContributor returns the first free number that room holds, counted from
// the digest of the instance reference. Where every number is held it returns
// long, which the registry refuses for the size of the manifest.
func (i *driverPageIdentities) shortContributor(page *driverPage, room int, long string) string {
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
				return string(name)
			}
		}
	}
	return long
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
