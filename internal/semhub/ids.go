// Package semhub is the gateway-internal semantic publication hub. It composes
// the SemReg publication kernels of every semantic publisher behind one
// transactional path, one epoch and generation fence and one ordered event
// stream. It is runtime composition only: it owns no semantic meaning, no
// protocol code and no public API surface.
package semhub

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"regexp"
	"strconv"
	"strings"

	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
)

// Kind names one hub-native identifier family.
type Kind string

const (
	KindAsset      Kind = "asset"
	KindSource     Kind = "source"
	KindBinding    Kind = "binding"
	KindService    Kind = "service"
	KindCapability Kind = "capability"
)

const idDomainPrefix = "helianthus.semhub.id.v1/"

var (
	familyRE = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)
	opaqueRE = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:/@-]*$`)
)

// ErrInvalidIdentity reports an identifier or identifier material that the
// hub refuses. It never carries the refused material.
var ErrInvalidIdentity = errors.New("semhub: invalid identity")

// ValidateOpaque applies the SemReg opaque identifier rule (1..256 bytes,
// leading alphanumeric, the restricted punctuation set) plus the gateway rule
// that an identifier carries no surrounding whitespace.
func ValidateOpaque(value string) error {
	if value != strings.TrimSpace(value) || len(value) < 1 || len(value) > 256 || !opaqueRE.MatchString(value) {
		return ErrInvalidIdentity
	}
	return nil
}

// NativeID mints a hub-native identifier: "<kind>:<family>:<h>", where h is
// the first 32 lowercase hex characters of sha256 over the domain
// "helianthus.semhub.id.v1/<kind>/<family>" followed by every field, each
// preceded by one 0x00 byte. Field order is fixed per kind: binding takes
// (asset, source, profile, epoch, generation), service and capability take
// (asset, definition, epoch, generation); asset and source take their native
// identity material. A field containing 0x00 is refused.
func NativeID(kind Kind, family string, fields ...string) (string, error) {
	if !familyRE.MatchString(family) {
		return "", ErrInvalidIdentity
	}
	want := map[Kind]int{KindBinding: 5, KindService: 4, KindCapability: 4}
	switch kind {
	case KindAsset, KindSource:
		if len(fields) == 0 {
			return "", ErrInvalidIdentity
		}
	case KindBinding, KindService, KindCapability:
		if len(fields) != want[kind] {
			return "", ErrInvalidIdentity
		}
	default:
		return "", ErrInvalidIdentity
	}
	for _, field := range fields {
		if strings.IndexByte(field, 0) >= 0 {
			return "", ErrInvalidIdentity
		}
	}
	id := string(kind) + ":" + family + ":" + idHash(idDomainPrefix+string(kind)+"/"+family, fields...)
	if err := ValidateOpaque(id); err != nil {
		return "", err
	}
	return id, nil
}

// NativeBindingID mints the per-incarnation binding of a hub-native source.
func NativeBindingID(family string, asset semreg.AssetID, source semreg.SourceID, profile string, epoch semreg.SourceEpochID, generation uint64) (semreg.NativeBindingID, error) {
	id, err := NativeID(KindBinding, family, string(asset), string(source), profile, string(epoch), strconv.FormatUint(generation, 10))
	return semreg.NativeBindingID(id), err
}

func idHash(domain string, fields ...string) string {
	digest := sha256.New()
	digest.Write([]byte(domain))
	for _, field := range fields {
		digest.Write([]byte{0})
		digest.Write([]byte(field))
	}
	return hex.EncodeToString(digest.Sum(nil))[:32]
}

// LegacyFamily is the closed set of publishers whose identifiers predate the
// hub.
type LegacyFamily string

const (
	LegacyGrowattStorage LegacyFamily = "growatt_storage"
	LegacyTeslaEVSE      LegacyFamily = "tesla_evse"
	LegacyPVSunSpec      LegacyFamily = "pv_sunspec"
)

func (family LegacyFamily) valid() bool {
	switch family {
	case LegacyGrowattStorage, LegacyTeslaEVSE, LegacyPVSunSpec:
		return true
	}
	return false
}

// Incarnation is one admitted (asset, source, epoch, generation) tuple. First
// is true only for the first admission of the source in this hub incarnation.
type Incarnation struct {
	Asset      semreg.AssetID
	Source     semreg.SourceID
	Epoch      semreg.SourceEpochID
	Generation uint64
	First      bool
}
