package portalconfig

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"unicode/utf8"

	semreg "github.com/Project-Helianthus/helianthus-semreg/semreg/v1"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/v1/driver"
)

const ObservationGrantsFile = "observation_grants.json"

type ObservationGrantInstance struct {
	Driver   driver.DriverKind  `json:"driver"`
	Instance driver.InstanceKey `json:"instance"`
}

type ObservationGrant struct {
	Owner     ObservationGrantInstance `json:"owner"`
	Observer  ObservationGrantInstance `json:"observer"`
	Resource  semreg.ResourceID        `json:"resource"`
	Keys      []semreg.FactKey         `json:"keys"`
	Priority  int32                    `json:"priority"`
	Freshness semreg.FreshnessPolicy   `json:"freshness"`
}

// LoadTrustedObservationGrants reads only the host-local grant document. The
// ordinary operator record API has no read or write path to this file.
func LoadTrustedObservationGrants(root string) ([]ObservationGrant, error) {
	if root == "" {
		return nil, nil
	}
	file, err := os.OpenFile(filepath.Join(root, ObservationGrantsFile), os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, operatorFailure("persistence_failed", "observation_grants")
	}
	defer func() { _ = file.Close() }()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return nil, operatorFailure("persistence_failed", "observation_grants")
	}
	data, err := io.ReadAll(io.LimitReader(file, MaxBytes+1))
	if err != nil {
		return nil, operatorFailure("persistence_failed", "observation_grants")
	}
	return decodeObservationGrants(data)
}

func decodeObservationGrants(data []byte) ([]ObservationGrant, error) {
	invalid := operatorFailure("invalid_record", "observation_grants")
	if len(data) > MaxBytes || !utf8.Valid(data) {
		return nil, invalid
	}
	// The deepest SemReg dimension value is a quantity's decimal member.
	shape, err := strictJSONWithDepth(data, 9)
	items, ok := shape.([]any)
	if err != nil || !ok {
		return nil, invalid
	}
	required := map[string]bool{"owner": true, "observer": true, "resource": true, "keys": true, "priority": true, "freshness": true}
	instance := map[string]bool{"driver": true, "instance": true}
	for _, item := range items {
		object, ok := item.(map[string]any)
		if !ok || !hasExactly(object, required) {
			return nil, invalid
		}
		owner, ownerOK := object["owner"].(map[string]any)
		observer, observerOK := object["observer"].(map[string]any)
		if !ownerOK || !observerOK || !hasExactly(owner, instance) || !hasExactly(observer, instance) {
			return nil, invalid
		}
	}
	var grants []ObservationGrant
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&grants); err != nil {
		return nil, invalid
	}
	return grants, nil
}
