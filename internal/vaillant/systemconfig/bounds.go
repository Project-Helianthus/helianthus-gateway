package systemconfig

// ConfigBound is the active write bound of one config field, as the driver
// resolved and published it.
type ConfigBound struct {
	// ControllerAddress names the native target of the bound. Zero means that
	// the driver supplied no target.
	ControllerAddress          byte                  `json:"-"`
	ControllerRegistryIdentity BoundRegistryIdentity `json:"-"`
	MinC                       float64
	MaxC                       float64
	Source                     string
	// Reason is empty for a controller-profile bound; for the unmatched policy
	// it names why no profile bound applies.
	Reason string
	// Profile names the matched controller identity (EID/software/hardware/API
	// version.revision); empty for the unmatched policy.
	Profile string
	// NarrowedOnly means profile evidence can only narrow the conservative
	// policy window, even when the effective endpoints are unchanged.
	NarrowedOnly bool
}

// BoundRegistryIdentity retains internal registry provenance, including the
// observation generation that fences qualification changes between publications.
// It is never projected onto public surfaces.
type BoundRegistryIdentity struct {
	Valid                                                    bool
	Address                                                  byte
	Generation                                               uint64
	Manufacturer, DeviceID, SoftwareVersion, HardwareVersion string
	SerialNumber, MacAddress                                 string
}
