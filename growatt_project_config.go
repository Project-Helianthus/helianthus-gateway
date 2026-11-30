package ebusgateway

import "time"

type projectDriverOptions struct {
	Enabled                                                          bool
	Interface                                                        string
	StaleAfter                                                       time.Duration
	ProjectCode, Release, NativeProfile, Scope, Bank, NativeContract string
	SourceSelectors, Context                                         string
}
