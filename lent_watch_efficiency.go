package ebusgateway

import "encoding/json"

type lentWatchKey struct {
	CanonicalText string      `json:"Canonical"`
	FamilyName    WatchFamily `json:"Family"`
}

func (key *lentWatchKey) Canonical() string   { return key.CanonicalText }
func (key *lentWatchKey) String() string      { return key.CanonicalText }
func (key *lentWatchKey) Family() WatchFamily { return key.FamilyName }

func (key *lentWatchKey) watchKey() WatchKey {
	if key == nil {
		return nil
	}
	return key
}

type lentWatchDescriptor struct {
	WatchDescriptor
	Key *lentWatchKey
}

func (descriptor lentWatchDescriptor) watchDescriptor() WatchDescriptor {
	descriptor.WatchDescriptor.Key = descriptor.Key.watchKey()
	return descriptor.WatchDescriptor
}

// ObserveLentWatchRead decodes a read document and reports the event.
func ObserveLentWatchRead(observer WatchEfficiencyObserver, doc []byte) error {
	var decoded struct {
		WatchEfficiencyReadEvent
		Key        *lentWatchKey
		Descriptor lentWatchDescriptor
	}
	if err := json.Unmarshal(doc, &decoded); err != nil {
		return err
	}
	event := decoded.WatchEfficiencyReadEvent
	event.Key = decoded.Key.watchKey()
	event.Descriptor = decoded.Descriptor.watchDescriptor()
	observer.ObserveWatchRead(event)
	return nil
}

// ObserveLentWatchDirectApply decodes a direct-apply document and reports the event.
func ObserveLentWatchDirectApply(observer WatchEfficiencyObserver, doc []byte) error {
	var decoded struct {
		WatchEfficiencyDirectApplyEvent
		Key        *lentWatchKey
		Descriptor lentWatchDescriptor
	}
	if err := json.Unmarshal(doc, &decoded); err != nil {
		return err
	}
	event := decoded.WatchEfficiencyDirectApplyEvent
	event.Key = decoded.Key.watchKey()
	event.Descriptor = decoded.Descriptor.watchDescriptor()
	observer.ObserveWatchDirectApply(event)
	return nil
}
