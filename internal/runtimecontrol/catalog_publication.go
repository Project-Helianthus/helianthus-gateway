package runtimecontrol

import "sync/atomic"

type catalogPublication struct {
	*Catalog
	changed chan struct{}
}

// catalogCache publishes the snapshot and signal together, including views
// that do not append events. The service serializes writers with viewMu.
type catalogCache struct {
	current atomic.Pointer[catalogPublication]
	closed  bool
}

func (c *catalogCache) Load() *Catalog {
	if view := c.current.Load(); view != nil {
		return view.Catalog
	}
	return nil
}

func (c *catalogCache) Store(view *Catalog) {
	next := &catalogPublication{Catalog: view}
	if !c.closed {
		next.changed = make(chan struct{})
	}
	if prior := c.current.Swap(next); prior != nil && prior.changed != nil {
		close(prior.changed)
	}
}

func (c *catalogCache) close() {
	c.closed = true
	if prior := c.current.Load(); prior != nil && prior.changed != nil {
		c.current.Store(&catalogPublication{Catalog: prior.Catalog})
		close(prior.changed)
	}
}

// WatchCatalog returns a detached snapshot and a signal closed after the next
// publication or at shutdown. After shutdown the signal is nil.
func (s *Service) WatchCatalog() (Catalog, <-chan struct{}) {
	if view := s.view.current.Load(); view != nil {
		return copyCatalog(view.Catalog), view.changed
	}
	return Catalog{}, nil
}
