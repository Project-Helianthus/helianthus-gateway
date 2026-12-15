package runtimecontrol

import (
	"context"
	"slices"
	"testing"

	"github.com/Project-Helianthus/helianthus-gateway/internal/drivermanager"
	"github.com/Project-Helianthus/helianthus-gateway/internal/runtimestate"
)

func TestWatchCatalogSignalsEventlessPublications(t *testing.T) {
	const id = "fam.alpha"
	for _, name := range []string{"initial", "withheld"} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t, svcOpts{
				drivers: []runtimestate.ControlDriverConfig{{DriverID: id}},
				state: controlState(7, 11, map[string]string{
					id: recordJSON(DesiredStopped, 7, 0, ""),
				}, ""),
				noStart: true,
				wrap: func(store Store) Store {
					if name == "withheld" {
						return roStore{store}
					}
					return store
				},
			})
			ctx := deadlineCtx(t)
			stored, err := f.ms.Catalog()
			if err != nil {
				t.Fatal(err)
			}
			before, changed := f.svc.WatchCatalog()
			eventChanged := f.svc.EventNotify()
			if len(before.Drivers) != 0 || changed == nil {
				t.Fatalf("initial catalog = %+v, signal %v", before, changed)
			}
			err = f.svc.Start(ctx)
			wantRevision := stored.CatalogRevision + 1
			wantState := drivermanager.ObservedDisabled
			if name == "withheld" {
				refusalOf(t, err, RefusalFailedPrecondition, 3)
				wantRevision = stored.CatalogRevision
				wantState = drivermanager.ObservedFailed
			} else if err != nil {
				t.Fatal(err)
			}
			requireCatalogSignal(t, ctx, changed)
			after, next := f.svc.WatchCatalog()
			if after.Revision != wantRevision || after.EventCursor != before.EventCursor || len(after.Drivers) != 1 ||
				after.Drivers[0].ObservedState != wantState || after.Drivers[0].DesiredRevision != 7 ||
				after.Drivers[0].Revision != after.Revision || next == nil || next == changed {
				t.Fatalf("catalog after eventless %s publication = %+v, signal %v", name, after, next)
			}
			select {
			case <-eventChanged:
				t.Fatal("eventless publication woke an event waiter")
			default:
			}

			after.Drivers[0].DriverID = "tampered"
			check, sameSignal := f.svc.WatchCatalog()
			if sameSignal != next || check.Drivers[0].DriverID != id {
				t.Fatal("a read changed the publication or its signal")
			}
			f.svc.Close()
			requireCatalogSignal(t, ctx, next)
			final, closed := f.svc.WatchCatalog()
			if closed != nil || final.Revision != check.Revision || final.EventCursor != check.EventCursor ||
				!slices.Equal(final.Drivers, check.Drivers) {
				t.Fatalf("shutdown changed the final view: %+v / %+v, signal %v", check, final, closed)
			}
		})
	}
}

func TestWatchCatalogSignalsEventlessRetry(t *testing.T) {
	const id = "fam.alpha"
	f := newFixture(t, svcOpts{drivers: []runtimestate.ControlDriverConfig{{DriverID: id}}})
	ctx := deadlineCtx(t)
	before, changed := f.svc.WatchCatalog()
	eventChanged := f.svc.EventNotify()
	f.svc.deferPublication(nil)
	requireCatalogSignal(t, ctx, changed)
	after, next := f.svc.WatchCatalog()
	if after.Revision <= before.Revision || after.EventCursor != before.EventCursor || len(after.Drivers) != 1 ||
		after.Drivers[0].DesiredRevision != before.Drivers[0].DesiredRevision || next == nil || next == changed {
		t.Fatalf("eventless retry did not publish an advanced catalog: %+v -> %+v", before, after)
	}
	select {
	case <-eventChanged:
		t.Fatal("eventless retry woke an event waiter")
	default:
	}
}

func requireCatalogSignal(t *testing.T, ctx context.Context, signal <-chan struct{}) {
	t.Helper()
	select {
	case <-signal:
	case <-ctx.Done():
		t.Fatal("catalog publication did not close its signal")
	}
}
