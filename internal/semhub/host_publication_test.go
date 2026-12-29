package semhub

import (
	"errors"
	"testing"
)

func TestCommitWithPublicationRefusalKeepsSnapshotAndCursor(t *testing.T) {
	hub := newTestHub(t)
	const home = "asset:a"
	mustDeclare(t, hub, home, "source:a", "driver-a", nil)
	handle := admitLegacy(t, hub, "source:a", "driver-a", "epoch:a", 1)
	mustPublish(t, hub, handle, home, "fam", 1, 1)
	before, err := hub.Inspect(home)
	if err != nil {
		t.Fatal(err)
	}
	cursor := hub.Cursor()
	tx, err := hub.Begin(handle, home)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Abort()
	if _, _, err := tx.Apply(testBatch(t, tx, "fam", 2, 2), testMono(2)); err != nil {
		t.Fatal(err)
	}
	refusal := errors.New("host store refused")
	if outcome, err := tx.CommitWithPublication(func() error { return refusal }); outcome != "" || !errors.Is(err, refusal) {
		t.Fatalf("commit outcome=%v error=%v", outcome, err)
	}
	after, err := hub.Inspect(home)
	if err != nil {
		t.Fatal(err)
	}
	if after.Snapshot.SnapshotID != before.Snapshot.SnapshotID || hub.Cursor() != cursor {
		t.Fatal("external refusal changed the snapshot or cursor")
	}
	mustPublish(t, hub, handle, home, "fam", 2, 2)
}
