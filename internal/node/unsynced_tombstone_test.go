package node

import (
	"testing"
	"time"

	"crosssync/internal/events"
	"crosssync/internal/index"
)

// TestUnsyncedEventAutoResolvesWhenThePeerNoLongerHoldsThePath: a path whose
// mkdir failed on this node (ENAMETOOLONG: the nested testdata.sync-conflict
// directories) was never indexed here, so it is absent from our index. Once
// the source node deletes it, no authoritative peer view holds it live any
// more — the "cannot apply" event has outlived its condition and must resolve
// itself. The source's tombstone is NOT required (and in practice is already
// pruned: Tower prunes tombstones as soon as every peer's delta marker passes
// them). Before this, the only absent-path exit was a peer-confirmed "no such
// file", so the 5 events stayed open (and the attention badge red) forever.
func TestUnsyncedEventAutoResolvesWhenThePeerNoLongerHoldsThePath(t *testing.T) {
	root := t.TempDir()
	n := chunkTestNode(t, 1, "a", root, t.TempDir())
	f := n.Folders["data"]
	const p = "testdata.sync-conflict-x.sync-conflict-y/p6/moves"

	openUnsynced := func() int {
		t.Helper()
		evs, err := n.Events.Query(events.Filter{Folder: "data", Category: events.CatUnsynced, OpenOnly: true})
		if err != nil {
			t.Fatal(err)
		}
		return len(evs)
	}

	// The peer's view holds the directory live; this node could not create it.
	f.Engine.SetPeerIndex(2, []*index.FileInfo{{Name: p, Type: index.TypeDirectory}}, false)
	f.Engine.EndPeerViewExchange(2)
	if _, err := n.Events.Record(&events.Event{
		TS: time.Now(), Folder: "data", Path: p, Category: events.CatUnsynced, Severity: events.SevWarn,
		// The stored (truncated) wording of the live records: the error tail is cut.
		Reason: "cannot apply: mkdir /mnt/user/assets/" + p,
	}); err != nil {
		t.Fatal(err)
	}

	n.reconcileUnsynced("data")
	if got := openUnsynced(); got != 1 {
		t.Fatalf("while the peer still holds the path live: %d open unsynced events, want 1", got)
	}

	// The source deletes the directory; its tombstone is pruned before we look.
	f.Engine.SetPeerIndex(2, []*index.FileInfo{{Name: p, Type: index.TypeDirectory, Deleted: true}}, true)
	f.Engine.SetPeerIndex(2, []*index.FileInfo{}, false) // tombstone gone: view no longer lists it

	n.reconcileUnsynced("data")
	if got := openUnsynced(); got != 0 {
		t.Fatalf("after the peer tombstoned the path: %d open unsynced events, want 0", got)
	}
}
