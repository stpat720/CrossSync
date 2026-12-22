package node

import (
	"testing"
	"time"

	"crosssync/internal/events"
)

// TestResolvingAConflictCopyClearsItsEvent: the open conflict event carries the
// ORIGINAL path ("dir/a.txt"), while the copy is named
// "dir/a.sync-conflict-<stamp>-1.txt" (the stamp goes BEFORE the extension).
// RemoveConflict cut the name at ".sync-conflict" -> "dir/a", matched no event
// and left the 2 conflict events red after the copies were resolved live.
func TestResolvingAConflictCopyClearsItsEvent(t *testing.T) {
	root := t.TempDir()
	n := chunkTestNode(t, 1, "a", root, t.TempDir())
	f := n.Folders["data"]
	f.Scanner.SetSettleScans(1)

	writeAt(t, root, "dir/a.txt", "the winner")
	writeAt(t, root, "dir/a.sync-conflict-20240101-000000-1.txt", "the copy")
	mustScan(t, n)

	if _, err := n.Events.Record(&events.Event{
		TS: time.Now(), Folder: "data", Path: "dir/a.txt",
		Category: events.CatConflict, Severity: events.SevWarn,
		Reason: "concurrent edit: conflict copy created",
	}); err != nil {
		t.Fatal(err)
	}

	if err := n.RemoveConflict("data", "dir/a.sync-conflict-20240101-000000-1.txt"); err != nil {
		t.Fatal(err)
	}
	evs, err := n.Events.Query(events.Filter{Folder: "data", Path: "dir/a.txt", Category: events.CatConflict, OpenOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 0 {
		t.Fatalf("conflict event for dir/a.txt still open after the copy was resolved: %+v", evs)
	}
}
