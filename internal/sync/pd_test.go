package sync

import (
	"testing"

	"crosssync/internal/index"
)

// The live pair showed 527 pending deletions while the session applied them one
// per round, so this pins that PendingDeletions() agrees with the index walk it
// replaced.
func TestPendingDeletionsFromCache(t *testing.T) {
	n := newNode(t, 1, "f", "conflict-copy", nil)
	for _, name := range []string{"pd/a.bin", "pd/b.bin", "pd/c.bin"} {
		n.writeFile(t, name, "x"+name)
	}
	n.scanAndApply(t)
	n.engine.SetInFlight(nil)
	aFi, _, _ := n.ix.Get("pd/a.bin")
	bFi, _, _ := n.ix.Get("pd/b.bin")
	n.engine.SetPeerIndex(2, []*index.FileInfo{
		{Name: "pd/a.bin", Type: index.TypeFile, Deleted: true, Version: aFi.Version.Bump(1).Bump(2)},
		{Name: "pd/b.bin", Type: index.TypeFile, Deleted: true, Version: bFi.Version.Bump(1).Bump(2)},
	}, false)
	got, err := n.engine.PendingDeletions()
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("PendingDeletions = %v, want 2 names", got)
	}
}
