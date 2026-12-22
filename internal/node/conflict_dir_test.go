package node

import (
	"os"
	"path/filepath"
	"testing"
)

// TestRemoveConflictRemovesAConflictDirectoryTree: a conflict copy can be a
// DIRECTORY. The Assets share carried nested
// testdata.sync-conflict-.../...sync-conflict-.../p6 trees that no API could
// delete (os.Remove only takes an empty directory) and that NAS-02 could never
// create (file name too long) — so they held the round at 76/81 forever.
// Resolving the conflict must remove the whole tree from disk AND tombstone
// every entry under it (deepest first), so the deletion reaches the peers.
func TestRemoveConflictRemovesAConflictDirectoryTree(t *testing.T) {
	root := t.TempDir()
	n := chunkTestNode(t, 1, "a", root, t.TempDir())
	f := n.Folders["data"]
	f.Scanner.SetSettleScans(1)

	top := "testdata.sync-conflict-19700101-000000-1.sync-conflict-19700101-000000-1"
	subs := []string{"p6/moves", "r1201-002621/p4/conflict"}
	for _, d := range subs {
		if err := os.MkdirAll(filepath.Join(root, filepath.FromSlash(top+"/"+d)), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	writeAt(t, root, "keep.txt", "the winner")
	mustScan(t, n)

	tree := []string{top, top + "/p6", top + "/p6/moves",
		top + "/r1201-002621", top + "/r1201-002621/p4", top + "/r1201-002621/p4/conflict"}
	for _, name := range tree {
		fi, ok, err := f.Ix.Get(name)
		if err != nil || !ok || fi.Deleted {
			t.Fatalf("precondition: %q not a live index entry (ok=%v err=%v)", name, ok, err)
		}
	}

	if err := n.RemoveConflict("data", top); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(root, filepath.FromSlash(top))); !os.IsNotExist(err) {
		t.Fatalf("the conflict directory tree is still on disk (err=%v)", err)
	}
	for _, name := range tree {
		fi, ok, err := f.Ix.Get(name)
		if err != nil || !ok || !fi.Deleted {
			t.Fatalf("after RemoveConflict %q is not tombstoned (ok=%v deleted=%v err=%v)", name, ok, ok && fi.Deleted, err)
		}
	}
	if fi, ok, err := f.Ix.Get("keep.txt"); err != nil || !ok || fi.Deleted {
		t.Fatalf("the winner keep.txt was disturbed (ok=%v err=%v)", ok, err)
	}
}
