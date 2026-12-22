package node

import "testing"

// TestRefreshPendingStatsSkipsPausedFolders: the 5 s pending refresher must
// not build a paused folder's pending lists — it neither scans nor syncs, and
// after a restart that build is a whole-index walk (1.06M rows on Assets,
// tens of seconds on the refresher, seen in the 0.1.257 post-restart dumps).
// Resume's own round rebuilds them.
func TestRefreshPendingStatsSkipsPausedFolders(t *testing.T) {
	root := t.TempDir()
	n := chunkTestNode(t, 1, "a", root, t.TempDir())
	f := n.Folders["data"]
	if err := n.SetFolderPaused("data", true); err != nil {
		t.Fatal(err)
	}
	n.RefreshPendingStats()
	if got := f.Engine.PendingRefreshedAt(); got != 0 {
		t.Fatalf("a paused folder's pending stats were refreshed (stamp %d), want untouched", got)
	}
	if err := n.SetFolderPaused("data", false); err != nil {
		t.Fatal(err)
	}
	n.RefreshPendingStats()
	if f.Engine.PendingRefreshedAt() == 0 {
		t.Fatal("an unpaused folder's pending stats were not refreshed")
	}
}
