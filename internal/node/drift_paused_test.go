package node

import (
	"testing"
)

// TestRunMaintenanceSkipsDriftCheckForPausedFolders: a paused folder is not
// scanned, so its index legitimately stops tracking the disk. RunMaintenance
// must not drift-walk it: live, the boot maintenance walk of the paused
// 1.06M-entry Assets folder held f.mu for ~35 s (whole-tree filepath.WalkDir
// under a writer lock) and delayed a resume's first pass by that much, then
// raised "index and disk disagree" for staleness the operator asked for.
func TestRunMaintenanceSkipsDriftCheckForPausedFolders(t *testing.T) {
	root := t.TempDir()
	n := chunkTestNode(t, 1, "a", root, t.TempDir())

	if err := n.SetFolderPaused("data", true); err != nil {
		t.Fatal(err)
	}
	// A file the index does not know about: a drift check on an unpaused folder
	// would report it as unknown; on a paused one it must not even look.
	writeAt(t, root, "unindexed.bin", "not in the index")

	if _, err := n.RunMaintenance(); err != nil {
		t.Fatalf("RunMaintenance: %v", err)
	}
	if m, u := n.FolderDrift("data"); m != 0 || u != 0 {
		t.Fatalf("a paused folder was drift-checked: missing=%d unknown=%d, want 0/0", m, u)
	}

	// Unpaused, the same maintenance run does check it.
	if err := n.SetFolderPaused("data", false); err != nil {
		t.Fatal(err)
	}
	if _, err := n.RunMaintenance(); err != nil {
		t.Fatalf("RunMaintenance: %v", err)
	}
	if m, u := n.FolderDrift("data"); m != 0 || u != 1 {
		t.Fatalf("an unpaused folder was not drift-checked: missing=%d unknown=%d, want 0/1", m, u)
	}
}

// TestCheckDriftTakesNoExclusiveLock: the drift check is read-only, so it must
// not hold the folder's write lock for its whole-tree walk — a concurrent
// reader (a scan start, a status write) has to get through.
func TestCheckDriftTakesNoExclusiveLock(t *testing.T) {
	root := t.TempDir()
	n := chunkTestNode(t, 1, "a", root, t.TempDir())
	writeAt(t, root, "a.bin", "x")
	mustScan(t, n)

	f := n.Folders["data"]
	// Hold a write lock, then run the check in the background: it must block on
	// the lock (structural change safety) and start only once it is released.
	// With a writer lock of its own this would deadlock; with RLock it runs
	// once the writer is done.
	f.mu.Lock()
	done := make(chan error, 1)
	go func() {
		_, err := n.CheckDrift("data")
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
		t.Fatal("CheckDrift ran while the folder write lock was held")
	default:
	}
	f.mu.Unlock()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
