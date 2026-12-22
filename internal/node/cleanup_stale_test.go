package node

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

// TestCleanupStaleTempsSkipsPausedFolders: the boot orphan sweep walks every
// folder's whole tree for .sfx-* temps. A paused folder is neither scanned nor
// transferred, so sweeping it walks a parked share for nothing — skip it, and
// sweep it on the next boot after a resume.
func TestCleanupStaleTempsSkipsPausedFolders(t *testing.T) {
	root := t.TempDir()
	n := chunkTestNode(t, 1, "a", root, t.TempDir())
	orphan := filepath.Join(root, "sub", ".sfx-0123456789abcdef.part")
	if err := os.MkdirAll(filepath.Dir(orphan), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(orphan, []byte("partial"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := n.SetFolderPaused("data", true); err != nil {
		t.Fatal(err)
	}
	if cnt, err := n.CleanupStaleTemps(); err != nil || cnt != 0 {
		t.Fatalf("paused folder swept: count=%d err=%v, want 0/nil", cnt, err)
	}
	if _, err := os.Stat(orphan); err != nil {
		t.Fatalf("a paused folder's temp was removed: %v", err)
	}
	if err := n.SetFolderPaused("data", false); err != nil {
		t.Fatal(err)
	}
	if cnt, err := n.CleanupStaleTemps(); err != nil || cnt != 1 {
		t.Fatalf("resumed folder not swept: count=%d err=%v, want 1/nil", cnt, err)
	}
	if _, err := os.Stat(orphan); !os.IsNotExist(err) {
		t.Fatalf("orphan temp survived the sweep: %v", err)
	}
}

// TestCleanupStaleTempsDoesNotHoldTheFolderLock: a scan holds f.mu.RLock for
// its whole pass. The sweep (a whole-tree walk) used to take f.mu.Lock, so any
// scan start parked behind it — measured live after a restart: a resume's
// first pass waited 37–52 s at f.mu.RLock while the sweep walked the
// 1.06M-entry Assets folder. With a reader holding the lock the sweep must
// still finish; taking the write lock would block here until the timeout.
func TestCleanupStaleTempsDoesNotHoldTheFolderLock(t *testing.T) {
	root := t.TempDir()
	n := chunkTestNode(t, 1, "a", root, t.TempDir())
	f := n.Folders["data"]

	f.mu.RLock()
	done := make(chan error, 1)
	go func() {
		_, err := n.CleanupStaleTemps()
		done <- err
	}()
	select {
	case err := <-done:
		f.mu.RUnlock()
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		f.mu.RUnlock()
		t.Fatal("CleanupStaleTemps did not finish while a reader held f.mu.RLock (takes the write lock)")
	}
}
