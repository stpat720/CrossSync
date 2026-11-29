package scanner

import (
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"crosssync/internal/ignore"
)

// TestScopedPassWithNoChangesSkipsIndexScan pins the fix for the live stall: a
// watcher-driven pass over a file the sync had just written found nothing
// changed, but still ran detectRenames, which discovers deletions by listing
// the WHOLE index (1.06M rows) and competing with the sync path for SQLite. Each
// applied file triggered one, and the round crawled at ~30 s per file.
//
// A pass that saw nothing and whose scope is a file still on disk cannot hide a
// deletion or a rename, so it must not pay for that scan.
func TestScopedPassWithNoChangesSkipsIndexScan(t *testing.T) {
	root, ix := setup(t)
	writeFile(t, root, "a/one.txt", "1")
	s := New(root, ix, &ignore.Matcher{})
	s.SetSettleScans(1)
	s.SetSettleSeconds(0)
	s.SetDeletionScans(1)
	if changes := gateScan(t, s, ix); len(changes) == 0 {
		t.Fatal("setup scan found nothing")
	}

	var scans atomic.Int64
	renameListHook = func(scoped bool) { scans.Add(1) }
	t.Cleanup(func() { renameListHook = nil })

	changes, err := s.ScanScope([]string{"a/one.txt"})
	if err != nil {
		t.Fatal(err)
	}
	if len(changes) != 0 {
		t.Fatalf("an unchanged file produced %d change(s): %+v", len(changes), changes)
	}
	if got := scans.Load(); got != 0 {
		t.Fatalf("the scoped pass listed the whole index %d time(s) to find nothing; it must skip that scan", got)
	}

	// A full walk still scans (it is the pass that must find deletions).
	if _, err := s.Scan(); err != nil {
		t.Fatal(err)
	}
	if got := scans.Load(); got == 0 {
		t.Fatal("a full walk skipped the deletion scan; it must still run there")
	}
}

// TestScopedPassOnVanishedFileStillDiscoversDeletion is the other half: the
// shortcut must not swallow a deletion. The scope path is gone from disk, so the
// pass takes the full path and the deleted entry is still reported.
func TestScopedPassOnVanishedFileStillDiscoversDeletion(t *testing.T) {
	root, ix := setup(t)
	writeFile(t, root, "a/one.txt", "1")
	writeFile(t, root, "a/two.txt", "2")
	s := New(root, ix, &ignore.Matcher{})
	s.SetSettleScans(1)
	s.SetSettleSeconds(0)
	s.SetDeletionScans(1)
	if changes := gateScan(t, s, ix); len(changes) == 0 {
		t.Fatal("setup scan found nothing")
	}
	if err := os.Remove(filepath.Join(root, "a", "one.txt")); err != nil {
		t.Fatal(err)
	}

	var scans atomic.Int64
	renameListHook = func(scoped bool) { scans.Add(1) }
	t.Cleanup(func() { renameListHook = nil })

	changes, err := s.ScanScope([]string{"a/one.txt"})
	if err != nil {
		t.Fatal(err)
	}
	if kindOf(changes, "a/one.txt") != Deleted {
		t.Fatalf("a vanished scope path was not reported as deleted: %+v", changes)
	}
	if scans.Load() == 0 {
		t.Fatal("a pass whose scope path vanished must run the deletion scan")
	}
}
