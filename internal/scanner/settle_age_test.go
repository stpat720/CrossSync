package scanner

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"crosssync/internal/ignore"
)

// TestSettlePromotesAgingFileOnFirstSight pins the fix for a measured latency
// hole: a bulk import (a restored backup, an rsync -a tree, a render output
// folder) used to need TWO scoped passes before any file appeared, because the
// gate counted observations instead of looking at the file. 500 files written
// with an old mtime took ~5 minutes to index; the walk was not involved and the
// files had not been touched since.
//
// The safety property is unchanged: a file being written carries a FRESH mtime
// (the writer stamps it), so it is still held until it goes quiet. What changed
// is that "quiet" is now also decided by the file's own age, not only by how
// many times we happened to look at it.
func TestSettlePromotesAgingFileOnFirstSight(t *testing.T) {
	root, ix := setup(t)
	writeFile(t, root, "imported.bin", "restored from an old backup")

	// The shape of every bulk import: content arrives with its ORIGINAL mtime.
	old := time.Now().Add(-time.Hour)
	if err := os.Chtimes(filepath.Join(root, "imported.bin"), old, old); err != nil {
		t.Fatal(err)
	}

	s := New(root, ix, &ignore.Matcher{})
	s.SetClock(func() int64 { return time.Now().Unix() })
	s.SetDeletionScans(1)

	changes, err := s.Scan()
	if err != nil {
		t.Fatal(err)
	}
	if kindOf(changes, "imported.bin") == -1 {
		t.Fatalf("a file whose mtime is an hour old must be eligible on the first observation, got %+v", changes)
	}
}

// TestSettleStillHoldsAFreshFile is the other half of the same contract: the
// age test must not weaken the guarantee for the case it exists to protect.
func TestSettleStillHoldsAFreshFile(t *testing.T) {
	root, ix := setup(t)
	writeFile(t, root, "copy-in-progress.bin", "partial")

	s := New(root, ix, &ignore.Matcher{})
	s.SetClock(func() int64 { return time.Now().Unix() })
	s.SetDeletionScans(1)

	changes, err := s.Scan()
	if err != nil {
		t.Fatal(err)
	}
	if kindOf(changes, "copy-in-progress.bin") != -1 {
		t.Fatalf("a file written just now must still be withheld, got %+v", changes)
	}
}
