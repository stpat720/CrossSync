package node

import (
	"strings"
	"testing"

	"crosssync/internal/events"
)

// openDriftEvents counts the OPEN warn "index and disk disagree" records.
func openDriftEvents(t *testing.T, n *Node) int {
	t.Helper()
	evs, err := n.Events.Query(events.Filter{Folder: "data", Category: events.CatSystem, OpenOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	open := 0
	for _, e := range evs {
		if strings.HasPrefix(e.Reason, "index and disk disagree") && e.Severity >= events.SevWarn {
			open++
		}
	}
	return open
}

// TestDriftRecorderKeepsOneOpenEventAndClearsItWhenClean: a drift condition is
// ONE open event, always the latest observation — repeated dirty checks replace
// it instead of stacking, and the first clean check auto-resolves it. Before
// this, every check appended another open record and only a clean check cleared
// them, so Tower's Assets folder carried 64 open copies of a condition the
// operator had already fixed and a manual check showed gone (drift 0/0).
func TestDriftRecorderKeepsOneOpenEventAndClearsItWhenClean(t *testing.T) {
	root := t.TempDir()
	n := chunkTestNode(t, 1, "a", root, t.TempDir())
	n.Folders["data"].Scanner.SetSettleScans(1)

	writeAt(t, root, "keep.txt", "in the index")
	mustScan(t, n)

	// A file on disk the index has not seen: drift.
	writeAt(t, root, "extra.txt", "not indexed yet")
	for i := 0; i < 3; i++ {
		rep, err := n.CheckDrift("data")
		if err != nil {
			t.Fatal(err)
		}
		if rep.MissingCount+rep.UnknownCount == 0 {
			t.Fatalf("check %d: no drift reported for an unindexed file on disk", i)
		}
		n.RecordDrift(rep)
	}
	if got := openDriftEvents(t, n); got != 1 {
		t.Fatalf("after 3 dirty drift checks: %d open drift events, want 1", got)
	}

	// Index it: the next check is clean and clears the open condition.
	mustScan(t, n)
	rep, err := n.CheckDrift("data")
	if err != nil {
		t.Fatal(err)
	}
	if rep.MissingCount+rep.UnknownCount != 0 {
		t.Fatalf("drift after the scan: missing=%d unknown=%d, want 0/0", rep.MissingCount, rep.UnknownCount)
	}
	n.RecordDrift(rep)
	if got := openDriftEvents(t, n); got != 0 {
		t.Fatalf("after a clean drift check: %d open drift events, want 0", got)
	}
	// The cleared records are auto-resolved history, not deleted.
	all, err := n.Events.Query(events.Filter{Folder: "data", Category: events.CatSystem})
	if err != nil {
		t.Fatal(err)
	}
	resolved := 0
	for _, e := range all {
		if strings.HasPrefix(e.Reason, "index and disk disagree") && e.Resolution == events.ResAutoResolved {
			resolved++
		}
	}
	if resolved != 3 {
		t.Fatalf("%d auto-resolved drift events, want 3", resolved)
	}
}
