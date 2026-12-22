package node

import (
	"testing"

	"crosssync/internal/ignore"
)

// TestDriftCheckAppliesTheIncludeGate: a folder with an include whitelist
// indexes only matching paths. A file on disk outside the whitelist is not
// indexed BY DESIGN, so it must not be reported as drift ("not in the index").
// The scanner's walk skips it via the include gate; the drift check used to
// check only reserved/transient names and the ignore matcher.
func TestDriftCheckAppliesTheIncludeGate(t *testing.T) {
	root := t.TempDir()
	n := chunkTestNode(t, 1, "a", root, t.TempDir())
	f := n.Folders["data"]
	f.Scanner.SetSettleScans(1)

	inc, err := ignore.Parse([]string{"*.txt"})
	if err != nil {
		t.Fatal(err)
	}
	f.Engine.Include = inc
	f.Scanner.SetInclude(inc)

	writeAt(t, root, "keep.txt", "inside the whitelist")
	writeAt(t, root, "drop.bin", "outside the whitelist")
	mustScan(t, n)

	rep, err := n.CheckDrift("data")
	if err != nil {
		t.Fatal(err)
	}
	if rep.UnknownCount != 0 {
		t.Fatalf("drift reports the include-excluded file: unknown=%d %v", rep.UnknownCount, rep.Unknown)
	}
	if rep.OnDisk != 1 || rep.Indexed != 1 {
		t.Fatalf("on disk %d / indexed %d, want 1/1 (only keep.txt)", rep.OnDisk, rep.Indexed)
	}
}
