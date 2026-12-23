package sync

import (
	"testing"

	"crosssync/internal/index"
)

// TestJoinIdenticalSkipsTheScanWhenNothingChanged: JoinIdentical is a pure
// function of (our index, the peer views) and walks the WHOLE index. On the
// live pair a round lands every ~70 s and each one paid that 1.06M-row walk
// even when neither side had moved. A second call with the same inputs must
// not scan; a view change must.
func TestJoinIdenticalSkipsTheScanWhenNothingChanged(t *testing.T) {
	a, b := seedIdenticalPair(t, "same.bin", "identical bytes")

	if n, err := a.engine.JoinIdentical(); err != nil || n == 0 {
		t.Fatalf("first JoinIdentical: joined=%d err=%v, want a join", n, err)
	}
	scans := a.engine.joinScans
	if n, err := a.engine.JoinIdentical(); err != nil || n != 0 {
		t.Fatalf("second JoinIdentical: joined=%d err=%v, want 0", n, err)
	}
	if a.engine.joinScans != scans {
		t.Fatalf("JoinIdentical re-walked the index with nothing changed (scans %d -> %d)", scans, a.engine.joinScans)
	}

	a.engine.SetPeerIndex(2, []*index.FileInfo{b.entry(t, "same.bin").Clone()}, true)
	if _, err := a.engine.JoinIdentical(); err != nil {
		t.Fatal(err)
	}
	if a.engine.joinScans != scans+1 {
		t.Fatalf("a view change did not trigger a rescan (scans %d, want %d)", a.engine.joinScans, scans+1)
	}
}
