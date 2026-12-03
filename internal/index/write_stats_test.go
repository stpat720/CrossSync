package index

import (
	"path/filepath"
	"runtime"
	"testing"
)

// TestWriteStatsCountsTransactions pins the Phase 1 instrument: the plan's target
// is a commit under 20 ms, and the production pair measures 8-11 s per commit —
// a figure that was invisible from outside the daemon and multiplied every
// batch, scan and delete path. The counters must count TRANSACTIONS (a PutBatch
// of many rows is one commit), which is the number the target refers to.
func TestWriteStatsCountsTransactions(t *testing.T) {
	ix, err := Open(filepath.Join(t.TempDir(), "data.db"), "f")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ix.Close() }()

	if n, _, _ := ix.WriteStats(); n != 0 {
		t.Fatalf("fresh index reports %d writes, want 0", n)
	}

	batch := []*FileInfo{
		{Name: "a.bin", Type: TypeFile, Size: 1},
		{Name: "b.bin", Type: TypeFile, Size: 1},
		{Name: "c.bin", Type: TypeFile, Size: 1},
	}
	if err := ix.PutBatch(batch); err != nil {
		t.Fatal(err)
	}
	n, _, _ := ix.WriteStats()
	if n != 1 {
		t.Fatalf("a 3-row PutBatch counted as %d transactions, want 1", n)
	}

	if err := ix.Put(&FileInfo{Name: "d.bin", Type: TypeFile, Size: 1}); err != nil {
		t.Fatal(err)
	}
	n, avgMs, maxMs := ix.WriteStats()
	if n != 2 {
		t.Fatalf("after Put: %d transactions, want 2", n)
	}
	if avgMs == 0 && maxMs == 0 {
		// This Windows dev host's monotonic clock is ~1 ms coarse (a 200k-
		// iteration loop reads 0 ns), so a sub-millisecond commit cannot be
		// resolved here. CI runs on Linux, where the same assertion is enforced
		// and the figure is real.
		if runtime.GOOS == "windows" {
			t.Logf("coarse clock on this host: durations unreadable, transaction counting verified")
			return
		}
		t.Fatalf("durations not recorded: avg=%v max=%v", avgMs, maxMs)
	}
	if maxMs <= 0 || avgMs <= 0 {
		t.Fatalf("durations not recorded: avg=%v max=%v", avgMs, maxMs)
	}
	if maxMs < avgMs {
		t.Fatalf("max (%v) < avg (%v)", maxMs, avgMs)
	}
}
