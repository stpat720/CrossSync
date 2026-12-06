package scanner

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"crosssync/internal/ignore"
	"crosssync/internal/index"
)

// TestWalkPoolSandbox runs the pool against a synthetic tree shaped like the live
// folder — many directories, many files, an empty index (a building pass) — and
// compares it with the sequential walk. It exists because the pool passed every
// small test and then wedged the live walk at 28k of 1.17M entries: the fault only
// appears at scale, so the reproduction has to be at scale.
func TestWalkPoolSandbox(t *testing.T) {
	const dirs, perDir = 60, 200
	root := t.TempDir()
	for d := 0; d < dirs; d++ {
		dir := filepath.Join(root, fmt.Sprintf("d%02d", d))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		for f := 0; f < perDir; f++ {
			p := filepath.Join(dir, fmt.Sprintf("f%04d.bin", f))
			if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
	run := func(workers int) ([]string, time.Duration) {
		ix, err := index.Open(filepath.Join(t.TempDir(), "data.db"), "f")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = ix.Close() }()
		s := New(root, ix, &ignore.Matcher{})
		s.SetSettleScans(1)
		s.SetWalkWorkers(workers)
		start := time.Now()
		changes, err := s.Scan()
		took := time.Since(start)
		if err != nil {
			t.Fatalf("workers=%d: %v", workers, err)
		}
		var names []string
		for _, c := range changes {
			if c.Info != nil && !c.Info.Deleted {
				names = append(names, c.Info.Name)
			}
		}
		sort.Strings(names)
		return names, took
	}
	seqNames, seqDur := run(1)
	parNames, parDur := run(4)
	t.Logf("sequential: %d entries in %s (%.0f/s)", len(seqNames), seqDur.Round(time.Millisecond), float64(len(seqNames))/seqDur.Seconds())
	t.Logf("pool(4):    %d entries in %s (%.0f/s)", len(parNames), parDur.Round(time.Millisecond), float64(len(parNames))/parDur.Seconds())
	if want := dirs*perDir + dirs; len(seqNames) != want {
		t.Fatalf("sequential saw %d entries, want %d", len(seqNames), want)
	}
	if len(parNames) != len(seqNames) {
		t.Fatalf("pool saw %d entries, sequential %d", len(parNames), len(seqNames))
	}
	for i := range seqNames {
		if seqNames[i] != parNames[i] {
			t.Fatalf("entry %d differs: seq %q par %q", i, seqNames[i], parNames[i])
		}
	}
}
