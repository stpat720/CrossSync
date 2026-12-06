package scanner

import (
	"fmt"
	"sort"
	"testing"

	"crosssync/internal/ignore"
)

// TestParallelWalkMatchesSequential is the acceptance test for the worker pool:
// the same tree must produce the same change set with 1 worker and with 8. Any
// entry a worker misses becomes a deletion on the peer, so "roughly the same" is
// not good enough.
func TestParallelWalkMatchesSequential(t *testing.T) {
	build := func(t *testing.T) (string, func(workers int) []string) {
		root, ix := setup(t)
		for i := 0; i < 6; i++ {
			for j := 0; j < 5; j++ {
				writeFile(t, root, fmt.Sprintf("d%d/s%d/f%d.bin", i, j, j), fmt.Sprintf("c-%d-%d", i, j))
			}
			writeFile(t, root, fmt.Sprintf("d%d/top.bin", i), "top")
		}
		writeFile(t, root, "rootfile.bin", "root")
		return root, func(workers int) []string {
			s := New(root, ix, &ignore.Matcher{})
			s.SetWalkWorkers(workers)
			changes, err := s.Scan()
			if err != nil {
				t.Fatal(err)
			}
			var names []string
			for _, c := range changes {
				if c.Info != nil && !c.Info.Deleted {
					names = append(names, fmt.Sprintf("%d|%s", c.Kind, c.Info.Name))
				}
			}
			sort.Strings(names)
			return names
		}
	}

	_, run := build(t)
	seq := run(1)
	par := run(8)
	if len(seq) != len(par) {
		t.Fatalf("sequential reported %d entries, parallel %d", len(seq), len(par))
	}
	for i := range seq {
		if seq[i] != par[i] {
			t.Fatalf("entry %d differs: sequential %q, parallel %q", i, seq[i], par[i])
		}
	}
	if len(seq) < 30 {
		t.Fatalf("expected the whole tree, got %d entries", len(seq))
	}
}

// TestScopeNamingASingleFileWithWorkers is the regression for the pool's first
// real bug: a scope entry may be a FILE (a watcher event for one saved file), and
// splitting it with os.ReadDir returns ENOTDIR — so the scoped pass failed with
// "not a directory" instead of scanning. Only a directory may be split.
func TestScopeNamingASingleFileWithWorkers(t *testing.T) {
	root, ix := setup(t)
	writeFile(t, root, "dir/file.bin", "content")
	s := New(root, ix, &ignore.Matcher{})
	s.SetWalkWorkers(8)
	s.SetSettleScans(1) // the stability gate is a different test's subject
	changes, err := s.ScanScope([]string{"dir/file.bin"})
	if err != nil {
		t.Fatalf("scoped pass over a file path: %v", err)
	}
	found := false
	for _, c := range changes {
		if c.Info != nil && c.Info.Name == "dir/file.bin" {
			found = true
		}
	}
	if !found {
		t.Fatalf("file named by the scope was not scanned: %v", changes)
	}
}
