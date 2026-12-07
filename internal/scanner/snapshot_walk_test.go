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

// TestSnapshotLookupsMatchQueryLookups is the gate for the snapshot path: a full walk
// answered from one row snapshot must report exactly the change set the query-per-
// entry walk reports. Anything else means a file has been silently misjudged.
func TestSnapshotLookupsMatchQueryLookups(t *testing.T) {
	const dirs, per = 20, 40

	run := func(snapshot bool) ([]string, time.Duration) {
		// Each run gets its OWN tree: sharing one made the second run's "new" file
		// already present, so it measured a rewrite instead of an add.
		root := t.TempDir()
		buildTree(t, root, dirs, per)
		ix, err := index.Open(filepath.Join(t.TempDir(), "f.db"), "f")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = ix.Close() }()
		s := New(root, ix, &ignore.Matcher{})
		s.SetSettleScans(1)
		s.SetWalkWorkers(1)
		s.SetSnapshotLookups(snapshot)
		// First pass indexes everything, then apply so the second pass meets a full
		// index (the case the snapshot exists for).
		first, err := s.Scan()
		if err != nil {
			t.Fatal(err)
		}
		for _, c := range first {
			if c.Info != nil {
				if err := ix.Put(c.Info); err != nil {
					t.Fatal(err)
				}
			}
		}
		// Change one file's content and add one.
		if err := os.WriteFile(filepath.Join(root, "d03", "f0007.bin"), []byte("changed-content"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, "d05", "brand-new.bin"), []byte("new"), 0o644); err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		changes, err := s.Scan()
		took := time.Since(start)
		if err != nil {
			t.Fatal(err)
		}
		var names []string
		for _, c := range changes {
			if c.Info != nil {
				names = append(names, fmt.Sprintf("%d|%s", c.Kind, c.Info.Name))
			}
		}
		sort.Strings(names)
		return names, took
	}

	q, dq := run(false)
	sn, ds := run(true)
	t.Logf("query lookups: %d changes in %s", len(q), dq.Round(time.Millisecond))
	t.Logf("snapshot:      %d changes in %s", len(sn), ds.Round(time.Millisecond))
	t.Logf("q=%v", q)
	t.Logf("sn=%v", sn)
	if len(q) != len(sn) {
		t.Fatalf("change sets differ in size: query=%d snapshot=%d\nq=%v\ns=%v", len(q), len(sn), q, sn)
	}
	for i := range q {
		if q[i] != sn[i] {
			t.Fatalf("entry %d differs: query %q, snapshot %q", i, q[i], sn[i])
		}
	}
	// The changed file must be reported as modified — the whole point of keeping the
	// per-entry stat.
	found := false
	for _, n := range sn {
		if n == fmt.Sprintf("%d|d03/f0007.bin", Modified) {
			found = true
		}
	}
	if !found {
		t.Fatalf("a rewritten file was not reported as modified: %v", sn)
	}
}
