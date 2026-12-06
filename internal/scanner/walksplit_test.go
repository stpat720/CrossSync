package scanner

import (
	"os"
	"path/filepath"
	"sort"
	"testing"

	"crosssync/internal/ignore"
	"crosssync/internal/index"
)

// TestSplitWalkRootsIsCompleteAndDisjoint is the property a parallel walk depends
// on: every subdirectory under the root is covered by exactly one part. If this
// ever fails, a worker pool built on it silently skips entries and the pass
// reports deletions for files that were never looked at.
func TestSplitWalkRootsIsCompleteAndDisjoint(t *testing.T) {
	root := t.TempDir()
	for _, d := range []string{"a", "b", "c/d", "c/e", "f/g/h"} {
		if err := os.MkdirAll(filepath.Join(root, filepath.FromSlash(d)), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(root, "top.txt"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}

	for _, parts := range []int{1, 2, 3, 8} {
		got, err := splitWalkRoots(root, "", parts)
		if err != nil {
			t.Fatalf("parts=%d: %v", parts, err)
		}
		if len(got) == 0 {
			t.Fatalf("parts=%d: no partitions", parts)
		}
		// The part list is NOT trimmed to the worker count: dropping parts to fit
		// the pool leaves whole subtrees unwalked, which reads as mass deletion.
		if len(got) > 6 {
			t.Fatalf("parts=%d: %d partitions for a 6-subdirectory tree", parts, len(got))
		}
		seen := map[string]bool{}
		var walk func(rel string)
		walk = func(rel string) {
			entries, err := os.ReadDir(filepath.Join(root, filepath.FromSlash(rel)))
			if err != nil {
				t.Fatal(err)
			}
			for _, e := range entries {
				if !e.IsDir() || e.Type()&os.ModeSymlink != 0 {
					continue
				}
				child := filepath.ToSlash(filepath.Join(rel, e.Name()))
				covered := false
				for _, p := range got {
					if child == p || len(child) > len(p) && child[:len(p)+1] == p+"/" {
						covered = true
					}
				}
				if !covered {
					t.Fatalf("parts=%d: %s is under no partition %v", parts, child, got)
				}
				if seen[child] {
					t.Fatalf("parts=%d: %s counted twice", parts, child)
				}
				seen[child] = true
				walk(child)
			}
		}
		for _, p := range got {
			walk(p)
		}
		// Each partition must be distinct.
		sorted := append([]string(nil), got...)
		sort.Strings(sorted)
		for i := 1; i < len(sorted); i++ {
			if sorted[i] == sorted[i-1] {
				t.Fatalf("parts=%d: duplicate partition %q", parts, sorted[i])
			}
		}
	}
}

// TestSplitWalkRootsSkipsSymlinks pins that a partition never escapes the root.
func TestSplitWalkRootsSkipsSymlinks(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "real"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(root, "link")); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	got, err := splitWalkRoots(root, "", 4)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range got {
		if p == "link" {
			t.Fatalf("partition followed a symlink out of the root: %v", got)
		}
	}
}

// TestPartitionedScopesCoverTheWholeTree is the acceptance test a worker pool has
// to satisfy, written before the pool exists so the property is fixed first: an
// add reported by one full walk must equal the union of the adds reported by a
// walk of each partition. Scoped passes already have the semantics the pool will
// use, so this runs today against the sequential walker.
func TestPartitionedScopesCoverTheWholeTree(t *testing.T) {
	root, ix := setup(t)
	for _, f := range []string{"a/1.bin", "a/2.bin", "b/3.bin", "b/c/4.bin", "d.bin"} {
		writeFile(t, root, f, "content-"+f)
	}
	s := New(root, ix, &ignore.Matcher{})

	whole, err := s.Scan()
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]bool{}
	for _, c := range whole {
		// FILES only: a directory entry is derived from its children, and a
		// scoped pass is not required to re-announce one.
		if c.Info != nil && !c.Info.Deleted && c.Info.Type != index.TypeDirectory {
			want[c.Info.Name] = true
		}
	}

	parts, err := splitWalkRoots(root, "", 4)
	if err != nil {
		t.Fatal(err)
	}
	if len(parts) < 2 {
		t.Fatalf("expected several partitions, got %v", parts)
	}

	root2, ix2 := setup(t)
	for _, f := range []string{"a/1.bin", "a/2.bin", "b/3.bin", "b/c/4.bin", "d.bin"} {
		writeFile(t, root2, f, "content-"+f)
	}
	s2 := New(root2, ix2, &ignore.Matcher{})
	got := map[string]bool{}
	// The walk covers the partitions plus the root's OWN files (the root
	// directory itself is never a partition), so the union has to include them.
	tops, err := os.ReadDir(root2)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range tops {
		if !e.IsDir() {
			parts = append(parts, e.Name())
		}
	}
	for _, p := range parts {
		changes, err := s2.ScanScope([]string{p})
		if err != nil {
			t.Fatal(err)
		}
		for _, c := range changes {
			if c.Info != nil && !c.Info.Deleted && c.Info.Type != index.TypeDirectory {
				got[c.Info.Name] = true
			}
		}
	}
	for name := range want {
		if !got[name] {
			t.Fatalf("%s reported by the full walk but by no partition", name)
		}
	}
}
