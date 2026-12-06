package scanner

import (
	"os"
	"path/filepath"
	"sort"
	"testing"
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
		if len(got) > parts {
			t.Fatalf("parts=%d: %d partitions, want <= %d", parts, len(got), parts)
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
