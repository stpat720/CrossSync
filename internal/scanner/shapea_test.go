package scanner

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"crosssync/internal/ignore"
	"crosssync/internal/index"
)

func buildTree(t *testing.T, root string, dirs, per int) {
	t.Helper()
	for d := 0; d < dirs; d++ {
		dir := filepath.Join(root, fmt.Sprintf("d%02d", d))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		for f := 0; f < per; f++ {
			if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("f%04d.bin", f)), []byte("x"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// TestWalkCompareDetectsOnlyRealChanges pins the structural pass's contract: an
// unchanged tree reports nothing, and a create/delete is reported exactly once.
func TestWalkCompareDetectsOnlyRealChanges(t *testing.T) {
	root := t.TempDir()
	buildTree(t, root, 4, 5)

	snap := map[string][]string{}
	for _, dir := range []string{"", "d00", "d01", "d02", "d03"} {
		prefix := ""
		if dir != "" {
			prefix = dir + "/"
		}
		var names []string
		for f := 0; f < 5; f++ {
			if dir == "" {
				continue
			}
			names = append(names, fmt.Sprintf("%sf%04d.bin", prefix, f))
		}
		if dir != "" {
			snap[dir] = names
		}
	}
	// The root's children are the four directories.
	snap[""] = []string{"d00", "d01", "d02", "d03"}

	var changes int
	dirs, err := WalkCompare(root, snap, "", func(dir string, added, removed []string) error {
		changes += len(added) + len(removed)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if dirs != 5 {
		t.Fatalf("visited %d directories, want 5", dirs)
	}
	if changes != 0 {
		t.Fatalf("an unchanged tree reported %d changes", changes)
	}

	// Create one file and delete another.
	if err := os.WriteFile(filepath.Join(root, "d02", "new.bin"), []byte("y"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(root, "d03", "f0003.bin")); err != nil {
		t.Fatal(err)
	}
	var added, removed []string
	if _, err := WalkCompare(root, snap, "", func(dir string, a, r []string) error {
		added = append(added, a...)
		removed = append(removed, r...)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(added) != 1 || added[0] != "d02/new.bin" {
		t.Fatalf("added = %v, want [d02/new.bin]", added)
	}
	if len(removed) != 1 || removed[0] != "d03/f0003.bin" {
		t.Fatalf("removed = %v, want [d03/f0003.bin]", removed)
	}
}

// TestWalkCompareIgnoresContentOnlyChanges documents the trade shape A makes: a file
// rewritten in place keeps its name, so the structural pass reports nothing and the
// rotating deep verify is what notices. Without this being explicit, someone will
// later "fix" the pass by statting everything again.
func TestWalkCompareIgnoresContentOnlyChanges(t *testing.T) {
	root := t.TempDir()
	buildTree(t, root, 1, 1)
	snap := map[string][]string{"": {"d00"}, "d00": {"d00/f0000.bin"}}
	if err := os.WriteFile(filepath.Join(root, "d00", "f0000.bin"), []byte("different content entirely"), 0o644); err != nil {
		t.Fatal(err)
	}
	var changes int
	if _, err := WalkCompare(root, snap, "", func(dir string, a, r []string) error {
		changes += len(a) + len(r)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if changes != 0 {
		t.Fatalf("structural pass reported %d changes for a content-only rewrite", changes)
	}
}

// TestWalkCompareVersusStatWalk measures the pass this replaces on the same tree:
// one readdir per directory against readdir + lstat + index lookup per entry.
func TestWalkCompareVersusStatWalk(t *testing.T) {
	const dirs, per = 40, 150
	root := t.TempDir()
	buildTree(t, root, dirs, per)

	// Stat walk: the scanner as it stands.
	ix, err := index.Open(filepath.Join(t.TempDir(), "f.db"), "f")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ix.Close() }()
	s := New(root, ix, &ignore.Matcher{})
	s.SetSettleScans(1)
	start := time.Now()
	if _, err := s.Scan(); err != nil {
		t.Fatal(err)
	}
	statWalk := time.Since(start)

	// Structural pass: readdir per directory + the index snapshot.
	snap := make(map[string][]string, dirs+1)
	entries, _ := os.ReadDir(root)
	var rootNames []string
	for _, e := range entries {
		rootNames = append(rootNames, e.Name())
	}
	snap[""] = rootNames
	for d := 0; d < dirs; d++ {
		name := fmt.Sprintf("d%02d", d)
		var kids []string
		for f := 0; f < per; f++ {
			kids = append(kids, fmt.Sprintf("%s/f%04d.bin", name, f))
		}
		snap[name] = kids
	}
	start = time.Now()
	if _, err := WalkCompare(root, snap, "", func(string, []string, []string) error { return nil }); err != nil {
		t.Fatal(err)
	}
	structWalk := time.Since(start)

	t.Logf("stat walk:        %s", statWalk.Round(time.Millisecond))
	t.Logf("structural walk:  %s", structWalk.Round(time.Millisecond))
	if structWalk > statWalk {
		t.Fatalf("structural pass is slower (%s vs %s)", structWalk, statWalk)
	}
}
