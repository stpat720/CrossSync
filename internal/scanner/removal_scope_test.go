package scanner

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"crosssync/internal/ignore"
)

// TestWatcherRemovalConfirmsInOnePass pins the fix for the slowest path left:
// the watcher KNOWS a path was unlinked (fsnotify Remove) but used to hand the
// scanner a bare path, so a deletion was only ever "absence" and the gate
// demanded a second observation — which a watcher pass never has, because the
// next one is a full walk (measured: 15+ minutes).
func TestWatcherRemovalConfirmsInOnePass(t *testing.T) {
	root, ix := setup(t)
	writeFile(t, root, "tree/a.txt", "a")
	writeFile(t, root, "tree/b.txt", "b")
	old := time.Now().Add(-time.Hour)
	for _, f := range []string{"tree/a.txt", "tree/b.txt"} {
		if err := os.Chtimes(filepath.Join(root, filepath.FromSlash(f)), old, old); err != nil {
			t.Fatal(err)
		}
	}
	s := New(root, ix, &ignore.Matcher{})
	s.SetClock(func() int64 { return time.Now().Unix() })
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
	if err := os.RemoveAll(filepath.Join(root, "tree")); err != nil {
		t.Fatal(err)
	}

	// The watcher reported the directory as removed.
	changes, err := s.ScanScopeRemovalsWithProgress([]string{"tree"}, map[string]bool{"tree": true}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"tree/a.txt", "tree/b.txt"} {
		if kindOf(changes, name) != Deleted {
			t.Fatalf("%s was not confirmed in ONE pass from a kernel removal (got %s)", name, describe(changes))
		}
	}
}

// TestUnreportedRemovalStillWaits is the guard: without the kernel's word the
// old two-observation rule applies, which is what protects a rename's old half
// and the "directory read before the file appeared" case.
func TestUnreportedRemovalStillWaits(t *testing.T) {
	root, ix := setup(t)
	writeFile(t, root, "tree/a.txt", "a")
	old := time.Now().Add(-time.Hour)
	if err := os.Chtimes(filepath.Join(root, "tree", "a.txt"), old, old); err != nil {
		t.Fatal(err)
	}
	s := New(root, ix, &ignore.Matcher{})
	s.SetClock(func() int64 { return time.Now().Unix() })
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
	if err := os.RemoveAll(filepath.Join(root, "tree")); err != nil {
		t.Fatal(err)
	}
	changes, err := s.ScanScopeRemovalsWithProgress([]string{"tree"}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if kindOf(changes, "tree/a.txt") != -1 {
		t.Fatalf("a deletion with no removal report must wait for a second observation, got %s", describe(changes))
	}
}

func kindName(k ChangeKind) string {
	switch k {
	case Added:
		return "Added"
	case Modified:
		return "Modified"
	case Deleted:
		return "Deleted"
	case Renamed:
		return "Renamed"
	case Skipped:
		return "Skipped"
	case Touched:
		return "Touched"
	}
	return "Unchanged"
}

func describe(changes []Change) string {
	if len(changes) == 0 {
		return "(none)"
	}
	out := ""
	for i, c := range changes {
		if i > 0 {
			out += "; "
		}
		name := ""
		if c.Info != nil {
			name = c.Info.Name
		}
		out += name + " kind=" + kindName(c.Kind)
	}
	return out
}
