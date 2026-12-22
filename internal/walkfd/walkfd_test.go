package walkfd

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

type visitRec struct {
	rel   string
	dir   bool
	size  int64
	mod   int64
	mode  fs.FileMode
	info  bool
	perr  string
}

func collectTree(t *testing.T, walk func(string, fs.WalkDirFunc) error, root string, skip string) ([]visitRec, error) {
	t.Helper()
	var out []visitRec
	err := walk(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			out = append(out, visitRec{rel: p, perr: err.Error()})
			return nil
		}
		rel, _ := filepath.Rel(root, p)
		r := visitRec{rel: filepath.ToSlash(rel), dir: d.IsDir(), mode: d.Type()}
		if fi, ierr := d.Info(); ierr != nil {
			r.perr = ierr.Error()
		} else {
			r.info = true
			r.size = fi.Size()
			r.mod = fi.ModTime().UnixNano()
			r.mode = fi.Mode()
		}
		out = append(out, r)
		if skip != "" && filepath.ToSlash(rel) == skip {
			return fs.SkipDir
		}
		return nil
	})
	return out, err
}

func TestWalkDirMatchesWalkDir(t *testing.T) {
	root := t.TempDir()
	for _, d := range []string{"a", "a/b", "a/b/c", "z", "empty"} {
		if err := os.MkdirAll(filepath.Join(root, filepath.FromSlash(d)), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for _, f := range []string{"top.txt", "a/one.bin", "a/b/two.bin", "a/b/c/three.bin", "z/four.bin"} {
		p := filepath.Join(root, filepath.FromSlash(f))
		if err := os.WriteFile(p, []byte("payload-"+f), 0o644); err != nil {
			t.Fatal(err)
		}
		mt := time.Unix(1700000000+int64(len(f)), 0)
		if err := os.Chtimes(p, mt, mt); err != nil {
			t.Fatal(err)
		}
	}
	// A symlink (skipped on Windows where it needs privileges).
	if err := os.Symlink(filepath.Join(root, "top.txt"), filepath.Join(root, "link.txt")); err == nil {
		t.Cleanup(func() {})
	}

	want, werr := collectTree(t, filepath.WalkDir, root, "")
	got, gerr := collectTree(t, WalkDir, root, "")
	if werr != nil || gerr != nil {
		t.Fatalf("walk errors: want %v, got %v", werr, gerr)
	}
	if len(want) != len(got) {
		t.Fatalf("walkfd visited %d entries, filepath.WalkDir %d", len(got), len(want))
	}
	for i := range want {
		// A directory's mtime is not part of the walk's contract (the scanner
		// never compares directory mtimes) and Windows updates it lazily; the
		// comparison is about the entries and the file facts.
		if want[i].dir {
			want[i].mod, got[i].mod = 0, 0
		}
		if !reflect.DeepEqual(want[i], got[i]) {
			t.Fatalf("entry %d differs:\n  walkfd:       %+v\n  filepath:     %+v", i, got[i], want[i])
		}
	}
}

func TestWalkDirSkipDirAndSkipAll(t *testing.T) {
	root := t.TempDir()
	for _, d := range []string{"keep", "drop/inner", "tail"} {
		if err := os.MkdirAll(filepath.Join(root, filepath.FromSlash(d)), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(root, "drop", "inner", "x.txt"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "tail", "y.txt"), []byte("y"), 0o644); err != nil {
		t.Fatal(err)
	}
	skip := func(skipDir string, skipAll string) func(string, fs.WalkDirFunc) error {
		return func(r string, fn fs.WalkDirFunc) error {
			return WalkDir(r, func(p string, d fs.DirEntry, err error) error {
				if err != nil {
					return err
				}
				if rel, _ := filepath.Rel(r, p); rel == skipDir {
					return fs.SkipDir
				}
				return fn(p, d, err)
			})
		}
	}
	t.Run("SkipDir prunes a subtree", func(t *testing.T) {
		seen := map[string]bool{}
		err := WalkDir(root, func(p string, d fs.DirEntry, err error) error {
			rel, _ := filepath.Rel(root, p)
			seen[filepath.ToSlash(rel)] = true
			if filepath.ToSlash(rel) == "drop" {
				return fs.SkipDir
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		for _, must := range []string{"keep", "tail", "tail/y.txt"} {
			if !seen[must] {
				t.Fatalf("SkipDir dropped %q too", must)
			}
		}
		if seen["drop/inner"] || seen["drop/inner/x.txt"] {
			t.Fatal("SkipDir did not prune drop/")
		}
		_ = skip
	})
	t.Run("SkipAll stops the whole walk", func(t *testing.T) {
		n := 0
		err := WalkDir(root, func(p string, d fs.DirEntry, err error) error {
			n++
			return fs.SkipAll
		})
		if err != nil {
			t.Fatalf("SkipAll returned %v, want nil", err)
		}
		if n != 1 {
			t.Fatalf("visited %d entries after SkipAll, want 1", n)
		}
	})
	t.Run("missing root reports a PathError", func(t *testing.T) {
		err := WalkDir(filepath.Join(root, "nope"), func(p string, d fs.DirEntry, err error) error {
			if !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("err = %v, want fs.ErrNotExist", err)
			}
			return err
		})
		if err == nil {
			t.Fatal("walk of a missing root returned nil")
		}
		var pe *fs.PathError
		if !errors.As(err, &pe) {
			t.Fatalf("error %v (%T), want *fs.PathError", err, err)
		}
	})
	_ = fmt.Sprint()
}
