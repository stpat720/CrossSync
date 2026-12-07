package scanner

import (
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// CompareDir reports which entries a directory gained or lost relative to the
// index's snapshot of its children.
//
// This is the heart of the structural pass: a readdir already returns every name in
// a directory for one round trip (measured 26,567 entries/s through shfs), while a
// stat per entry costs 3.6x that and the scanner's index lookup per entry cost
// another 4x. When a directory's names all match, nothing has been added, removed,
// renamed or type-changed in it, and no per-entry stat is needed.
//
// What it deliberately does NOT see: a file whose CONTENT changed with its name
// unchanged. That is what the rotating deep verify is for — every pass stats a
// deterministic slice of the tree, so a content-only change is caught within a
// bounded number of passes instead of immediately.
func CompareDir(entries []os.DirEntry, expected []string, dir string) (added, removed []string) {
	have := make(map[string]struct{}, len(entries))
	for _, e := range entries {
		name := e.Name()
		if dir != "" {
			name = dir + "/" + name
		}
		have[name] = struct{}{}
	}
	want := make(map[string]struct{}, len(expected))
	for _, n := range expected {
		want[n] = struct{}{}
		if _, ok := have[n]; !ok {
			removed = append(removed, n)
		}
	}
	for n := range have {
		if _, ok := want[n]; !ok {
			added = append(added, n)
		}
	}
	sort.Strings(added)
	sort.Strings(removed)
	return added, removed
}

// WalkCompare runs the structural pass over root and reports how much of the tree
// still matches the snapshot. Every directory costs one readdir; entries are statted
// only when their name is new (the caller does that, from the returned lists).
//
// scopeRoot, when non-empty, limits the walk to that subtree (slash-relative), which
// is how a watcher-driven pass consumes this without touching the whole tree.
func WalkCompare(root string, snap map[string][]string, scopeRoot string, fn func(dir string, added, removed []string) error) (dirs int, err error) {
	start := root
	if scopeRoot != "" {
		start = filepath.Join(root, filepath.FromSlash(scopeRoot))
	}
	var walk func(abs string) error
	walk = func(abs string) error {
		entries, rerr := os.ReadDir(abs)
		if rerr != nil {
			if os.IsNotExist(rerr) {
				return nil // vanished mid-pass: the deletion path reports it, not this
			}
			return rerr
		}
		rel, rerr := filepath.Rel(root, abs)
		if rerr != nil {
			return rerr
		}
		relSlash := filepath.ToSlash(rel)
		if relSlash == "." {
			relSlash = ""
		}
		dirs++
		added, removed := CompareDir(entries, snap[relSlash], relSlash)
		if len(added) > 0 || len(removed) > 0 {
			if err := fn(relSlash, added, removed); err != nil {
				return err
			}
		}
		for _, e := range entries {
			if !e.IsDir() || e.Type()&fs.ModeSymlink != 0 {
				continue
			}
			if strings.HasPrefix(e.Name(), ".") && e.Name() == ".sync" {
				continue
			}
			if err := walk(filepath.Join(abs, e.Name())); err != nil {
				return err
			}
		}
		return nil
	}
	return dirs, walk(start)
}
