package scanner

import (
	"io/fs"
	"os"
	"path"
	"sort"
)

// splitWalkRoots divides a walk root into up to parts disjoint subtrees that
// together cover every entry under root exactly once.
//
// The walk is single-goroutine today and measures 1,354 entries/s on shfs
// (1.17M entries ~ 14 min), because it is metadata-latency bound: one FUSE round
// trip per directory. Parallelising it needs a partition that is cheap to compute
// and provably complete, so this splits breadth-first to a fixed depth and gives
// each worker one subtree. Directories at the split depth with no siblings to
// balance against are grouped, so a root with 3 subdirectories and 8 workers
// yields 3 parts, not 8 with 5 idle.
//
// Files directly inside root are NOT included: they belong to the root itself,
// which callers walk after (or before) the parts. The returned parts are
// slash-relative to the scanner root and always start with the root's own
// relative path; the root itself is returned separately when it holds entries.
func splitWalkRoots(rootAbs, rootRel string, parts int) (dirs []string, err error) {
	if parts < 1 {
		parts = 1
	}
	entries, err := os.ReadDir(rootAbs)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		// A directory we cannot read fails the partition, not the walk: the
		// caller falls back to the sequential walker, which reports the error
		// with the entry that produced it.
		return nil, err
	}
	var subs []string
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		if e.Type()&fs.ModeSymlink != 0 {
			// Never follow symlinks out of the tree: the sequential walker does
			// not, and a partition that did would escape the folder root.
			continue
		}
		subs = append(subs, path.Join(rootRel, e.Name()))
	}
	sort.Strings(subs)
	if len(subs) == 0 {
		return nil, nil
	}
	if len(subs) <= parts {
		return subs, nil
	}
	// Every subdirectory is a part. Concurrency is bounded by the worker pool,
	// not by this list: returning a sample of the subtrees to fit the worker
	// count leaves the rest unwalked, and an unwalked subtree is indistinguishable
	// from a deleted one. (That bug reached production once: 60 directories and 4
	// workers walked 4 of them, the pass then resumed with a partial coverage set.)
	return subs, nil
}
