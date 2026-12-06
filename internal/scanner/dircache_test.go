package scanner

import (
	"path/filepath"
	"testing"

	"crosssync/internal/index"
)

// TestDirCacheMatchesPointLookups pins the invariant the walk depends on: asking
// the cache must give the same answer as asking the index per name, including for
// names the index does not hold. A cache that answered differently would make an
// unchanged file look modified (or vice versa) across the whole tree.
func TestDirCacheMatchesPointLookups(t *testing.T) {
	ix, err := index.Open(filepath.Join(t.TempDir(), "data.db"), "f")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ix.Close() }()

	for _, n := range []string{"d1/a.bin", "d1/b.bin", "d2/c.bin", "root.bin"} {
		if err := ix.Put(&index.FileInfo{Name: n, Size: int64(len(n)), Type: index.TypeFile, ModifiedS: 100, ModifiedNs: 7}); err != nil {
			t.Fatal(err)
		}
	}
	dirs := newDirCache(ix)
	for _, n := range []string{"d1/a.bin", "d1/b.bin", "d2/c.bin", "root.bin", "d1/missing.bin", "d3/absent.bin"} {
		want, wantOK, err := ix.Get(n)
		if err != nil {
			t.Fatal(err)
		}
		got, gotOK := dirs.lookup(n)
		if gotOK != wantOK {
			t.Fatalf("%s: cache ok=%v, index ok=%v", n, gotOK, wantOK)
		}
		if wantOK && (got.Size != want.Size || got.ModifiedS != want.ModifiedS || got.ModifiedNs != want.ModifiedNs) {
			t.Fatalf("%s: cache %+v, index %+v", n, got, want)
		}
	}
}
