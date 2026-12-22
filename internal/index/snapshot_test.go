package index

import (
	"crosssync/internal/hash"
	"fmt"
	"path/filepath"
	"testing"
	"time"
)

// TestChildrenSnapshotGroupsByName checks the grouping the walk depends on: a
// directory's children must come back under exactly that directory, with no entry
// appearing twice and none lost.
func TestChildrenSnapshotGroupsByName(t *testing.T) {
	ix, err := Open(filepath.Join(t.TempDir(), "f.db"), "f")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ix.Close() }()
	for _, n := range []string{"a.bin", "d/x.bin", "d/y.bin", "d/e/z.bin", "d2/q.bin"} {
		if err := ix.Put(&FileInfo{Name: n, Type: TypeFile}); err != nil {
			t.Fatal(err)
		}
	}
	if err := ix.Put(&FileInfo{Name: "d/gone.bin", Type: TypeFile, Deleted: true}); err != nil {
		t.Fatal(err)
	}
	snap, err := ix.ChildrenSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]int{"": 1, "d": 2, "d/e": 1, "d2": 1}
	for dir, n := range want {
		if len(snap[dir]) != n {
			t.Fatalf("%q has %d children, want %d (%v)", dir, len(snap[dir]), n, snap[dir])
		}
	}
	if len(snap["d"]) != 2 {
		t.Fatalf("tombstone leaked into the snapshot: %v", snap["d"])
	}
}

// TestChildrenSnapshotScale measures the one cost the walk pays per pass. The live
// index holds 1.17M names; if this scan is seconds, the structural pass is bounded
// by readdir (~40 s for the tree) rather than by the index.
func TestChildrenSnapshotScale(t *testing.T) {
	if testing.Short() || raceEnabled {
		t.Skip("scale measurement")
	}
	ix, err := Open(filepath.Join(t.TempDir(), "f.db"), "f")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ix.Close() }()
	const dirs, per = 2000, 200 // 400k names, ~1/3 of the live folder
	batch := make([]*FileInfo, 0, 5000)
	for d := 0; d < dirs; d++ {
		for f := 0; f < per; f++ {
			batch = append(batch, &FileInfo{Name: fmt.Sprintf("d%04d/f%04d.bin", d, f), Type: TypeFile, Size: 1})
			if len(batch) >= 5000 {
				if err := ix.PutBatch(batch); err != nil {
					t.Fatal(err)
				}
				batch = batch[:0]
			}
		}
	}
	if len(batch) > 0 {
		if err := ix.PutBatch(batch); err != nil {
			t.Fatal(err)
		}
	}
	start := time.Now()
	snap, err := ix.ChildrenSnapshot()
	took := time.Since(start)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("%d names in %s (%.0f names/s), %d directories", dirs*per, took.Round(time.Millisecond),
		float64(dirs*per)/took.Seconds(), len(snap))
	if len(snap) != dirs {
		t.Fatalf("%d directories, want %d", len(snap), dirs)
	}
}

// TestMetaSnapshotMatchesRows: the lean meta snapshot (name/size/mtime/type, no
// block lists) must answer exactly what Get answers for every live row, skip
// tombstones, and not carry any block data — the walk's unchanged check reads
// only these fields and falls back to Get for the rest.
func TestMetaSnapshotMatchesRows(t *testing.T) {
	ix, err := Open(filepath.Join(t.TempDir(), "f.db"), "f")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ix.Close() }()
	files := []*FileInfo{
		{Name: "a.bin", Type: TypeFile, Size: 11, ModifiedS: 1700000000, ModifiedNs: 5, BlockSize: 64, Blocks: hash.Flatten([][]byte{{1, 2, 3}})},
		{Name: "d", Type: TypeDirectory},
		{Name: "d/b.bin", Type: TypeFile, Size: 22, ModifiedS: 1700000123, ModifiedNs: 7},
		{Name: "link", Type: TypeSymlink},
	}
	for _, fi := range files {
		if err := ix.Put(fi); err != nil {
			t.Fatal(err)
		}
	}
	if err := ix.Put(&FileInfo{Name: "d/gone.bin", Type: TypeFile, Deleted: true}); err != nil {
		t.Fatal(err)
	}
	snap, err := ix.MetaSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if len(snap) != len(files) {
		t.Fatalf("snapshot has %d entries, want %d (tombstones must not be in it)", len(snap), len(files))
	}
	for _, fi := range files {
		m, ok := snap[fi.Name]
		if !ok {
			t.Fatalf("%s missing from the meta snapshot", fi.Name)
		}
		if m.Size != fi.Size || m.ModifiedS != fi.ModifiedS || m.ModifiedNs != fi.ModifiedNs || m.Type != fi.Type {
			t.Fatalf("%s: meta %+v does not match the row %+v", fi.Name, m, fi)
		}
	}
	if _, ok := snap["d/gone.bin"]; ok {
		t.Fatal("a tombstone made it into the meta snapshot")
	}
}
