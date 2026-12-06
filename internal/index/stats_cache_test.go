package index

import (
	"path/filepath"
	"testing"
)

// TestStatsCacheInvalidatesOnWrite pins the cache's only correctness property:
// it may never serve a stale figure after the files table changed. The aggregate
// itself is unchanged — this only stops an idle folder paying 2.9 s (measured on
// the live 1.17M-row index) every 5 s for a number that cannot have moved.
func TestStatsCacheInvalidatesOnWrite(t *testing.T) {
	ix, err := Open(filepath.Join(t.TempDir(), "data.db"), "f")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ix.Close() }()

	put := func(name string, size int64, dir bool) {
		t.Helper()
		fi := &FileInfo{Name: name, Size: size, Type: TypeFile}
		if dir {
			fi.Type = TypeDirectory
		}
		if err := ix.Put(fi); err != nil {
			t.Fatal(err)
		}
	}

	put("a.bin", 10, false)
	st, err := ix.Stats("sync-conflict")
	if err != nil {
		t.Fatal(err)
	}
	if st.Files != 1 || st.Size != 10 {
		t.Fatalf("first call: files=%d size=%d, want 1/10", st.Files, st.Size)
	}

	// Same reads again: cached, still correct.
	if st2, err := ix.Stats("sync-conflict"); err != nil || st2 != st {
		t.Fatalf("cached call changed the answer: %+v err=%v", st2, err)
	}

	put("dir", 0, true)
	put("b.bin", 5, false)
	st3, err := ix.Stats("sync-conflict")
	if err != nil {
		t.Fatal(err)
	}
	if st3.Files != 2 || st3.Size != 15 || st3.Directories != 1 {
		t.Fatalf("write did not invalidate the cache: files=%d size=%d dirs=%d, want 2/15/1",
			st3.Files, st3.Size, st3.Directories)
	}

	// A tombstone must move the counters too.
	if err := ix.Put(&FileInfo{Name: "b.bin", Type: TypeFile, Deleted: true}); err != nil {
		t.Fatal(err)
	}
	st4, err := ix.Stats("sync-conflict")
	if err != nil {
		t.Fatal(err)
	}
	if st4.Files != 1 || st4.Tombstones != 1 {
		t.Fatalf("tombstone not reflected: files=%d tombstones=%d", st4.Files, st4.Tombstones)
	}
}
