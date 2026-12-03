package index

import (
	"fmt"
	"path/filepath"
	"testing"
)

// TestOpenRepairsAMissingMetaIndex pins the repair for a state this project
// actually shipped: a build bumped user_version to 2 without creating the
// files_meta index (migrations[v] upgrades v to v+1, and the entry sat at index
// 0), so the database claimed to be migrated while every rename prefilter query
// fell back to a full table scan of 1.17M rows. A scoped scan then hung for
// minutes after walking its handful of entries.
//
// Opening such a database must restore the index, because the migration will
// never run again for it.
func TestOpenRepairsAMissingMetaIndex(t *testing.T) {
	path := filepath.Join(t.TempDir(), "data.db")
	ix, err := Open(path, "f")
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		if err := ix.Put(&FileInfo{
			Name: fmt.Sprintf("d/f%d.bin", i), Type: TypeFile, Size: 10, ModifiedS: 1000,
		}); err != nil {
			t.Fatal(err)
		}
	}
	// The broken state: version says migrated, index is absent.
	if _, err := ix.db.Exec(`DROP INDEX IF EXISTS files_meta`); err != nil {
		t.Fatal(err)
	}
	if _, err := ix.db.Exec(`PRAGMA user_version=2`); err != nil {
		t.Fatal(err)
	}
	if err := ix.Close(); err != nil {
		t.Fatal(err)
	}

	ix2, err := Open(path, "f")
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = ix2.Close() }()

	var n int
	if err := ix2.db.QueryRow(`SELECT count(*) FROM sqlite_master WHERE type='index' AND name='files_meta'`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("files_meta index missing after reopen (count=%d): every rename prefilter is a table scan", n)
	}

	// And the query it exists for still answers correctly.
	var got []string
	if err := ix2.ListByMeta(10, 1000, 0, func(fi *FileInfo) error {
		got = append(got, fi.Name)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(got) != 5 {
		t.Fatalf("ListByMeta returned %d rows, want 5 (%v)", len(got), got)
	}
}
