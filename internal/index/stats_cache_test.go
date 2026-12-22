package index

import (
	"path/filepath"
	"strings"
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

// TestStatsCacheHoldsForAReopenedIndexWithNoWrites: the guard used to be
// `statsWrites != 0`, and an index reopened with no writes since has
// writes == 0 — which it read as "never computed". So every call recomputed
// the whole-table aggregate: 35 s per call on the live 1.06M-row Assets
// index (modernc SQLite, array-backed), on the 5 s status refresher forever,
// and again on a first pass's way to startScan — a resumed folder's pass
// began 35-39 s after unpause. A reopened index must hit the cache it filled.
func TestStatsCacheHoldsForAReopenedIndexWithNoWrites(t *testing.T) {
	path := filepath.Join(t.TempDir(), "data.db")
	ix, err := Open(path, "f")
	if err != nil {
		t.Fatal(err)
	}
	if err := ix.Put(&FileInfo{Name: "a.bin", Size: 10, Type: TypeFile}); err != nil {
		t.Fatal(err)
	}
	if _, err := ix.Stats("sync-conflict"); err != nil {
		t.Fatal(err)
	}
	if err := ix.Close(); err != nil {
		t.Fatal(err)
	}

	ix2, err := Open(path, "f")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ix2.Close() }()
	st, err := ix2.Stats("sync-conflict")
	if err != nil {
		t.Fatal(err)
	}
	if st.Files != 1 || st.Size != 10 {
		t.Fatalf("reopened index: files=%d size=%d, want 1/10", st.Files, st.Size)
	}
	// Change the row behind the index API's back (the writes counter does not
	// move): a cache hit serves the computed figure; a recompute would see 999.
	if _, err := ix2.db.Exec(`UPDATE files SET size = 999 WHERE name = 'a.bin'`); err != nil {
		t.Fatal(err)
	}
	st2, err := ix2.Stats("sync-conflict")
	if err != nil {
		t.Fatal(err)
	}
	if st2.Size != 10 {
		t.Fatalf("Stats recomputed although nothing was written through the index: size %d, want the cached 10", st2.Size)
	}
}

// TestStatsConflictCountsFilesOnly: conflict copies are counted as FILES —
// a directory whose name carries the conflict suffix (conflict copies of
// directories are directories) must not join the "N conflict copies" figure.
func TestStatsConflictCountsFilesOnly(t *testing.T) {
	ix, err := Open(filepath.Join(t.TempDir(), "data.db"), "f")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ix.Close() }()
	for _, fi := range []*FileInfo{
		{Name: "notes.sync-conflict-20240101-000000-ABC.txt", Type: TypeFile, Size: 7},
		{Name: "dir.sync-conflict-20240101-000000-ABC", Type: TypeDirectory},
		{Name: "plain.txt", Type: TypeFile, Size: 3},
	} {
		if err := ix.Put(fi); err != nil {
			t.Fatal(err)
		}
	}
	st, err := ix.Stats("sync-conflict")
	if err != nil {
		t.Fatal(err)
	}
	if st.ConflictFiles != 1 || st.ConflictBytes != 7 {
		t.Fatalf("conflict copies = %d files / %d bytes, want 1 / 7 (the dir must not count)", st.ConflictFiles, st.ConflictBytes)
	}
}

// TestStatsQueryIsCovering: the aggregate must never scan the TABLE — every
// row carries the blocks blob, and a whole-table scan is what made it 35-56 s
// on the live 1.06M-row index. Migration 2 -> 3 adds files_stats(deleted,
// type, size, name) for exactly this; the plan must name it.
func TestStatsQueryIsCovering(t *testing.T) {
	ix, err := Open(filepath.Join(t.TempDir(), "data.db"), "f")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ix.Close() }()
	var have int
	if err := ix.db.QueryRow(`PRAGMA user_version`).Scan(&have); err != nil {
		t.Fatal(err)
	}
	if have != 3 {
		t.Fatalf("user_version %d, want 3", have)
	}
	rows, err := ix.db.Query("EXPLAIN QUERY PLAN "+statsQuery, "%sync-conflict%", "%sync-conflict%")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	plan := ""
	for rows.Next() {
		var id, parent, notused int
		var detail string
		if err := rows.Scan(&id, &parent, &notused, &detail); err != nil {
			t.Fatal(err)
		}
		plan += detail + "; "
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(plan, "USING COVERING INDEX files_stats") {
		t.Fatalf("Stats does not use the covering index: plan = %s", plan)
	}
}
