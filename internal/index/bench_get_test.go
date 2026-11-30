package index

import (
	"fmt"
	"path/filepath"
	"testing"
	"time"
)

// TestGetIsPrepared pins the cost model the walk depends on: 1.17M point
// lookups must be bounded by the lookups, not by statement preparation. A walk
// that re-prepared on every call spent ~0.7 ms per entry (900 s per pass) while
// the filesystem walk of the same tree takes 36 s.
func TestGetIsPrepared(t *testing.T) {
	ix, err := Open(filepath.Join(t.TempDir(), "data.db"), "f")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ix.Close() }()
	const n = 20000
	batch := make([]*FileInfo, 0, n)
	for i := 0; i < n; i++ {
		batch = append(batch, &FileInfo{Name: fmt.Sprintf("d/f%06d.bin", i), Type: TypeFile, Size: int64(i)})
	}
	if err := ix.PutBatch(batch); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	for i := 0; i < n; i++ {
		if _, ok, err := ix.Get(fmt.Sprintf("d/f%06d.bin", i)); err != nil || !ok {
			t.Fatalf("get %d: ok=%v err=%v", i, ok, err)
		}
	}
	per := time.Since(start) / n
	t.Logf("%d gets in %s (%s each)", n, time.Since(start).Round(time.Millisecond), per.Round(time.Microsecond))
	if per > 200*time.Microsecond {
		t.Fatalf("Get costs %s: a 1.17M-entry walk would take %s", per.Round(time.Microsecond),
			(time.Duration(n) * per / time.Duration(n) * 1170000).Round(time.Second))
	}
}
