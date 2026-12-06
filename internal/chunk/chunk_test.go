package chunk

import (
	"math/rand"
	"testing"
)

func data(n int, seed int64) []byte {
	r := rand.New(rand.NewSource(seed))
	b := make([]byte, n)
	_, _ = r.Read(b)
	return b
}

// TestChunkSizesAreBounded pins the index's cost model: no chunk may exceed
// MaxSize (the index entry has a 32-bit length and a bound on index size per file)
// and none may be tiny (a stream of 1 KB chunks would explode the index).
func TestChunkSizesAreBounded(t *testing.T) {
	chunks := SplitBytes(data(8<<20, 1), 0)
	if len(chunks) < 4 {
		t.Fatalf("only %d chunks for 8 MiB: boundaries are not firing", len(chunks))
	}
	var total int64
	for i, c := range chunks {
		if c.Length > MaxSize {
			t.Fatalf("chunk %d is %d bytes, over MaxSize %d", i, c.Length, MaxSize)
		}
		if i < len(chunks)-1 && c.Length < MinSize {
			t.Fatalf("chunk %d is %d bytes, under MinSize %d", i, c.Length, MinSize)
		}
		total += int64(c.Length)
	}
	if total != 8<<20 {
		t.Fatalf("chunks cover %d bytes, want %d", total, 8<<20)
	}
}

// TestInsertionPerturbsFewChunks is the whole point of content-defined chunking:
// an edit near the start must not re-chunk the rest of the file. With fixed 1 MiB
// blocks this assertion fails completely — every boundary after the insertion moves.
func TestInsertionPerturbsFewChunks(t *testing.T) {
	// 32 MiB so the ratio is not dominated by one chunk: with ~30 chunks a single
	// re-chunked chunk is 3%, which is what "content-defined" has to mean.
	base := data(32<<20, 2)
	edited := append(append(append([]byte{}, base[:1000]...), data(256, 9)...), base[1000:]...)

	before := SplitBytes(base, 0)
	after := SplitBytes(edited, 0)

	seen := map[uint64]bool{}
	for _, c := range before {
		seen[c.Hash] = true
	}
	kept := 0
	for _, c := range after {
		if seen[c.Hash] {
			kept++
		}
	}
	ratio := float64(kept) / float64(len(before))
	t.Logf("%d chunks before, %d after, %d hashes reused (%.0f%%)", len(before), len(after), kept, ratio*100)
	if ratio < 0.9 {
		t.Fatalf("only %.0f%% of chunks survived a 256-byte insertion: boundaries are not content-defined", ratio*100)
	}
}

// TestSameContentSameChunks: the chunker must be deterministic across runs, since a
// stored index is only usable if the same bytes produce the same boundaries.
func TestSameContentSameChunks(t *testing.T) {
	b := data(3<<20, 3)
	a := SplitBytes(b, 0)
	c := SplitBytes(b, 0)
	if len(a) != len(c) {
		t.Fatalf("%d vs %d chunks", len(a), len(c))
	}
	for i := range a {
		if a[i] != c[i] {
			t.Fatalf("chunk %d differs: %+v vs %+v", i, a[i], c[i])
		}
	}
}
