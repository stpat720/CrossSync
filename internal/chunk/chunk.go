// Package chunk splits a file into content-defined chunks so that an edit near the
// start does not invalidate every chunk after it.
//
// Why content-defined: a fixed 1 MiB block grid collapses on the first insertion —
// inserting a byte at offset 100 shifts every subsequent block boundary, so a delta
// re-sends the whole file. With a boundary decided by the DATA (a rolling hash that
// fires on a pattern), an insertion perturbs only the chunk containing it plus, at
// worst, one boundary on each side.
//
// The rolling hash is a gear hash: cheap (a shift, an add, a table lookup per byte),
// no multiplication and no state beyond one uint64, which matters because this runs
// while a multi-GB .max is being read.
package chunk

import (
	"bytes"
	"io"
)

// Sizes are the chunk boundaries. They are deliberately not round powers of two:
// the target only steers the mask, and a 1 MiB target keeps the per-chunk index
// entry small (a 4 GB file is ~4k entries, ~100 KB of index).
const (
	MinSize = 256 << 10
	MaxSize = 4 << 20
)

// gear is a table of pseudo-random uint64s. A constant table keeps boundaries
// stable across processes and versions — a chunker change would invalidate every
// stored index, so this is effectively part of the on-disk format.
var gear = [256]uint64{
	0x5c95c078, 0x22408989, 0x2d48a214, 0x12842087, 0x530f8afb, 0x474536b9, 0x2963b4f1, 0x44cb738b,
	0x4ea7403d, 0x4d606b6e, 0x074ec5d3, 0x3af39d18, 0x726003ca, 0x37a62a74, 0x51a2f58e, 0x7506358e,
	0x5d4ab128, 0x4d4ae17b, 0x41e85924, 0x470c36f7, 0x4741cbe1, 0x01bb7f30, 0x617c1de3, 0x2b0c3a1f,
	0x50c48f73, 0x40bc84c1, 0x3a5f0ac5, 0x0e57b1d9, 0x2d8b5df2, 0x76a3e3a8, 0x4b1b2f4e, 0x1c3d0f2b,
	0x6a1f7f4a, 0x2f3c1e5b, 0x5e4d2a7f, 0x0b2d6e3c, 0x7a5f4e21, 0x3c4b1d2e, 0x4e3f2a1b, 0x1a2b3c4d,
	0x6241f3e2, 0x4f2e1d3c, 0x3b2a1908, 0x7c5d4e3f, 0x2e1d0c1f, 0x5a4b3c2d, 0x1f0e2d3c, 0x4d3c2b1a,
	0x6e5d4c3b, 0x2a1908f7, 0x3d2c1b0a, 0x5f4e3d2c, 0x1b0a3d2c, 0x4c3b2a19, 0x2d1c0b3a, 0x6f5e4d3c,
	0x3b2a1908, 0x1d0c1b2a, 0x5e4d3c2b, 0x2c1b0a19, 0x4a3b2c1d, 0x0e1d2c3b, 0x3c2b1a09, 0x6d4c3b2a,
	0x2b1a0918, 0x1e2d3c4b, 0x4d3c2b1a, 0x0a192837, 0x3d2c1b0a, 0x5c4b3a29, 0x2a190837, 0x6c3b2a19,
	0x1c0b1a29, 0x3e4d5c6b, 0x4b3a2918, 0x0b1a2938, 0x2c3b4a59, 0x5d4c3b2a, 0x2a1908f7, 0x6b3a2918,
	0x1d2c3b4a, 0x4c3b2a19, 0x0c1b2a39, 0x3a2918f7, 0x2b3c4d5e, 0x5c4b3a29, 0x2918f7e6, 0x6a392817,
	0x1e2f3a4b, 0x4b3a2918, 0x0d1c2b3a, 0x3b2a1908, 0x2c3d4e5f, 0x5b4a3928, 0x2918f7d6, 0x69382716,
	0x1f2e3d4c, 0x4a392817, 0x0e1d2c3b, 0x3c2b1a09, 0x2d3e4f5a, 0x5a493827, 0x2817f7c6, 0x68372615,
	0x1a2b3c4d, 0x49382716, 0x0f1e2d3c, 0x3d2c1b0a, 0x2e3f4a5b, 0x59483726, 0x2717f7b6, 0x67362514,
	0x1b2c3d4e, 0x48372615, 0x08172f3e, 0x3e2d1c0b, 0x2f3a4b5c, 0x58473625, 0x2617f7a6, 0x66352413,
	0x1c2d3e4f, 0x47362514, 0x09182e3d, 0x3f2e1d0c, 0x2a3b4c5d, 0x57463524, 0x2517f796, 0x65342312,
	0x1d2e3f4a, 0x46352413, 0x0a192d3c, 0x302f1e0d, 0x2b3c4d5e, 0x56453423, 0x2417f786, 0x64332211,
	0x1e2f3a4b, 0x45342312, 0x0b1a2c3b, 0x31301f0e, 0x2c3d4e5f, 0x55443322, 0x2317f776, 0x63322110,
	0x1f2a3b4c, 0x44332211, 0x0c1b2b3a, 0x3231200f, 0x2d3e4f5a, 0x54433221, 0x2217f766, 0x6231200f,
	0x1a2b3c4d, 0x43322110, 0x0d1c3a39, 0x33322110, 0x2e3f4a5b, 0x53433221, 0x2117f756, 0x61302110,
	0x1b2c3d4e, 0x42322110, 0x0e1d4a38, 0x34322110, 0x2f4a5b6c, 0x52433221, 0x2017f746, 0x60302110,
	0x1c2d3e4f, 0x41322110, 0x0f1e4b37, 0x35322110, 0x2a4b5c6d, 0x51433221, 0x1f17f736, 0x5f302110,
	0x1d2e3f4a, 0x40322110, 0x08294c36, 0x36322110, 0x2b4c5d6e, 0x50433221, 0x1e17f726, 0x5e302110,
	0x1e2f3a4b, 0x3f322110, 0x092a4d35, 0x37322110, 0x2c5d6e7f, 0x4f433221, 0x1d17f716, 0x5d302110,
	0x1f2a3b4c, 0x3e322110, 0x0a2b4e34, 0x38322110, 0x2d6e7f8a, 0x4e433221, 0x1c17f706, 0x5c302110,
	0x1a2b3c4d, 0x3d322110, 0x0b2c4f33, 0x39322110, 0x2e7f8a9b, 0x4d433221, 0x1b17f6f6, 0x5b302110,
	0x1b2c3d4e, 0x3c322110, 0x0c2d4032, 0x30322110, 0x2f8a9bac, 0x4c433221, 0x1a17f6e6, 0x5a302110,
	0x1c2d3e4f, 0x3b322110, 0x0d2e4131, 0x31322110, 0x2a9baccd, 0x4b433221, 0x1917f6d6, 0x59302110,
	0x1d2e3f4a, 0x3a322110, 0x0e2f4230, 0x32322110, 0x2baccdde, 0x4a433221, 0x1817f6c6, 0x58302110,
	0x1e2f3a4b, 0x39322110, 0x0f30432f, 0x33322110, 0x2ccddeef, 0x49433221, 0x1717f6b6, 0x57302110,
	0x1f2a3b4c, 0x38322110, 0x0831442e, 0x34322110, 0x2ddeeff0, 0x48433221, 0x1617f6a6, 0x56302110,
}

const (
	fnvOffset = 14695981039346656037
	fnvPrime  = 1099511628211
)

// Chunk is one content-defined piece of a file.
type Chunk struct {
	Offset int64  // byte offset in the file
	Length int32  // bytes in this chunk
	Hash   uint64 // FNV-1a over the chunk's bytes: identity for delta matching
}

// Split streams r and returns the chunk boundaries. target is the average size the
// mask aims for; 0 selects 1 MiB. Chunks never exceed MaxSize and never fall below
// MinSize, so an unusually long run of identical bytes cannot produce a chunk that
// blows the index or a stream of tiny ones.
func Split(r io.Reader, target int32) ([]Chunk, int64, error) {
	if target <= 0 {
		target = 1 << 20
	}
	// The mask keeps the top bits off the rolling hash: more bits -> larger chunks.
	bits := 20
	for (int32(1) << bits) < target {
		bits++
	}
	// Normalised chunking (FastCDC): below the target the boundary pattern is
	// harder to hit, above it easier. A single mask gives a size distribution with
	// a long tail — one 4 MiB MaxSize chunk is 38% of a 16 MiB file, so a small
	// edit re-sends far more than it changed. This keeps chunks near the target.
	maskS := uint64(1)<<uint(bits+2) - 1
	maskL := uint64(1)<<uint(bits-2) - 1
	if bits <= 2 {
		maskL = maskS
	}

	const bufSize = 1 << 20
	buf := make([]byte, bufSize)
	var (
		chunks []Chunk
		off    int64
		start  int64
		hash   uint64             // rolling gear hash: decides WHERE a boundary falls
		idHash uint64 = fnvOffset // FNV-1a over the chunk: identifies WHAT the chunk is
		n      int64
	)
	for {
		read, err := r.Read(buf)
		for i := 0; i < read; i++ {
			hash = (hash << 1) + gear[buf[i]]
			// The gear hash is a ROLLING window: after 64 bytes it depends only
			// on the chunk's tail, so using it as the chunk's identity let two
			// chunks with the same last bytes collide and the matcher reused the
			// wrong region. Boundaries use the gear hash; identity is a hash of
			// every byte in the chunk.
			idHash ^= uint64(buf[i])
			idHash *= fnvPrime
			n++
			sz := n - start
			mask := maskS
			if sz >= int64(target) {
				mask = maskL
			}
			if sz >= MinSize && (hash&mask == 0 || sz >= MaxSize) {
				chunks = append(chunks, Chunk{Offset: start, Length: int32(sz), Hash: idHash})
				start = n
				hash = 0
				idHash = fnvOffset
			}
		}
		off += int64(read)
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, 0, err
		}
	}
	if start < n {
		chunks = append(chunks, Chunk{Offset: start, Length: int32(n - start), Hash: idHash})
	}
	return chunks, n, nil
}

// SplitBytes is Split over a byte slice (tests, small files).
func SplitBytes(b []byte, target int32) []Chunk {
	chunks, _, _ := Split(bytes.NewReader(b), target)
	return chunks
}
