// Package delta builds and applies chunk-level deltas for a file the receiver
// already holds in an older version.
//
// The receiver drives, because only it can see what is reusable: it publishes the
// hashes of its chunks, the sender compares its own chunks against them, and the
// receiver lays the result down by copying the chunks it already has and writing
// only the ones the sender had to transmit. Nothing here trusts the network: the
// caller verifies the assembled file's whole-file hash before it is renamed into
// place, and any mismatch means the caller falls back to a full send.
package delta

import (
	"fmt"
	"io"

	"crosssync/internal/chunk"
)

// Op is one instruction in a plan: either copy a chunk the receiver already has,
// or write the next chunk the sender transmitted. The order of Ops IS the order of
// the output file, so a plan that arrives truncated or reordered is detected by the
// final size and hash check rather than assembling something plausible.
type Op struct {
	Reuse  bool  // true: copy from the receiver's own file
	Index  int32 // Reuse: index into the receiver's chunk list; else index into Sent
	Length int32 // bytes this op writes
}

// Plan is the receiver's assembly recipe plus the sender's work list.
type Plan struct {
	Ops []Op
	// Send lists the sender's chunk indices that must be transmitted, in the
	// order the Ops expect them.
	Send []int32
}

// Match compares the receiver's chunk hashes with the sender's chunks and produces
// the plan. Duplicate hashes are consumed one-for-one, so a file with repeated
// regions reuses each copy at most as often as the receiver actually has one.
func Match(receiver []chunk.Chunk, sender []chunk.Chunk) Plan {
	avail := make(map[uint64][]int32, len(receiver))
	for i, c := range receiver {
		avail[c.Hash] = append(avail[c.Hash], int32(i))
	}
	p := Plan{Ops: make([]Op, 0, len(sender)), Send: make([]int32, 0, len(sender))}
	for i, c := range sender {
		if q := avail[c.Hash]; len(q) > 0 {
			p.Ops = append(p.Ops, Op{Reuse: true, Index: q[0], Length: c.Length})
			avail[c.Hash] = q[1:]
			continue
		}
		p.Send = append(p.Send, int32(i))
		p.Ops = append(p.Ops, Op{Reuse: false, Index: int32(i), Length: c.Length})
	}
	return p
}

// SentBytes is how many bytes the plan asks the sender to transmit.
func (p Plan) SentBytes(sender []chunk.Chunk) int64 {
	var n int64
	for _, i := range p.Send {
		n += int64(sender[i].Length)
	}
	return n
}

// Apply writes the assembled file to w. base is the receiver's existing file,
// sender is the new version's chunk list, and sent maps a sender chunk index to the
// bytes transmitted for it. Every op is checked against what it claims to write, so
// a missing or short chunk fails here instead of producing a short file.
func Apply(base io.ReaderAt, receiver []chunk.Chunk, sender []chunk.Chunk, sent map[int32][]byte, p Plan, w io.Writer) (int64, error) {
	var written int64
	buf := make([]byte, 0, 4<<20)
	for n, op := range p.Ops {
		var data []byte
		if op.Reuse {
			if int(op.Index) >= len(receiver) {
				return written, fmt.Errorf("delta: op %d reuses chunk %d of %d", n, op.Index, len(receiver))
			}
			src := receiver[op.Index]
			if cap(buf) < int(src.Length) {
				buf = make([]byte, src.Length)
			}
			buf = buf[:src.Length]
			if _, err := base.ReadAt(buf, src.Offset); err != nil && err != io.EOF {
				return written, fmt.Errorf("delta: read base chunk %d: %w", op.Index, err)
			}
			data = buf
		} else {
			b, ok := sent[op.Index]
			if !ok {
				return written, fmt.Errorf("delta: op %d needs sender chunk %d, not transmitted", n, op.Index)
			}
			if int32(len(b)) != sender[op.Index].Length {
				return written, fmt.Errorf("delta: sender chunk %d is %d bytes, plan says %d", op.Index, len(b), sender[op.Index].Length)
			}
			data = b
		}
		if _, err := w.Write(data); err != nil {
			return written, err
		}
		written += int64(len(data))
	}
	return written, nil
}
