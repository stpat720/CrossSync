package delta

import (
	"bytes"
	"math/rand"
	"testing"

	"crosssync/internal/chunk"
)

func blob(n int, seed int64) []byte {
	r := rand.New(rand.NewSource(seed))
	b := make([]byte, n)
	_, _ = r.Read(b)
	return b
}

// TestIdenticalFileSendsNothing: the hash match must recognise a file that did not
// change, or the delta path silently re-sends everything.
func TestIdenticalFileSendsNothing(t *testing.T) {
	base := blob(6<<20, 11)
	recv := chunk.SplitBytes(base, 0)
	send := chunk.SplitBytes(base, 0)
	p := Match(recv, send)
	if got := p.SentBytes(send); got != 0 {
		t.Fatalf("identical file asks for %d bytes", got)
	}
	var out bytes.Buffer
	n, err := Apply(bytes.NewReader(base), recv, send, nil, p, &out)
	if err != nil {
		t.Fatal(err)
	}
	if n != int64(len(base)) || !bytes.Equal(out.Bytes(), base) {
		t.Fatalf("assembly differs from the original (%d bytes written)", n)
	}
}

// TestInsertionSendsOnlyTheEdit is the phase's acceptance property: an edit must
// cost roughly the edited region, not the file. Applying base + transmitted chunks
// must reproduce the new file byte for byte.
func TestInsertionSendsOnlyTheEdit(t *testing.T) {
	base := blob(16<<20, 12)
	edited := append(append(append([]byte{}, base[:2<<20]...), blob(64<<10, 13)...), base[2<<20:]...)

	recv := chunk.SplitBytes(base, 0)
	send := chunk.SplitBytes(edited, 0)
	p := Match(recv, send)
	sentBytes := p.SentBytes(send)
	ratio := float64(sentBytes) / float64(len(edited))
	t.Logf("%d chunks -> sent %d of %d bytes (%.1f%%)", len(send), sentBytes, len(edited), ratio*100)
	if ratio > 0.35 {
		t.Fatalf("a 64 KiB insertion cost %.0f%% of a 16 MiB file: matching is not reusing chunks", ratio*100)
	}

	// Transmit exactly what the plan asks for, then assemble.
	sent := map[int32][]byte{}
	for _, i := range p.Send {
		c := send[i]
		sent[i] = edited[c.Offset : c.Offset+int64(c.Length)]
	}
	var out bytes.Buffer
	if _, err := Apply(bytes.NewReader(base), recv, send, sent, p, &out); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(out.Bytes(), edited) {
		t.Fatalf("assembled %d bytes, want %d, content differs", out.Len(), len(edited))
	}
}

// TestMissingChunkFailsLoudly: a delta that did not receive everything must error,
// never write a short or mixed file that could then be renamed into place.
func TestMissingChunkFailsLoudly(t *testing.T) {
	base := blob(4<<20, 14)
	edited := append(append(append([]byte{}, base[:1<<20]...), blob(32<<10, 15)...), base[1<<20:]...)
	recv := chunk.SplitBytes(base, 0)
	send := chunk.SplitBytes(edited, 0)
	p := Match(recv, send)
	var out bytes.Buffer
	if _, err := Apply(bytes.NewReader(base), recv, send, map[int32][]byte{}, p, &out); err == nil {
		t.Fatal("a plan with no transmitted chunks assembled anyway")
	}
}
