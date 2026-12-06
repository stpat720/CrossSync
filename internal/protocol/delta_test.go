package protocol

import (
	"encoding/json"
	"testing"
)

// TestDeltaMessageRoundTrips pins the wire shape: a delta must survive
// encode/decode with its plan, reuse indices and chunk bytes intact, because a
// silently truncated plan produces a file assembled in the wrong order.
func TestDeltaMessageRoundTrips(t *testing.T) {
	in := Message{Type: MsgDeltaPlan, Delta: &DeltaMsg{
		Folder: "f", Path: "big.max", Phase: "plan",
		Plan:  []int32{1048576, -1, 262144},
		Reuse: []int32{7},
		Total: 3 << 20,
		Full:  "abc123",
	}}
	b, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	var out Message
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatal(err)
	}
	if out.Type != MsgDeltaPlan || out.Delta == nil {
		t.Fatalf("round trip lost the type: %+v", out)
	}
	if len(out.Delta.Plan) != 3 || out.Delta.Plan[1] != -1 || out.Delta.Reuse[0] != 7 {
		t.Fatalf("plan mangled: %+v", out.Delta)
	}
	if out.Delta.Full != "abc123" || out.Delta.Total != 3<<20 {
		t.Fatalf("verifier fields lost: %+v", out.Delta)
	}
}

// TestDeltaTypesAreAppended keeps the wire contract: new types take new numbers, so
// an older peer's decoder still reads every type it knows.
func TestDeltaTypesAreAppended(t *testing.T) {
	if MsgDeltaIndex <= MsgIndexAck || MsgDeltaPlan <= MsgDeltaIndex || MsgDeltaChunk <= MsgDeltaPlan || MsgDeltaEnd <= MsgDeltaChunk {
		t.Fatalf("delta types are not appended after index-ack: %d %d %d %d",
			MsgDeltaIndex, MsgDeltaPlan, MsgDeltaChunk, MsgDeltaEnd)
	}
	for _, ty := range []MsgType{MsgDeltaIndex, MsgDeltaPlan, MsgDeltaChunk, MsgDeltaEnd} {
		if ty.String() == "" || ty.String()[0] == 'u' {
			t.Fatalf("%d has no name", int(ty))
		}
	}
}
