package sync

import (
	"testing"

	"crosssync/internal/events"
	"crosssync/internal/index"
)

// TestApplyDeletionsIsOneTransaction pins the fix for a throughput hole the
// audit found: the per-file apply path commits one SQLite transaction per
// tombstone (~8-11 s on the live 1.06M-row index), so a 500-file delete took 90
// minutes and a 100k cleanup would take days. The batch must delete every path,
// emit one event each, and write them in a SINGLE index transaction.
func TestApplyDeletionsIsOneTransaction(t *testing.T) {
	n := newNode(t, 1, "f", "conflict-copy", nil)
	names := []string{"batch/a.txt", "batch/b.txt", "batch/c.txt", "batch/d.txt"}
	for _, name := range names {
		n.writeFile(t, name, "content-"+name)
	}
	n.scanAndApply(t)
	n.engine.SetInFlight(nil)

	// The peer tombstones all four.
	peer := make([]*index.FileInfo, 0, len(names))
	for _, name := range names {
		fi, ok, err := n.ix.Get(name)
		if err != nil || !ok {
			t.Fatalf("%s not in index: ok=%v err=%v", name, ok, err)
		}
		peer = append(peer, &index.FileInfo{Name: name, Type: index.TypeFile,
			Deleted: true, Version: fi.Version.Bump(1).Bump(2)})
	}
	n.engine.SetPeerIndex(2, peer, false)

	// OnEvents (the batch hook) must be used: one durable write for the whole
	// pass, not one per path. A per-path event row cost ~11 s on the live pair.
	emitted := map[string]int{}
	batches := 0
	n.engine.OnEvent = nil
	n.engine.OnEvents = func(evs []*events.Event) {
		batches++
		for _, ev := range evs {
			emitted[ev.Path]++
		}
	}

	before := n.ix.WriteSeq()
	applied, err := n.engine.ApplyDeletions(names, 2)
	if err != nil {
		t.Fatalf("ApplyDeletions: %v", err)
	}
	if applied != len(names) {
		t.Fatalf("applied %d, want %d", applied, len(names))
	}
	if batches != 1 {
		t.Fatalf("event batches = %d, want 1 (one durable write for the pass)", batches)
	}
	if got := n.ix.WriteSeq() - before; got != 1 {
		t.Fatalf("index transactions = %d, want 1 (batched): a per-file commit is the 11 s/file bug", got)
	}
	for _, name := range names {
		fi, ok, _ := n.ix.Get(name)
		if !ok || !fi.Deleted {
			t.Fatalf("%s not tombstoned after ApplyDeletions", name)
		}
		if emitted[name] != 1 {
			t.Fatalf("%s emitted %d event(s), want 1", name, emitted[name])
		}
	}
}
