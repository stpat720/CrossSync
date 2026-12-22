package node

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"crosssync/internal/config"
)

// A freshly saved file is held by the settle gate on the first scoped pass and
// promoted by the follow-up pass ~settleSeconds later. That follow-up used to
// discard its applied count, so no sync round was kicked and the change waited
// for the next 10 s tick (measured live: indexed at 11.8 s, on the peer at
// 21.3 s instead of ~12-13 s). The follow-up must kick like the first pass.
func TestSettleFollowUpPassKicksSync(t *testing.T) {
	root := t.TempDir()
	cfg := &config.Config{
		Device:  config.Device{ID: 1, Name: "a"},
		MetaDir: t.TempDir(),
		Folders: []config.Folder{{ID: "data", Path: root, ConflictPolicy: "conflict-copy", SettleScans: 2, SettleSeconds: 1}},
	}
	n, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Close() })

	kicks := make(chan struct{}, 4)
	n.SetWatcherKick(func() { kicks <- struct{}{} })

	if err := os.WriteFile(filepath.Join(root, "fresh.txt"), []byte("fresh save"), 0o644); err != nil {
		t.Fatal(err)
	}
	applied, err := n.ScanFolderPaths("data", []string{"fresh.txt"})
	if err != nil {
		t.Fatalf("first scoped pass: %v", err)
	}
	if applied != 0 {
		t.Fatalf("first pass applied %d changes, want 0 (the settle gate must hold a fresh file)", applied)
	}
	select {
	case <-kicks:
		t.Fatal("a kick arrived before the follow-up pass: the first pass applied nothing")
	case <-time.After(500 * time.Millisecond):
	}

	deadline := time.After(10 * time.Second)
	select {
	case <-kicks:
	case <-deadline:
		t.Fatal("the settle follow-up pass applied the file but did not kick a sync round: the change waits for the next tick")
	}
	if got := liveFileCount(n.Folders["data"]); got != 1 {
		t.Fatalf("index holds %d files after the follow-up, want 1", got)
	}
}

// A full walk that applied changes — the startup catch-up after a restart, or
// the safety walk finding an event nobody reported — must kick a sync round too,
// or the change waits for the next 10 s tick (measured live: the startup walk
// indexed a file 0.8 s after the daemon came up and the peer got it 10.9 s
// later).
func TestScanAllKicksWhenItAppliesChanges(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "missed.txt"), []byte("event nobody reported"), 0o644); err != nil {
		t.Fatal(err)
	}
	n := newRegistryNode(t, map[string]string{"data": root})
	kicks := make(chan struct{}, 4)
	n.SetWatcherKick(func() { kicks <- struct{}{} })

	if err := n.ScanAll(); err != nil {
		t.Fatalf("ScanAll: %v", err)
	}
	select {
	case <-kicks:
	case <-time.After(2 * time.Second):
		t.Fatal("a walk that applied a change did not kick a sync round: the change waits for the next tick")
	}

	// A walk that finds nothing must not kick.
	if err := n.ScanAll(); err != nil {
		t.Fatalf("second ScanAll: %v", err)
	}
	select {
	case <-kicks:
		t.Fatal("a walk that applied nothing kicked a sync round")
	case <-time.After(300 * time.Millisecond):
	}
}
