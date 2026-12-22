package main

import (
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"crosssync/internal/node"
)

// TestBootOrderInstallsWatchersBeforeTheFirstPass pins the daemon's boot order
// (startWatchersAndFirstPass): the folder must ALREADY be watched when the
// first pass hashes its first file, so a write that lands after the walk has
// passed its directory is reported by the watcher instead of waiting for the
// next full walk. Then a file written while the first pass is still hashing
// (the docker-restart window) must be indexed without a second event.
func TestBootOrderInstallsWatchersBeforeTheFirstPass(t *testing.T) {
	cfg, root := startupCfg(t)
	n, err := node.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = n.Close() })
	n.Logf = t.Logf

	f := n.Folders["data"]
	entered := make(chan struct{})
	release := make(chan struct{})
	var blocked atomic.Bool
	var watchedAtFirstHash atomic.Bool
	f.Scanner.SetHashHook(func(string) {
		if blocked.CompareAndSwap(false, true) {
			watchedAtFirstHash.Store(n.Watching("data"))
			close(entered)
			<-release
		}
	})
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
		f.Scanner.SetHashHook(nil)
	})

	// Deterministic ordering pin: when the walk is about to be launched the
	// folder must already be watched, and no scan may have started yet.
	var sawWatching, sawRunning atomic.Bool
	oldHook := bootOrderHook
	bootOrderHook = func(nn *node.Node) {
		sawWatching.Store(nn.Watching("data"))
		sawRunning.Store(nn.ScanRunning("data"))
	}
	t.Cleanup(func() { bootOrderHook = oldHook })
	walkDone := startWatchersAndFirstPass(n, newSyncKicker(func() {}))
	if !sawWatching.Load() {
		t.Fatal("the first pass was launched before the folder's watcher was installed: a write after the walk has passed its directory would wait for the next full walk")
	}
	if sawRunning.Load() {
		t.Fatal("a scan was already running before the first pass was launched")
	}
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the first pass never reached its hash phase")
	}
	if !watchedAtFirstHash.Load() {
		t.Fatal("the first pass hashed before the folder had a watcher: a write during the restart/walk would wait for the next full walk")
	}
	if !n.FolderIndexing("data") {
		t.Fatal("the folder is not marked first-pass pending while the first pass is mid-hash")
	}

	// A write during the restart window: the first pass is still hashing and
	// has already walked this directory.
	if err := os.WriteFile(filepath.Join(root, "during-restart.txt"), []byte("written mid-restart"), 0o644); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, ok, err := f.Ix.Get("during-restart.txt"); err != nil {
			t.Fatal(err)
		} else if ok {
			break
		}
		if time.Now().After(deadline) {
			close(release)
			<-walkDone
			t.Fatal("a write during the startup walk was not indexed by the watcher (no second event was sent)")
		}
		time.Sleep(10 * time.Millisecond)
	}
	close(release)
	select {
	case <-walkDone:
	case <-time.After(30 * time.Second):
		t.Fatal("the first pass did not finish after the hook was released")
	}
	for _, name := range []string{"a.txt", "b.txt", "during-restart.txt"} {
		if _, ok, err := f.Ix.Get(name); err != nil || !ok {
			t.Fatalf("%s missing from the index after the first pass (ok=%v err=%v)", name, ok, err)
		}
	}
	if n.FolderIndexing("data") {
		t.Fatal("first pass done but the folder is still marked first-pass pending")
	}
}
