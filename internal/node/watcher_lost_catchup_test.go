package node

import (
	"testing"
	"time"

	"github.com/fsnotify/fsnotify"
)

// TestLostWatchEventTriggersAFullCatchUpPass: an fsnotify overflow (kernel
// queue full) loses an unknown set of paths. The consumer is woken by Lost()
// and runs one full pass for the folder — the periodic walk is now a daily
// backstop, so a lost event cannot wait for it.
//
// The file is written BEFORE the watcher starts, so no watch event exists for
// it: only the catch-up pass can index it.
func TestLostWatchEventTriggersAFullCatchUpPass(t *testing.T) {
	root := t.TempDir()
	writeAt(t, root, "lost.txt", "written before the watcher started")
	n := newRegistryNode(t, map[string]string{"a": root})
	n.StartFolderWatchers()

	f := n.Folders["a"]
	n.watchMu.Lock()
	fw := n.watchers["a"]
	n.watchMu.Unlock()
	if fw == nil || fw.w == nil {
		t.Fatal("no watcher registered for folder a")
	}
	if _, live := liveEntry(t, f.Ix, "lost.txt"); live {
		t.Fatal("the file is already indexed before any pass — the test proves nothing")
	}

	// What the kernel does on an inotify queue overflow.
	fw.w.Fs.Errors <- fsnotify.ErrEventOverflow

	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, live := liveEntry(t, f.Ix, "lost.txt"); live {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("a lost watch event did not trigger a catch-up pass that indexed the file")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := n.WatcherMissed("a"); got != 1 {
		t.Fatalf("WatcherMissed(a) = %d, want 1", got)
	}
	if got := n.WatcherMissed("no-such-folder"); got != 0 {
		t.Fatalf("WatcherMissed(unknown) = %d, want 0", got)
	}
}
