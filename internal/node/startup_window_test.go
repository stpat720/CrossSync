package node

import (
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

// Step 3 — the startup window. The daemon installs its watches BEFORE the first
// index pass (main.go: StartFolderWatchers, then ScanAllFirstPass): a write that
// lands after the walk has passed its directory is reported by the watcher, and
// a write that landed before the watch existed is seen by the pass that
// follows. This blocks the first pass mid-hash (the walk has passed the
// directory by then), writes a new file, and requires it to be indexed WITHOUT
// a second event and WITHOUT waiting for a walk — while the folder is still
// first-pass pending and unadvertised.
func TestWriteDuringFirstPassIsIndexedByTheWatcher(t *testing.T) {
	root := t.TempDir()
	n := newRegistryNode(t, map[string]string{"data": root})
	f := n.Folders["data"]
	if err := os.WriteFile(filepath.Join(root, "early.txt"), []byte("present before the restart"), 0o644); err != nil {
		t.Fatal(err)
	}

	entered := make(chan struct{})
	release := make(chan struct{})
	var blocked atomic.Bool
	f.Scanner.SetHashHook(func(string) {
		if blocked.CompareAndSwap(false, true) {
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

	n.SetStartupScanning(true)
	n.StartFolderWatchers() // the boot order: watches first, then the walk
	walkDone := make(chan struct{})
	go func() {
		defer close(walkDone)
		_ = n.ScanAllFirstPass()
	}()
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the first pass never reached its hash phase")
	}
	// The walk has passed the directory (it is hashing a file it found there),
	// so only a watch can report a file created now.
	if err := os.WriteFile(filepath.Join(root, "during-restart.txt"), []byte("written while the first pass ran"), 0o644); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		_, ok, err := f.Ix.Get("during-restart.txt")
		if err != nil {
			t.Fatal(err)
		}
		if ok {
			break
		}
		if time.Now().After(deadline) {
			close(release)
			<-walkDone
			t.Fatal("a file written while the first pass was hashing was not indexed by the watcher (it would wait for the next full walk)")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !n.FolderIndexing("data") {
		t.Fatal("the first-pass mark was cleared while the first pass was still blocked on its hash")
	}
	if adv := n.advertisedFolders(7); len(adv) != 0 {
		t.Fatalf("advertised %v while the first pass was still running, want nothing", adv)
	}
	close(release)
	select {
	case <-walkDone:
	case <-time.After(30 * time.Second):
		t.Fatal("the first pass did not finish after the hash hook was released")
	}
	f.Scanner.SetHashHook(nil)
	for _, name := range []string{"early.txt", "during-restart.txt"} {
		if _, ok, err := f.Ix.Get(name); err != nil || !ok {
			t.Fatalf("%s not indexed after the first pass finished (ok=%v err=%v)", name, ok, err)
		}
	}
	if n.FolderIndexing("data") {
		t.Fatal("first pass finished but the folder is still marked first-pass pending")
	}
}

// A directory created and populated in one go (a copy, an unzip, an SMB client
// doing mkdir + writes in the same instant): the watcher sees only the
// directory's own CREATE event, adds a watch for it, and the directory goes
// into the batch so the path-scoped pass walks it. The files must be indexed
// without a full walk and without a second event.
func TestDirectoryCreatedAndPopulatedInOneGoIsNotMissed(t *testing.T) {
	root := t.TempDir()
	n := newRegistryNode(t, map[string]string{"data": root})
	n.StartFolderWatchers()
	f := n.Folders["data"]

	const files = 5
	dir := filepath.Join(root, "burst")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < files; i++ {
		if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("f%d.txt", i)), []byte("burst file"), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	deadline := time.Now().Add(15 * time.Second)
	for {
		missing := 0
		for i := 0; i < files; i++ {
			_, ok, err := f.Ix.Get(fmt.Sprintf("burst/f%d.txt", i))
			if err != nil {
				t.Fatal(err)
			}
			if !ok {
				missing++
			}
		}
		if missing == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d of %d files in a directory created and populated in one go were not indexed within 15 s (no full walk ran)", missing, files)
		}
		time.Sleep(10 * time.Millisecond)
	}
	// The batch is written to the index just before the pass ends and records
	// itself: the files can be visible a moment before Scoped.Passes moves.
	// Wait for the accounting instead of reading it once (CI flake 12:46 on a
	// run of identical code: files indexed, Scoped.Passes still 0).
	deadline = time.Now().Add(5 * time.Second)
	for n.scanSnapshot("data").Scoped.Passes == 0 {
		if time.Now().After(deadline) {
			t.Fatal("files were indexed with no scoped pass: they did not come through the watcher")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if st := n.scanSnapshot("data"); st.Started != 0 || st.Running {
		t.Fatalf("a full walk ran (started=%d running=%v): the burst must be caught by the watcher path", st.Started, st.Running)
	}
}
