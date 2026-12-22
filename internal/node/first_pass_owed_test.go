package node

import (
	"testing"
	"time"
)

// Rung 123 on the live pair: NAS-02's TestSync sat with startup_scanning=true,
// its first pass never started (started=0), firstPassPending stuck set, so the
// folder was never advertised to Tower and no session ever opened.
//
// A folder PAUSED when the daemon starts is skipped by the startup walk, and a
// folder a pause cancels mid-pass is abandoned — both keep firstPassPending
// (the index is not complete and must not be published). Nothing then ever
// clears it: the safety walk skipped folders on the mark, and RequestRescan
// (what the resume handler calls) answered "first index pass still running"
// forever. Resuming must be able to run that owed pass and clear the mark.
func TestResumeAfterPausedStartRunsFirstPassAndAdvertises(t *testing.T) {
	n, roots := startupFixture(t, "data")

	if err := n.SetFolderPaused("data", true); err != nil {
		t.Fatal(err)
	}
	n.SetStartupScanning(true)
	if err := n.ScanAllFirstPass(); err != nil {
		t.Fatalf("startup walk: %v", err)
	}
	if !n.FolderIndexing("data") {
		t.Fatal("the skipped first pass cleared firstPassPending: a folder paused at start was never indexed")
	}
	if n.FirstPassServing("data") {
		t.Fatal("the startup walk claims ownership of a folder it skipped")
	}
	if adv := n.advertisedFolders(7); len(adv) != 0 {
		t.Fatalf("advertised %v with nothing indexed, want nothing", adv)
	}
	if n.StartupScanning() {
		t.Fatal("StartupScanning counts a paused folder")
	}

	// Resume, then the rescan the resume handler issues: this IS the first pass.
	if err := n.SetFolderPaused("data", false); err != nil {
		t.Fatal(err)
	}
	queued, _, err := n.RequestRescan("data", false)
	if err != nil {
		t.Fatalf("rescan on resume = %v, want it to run the owed first pass", err)
	}
	if queued {
		t.Fatal("rescan on resume was queued on an unpaused folder")
	}
	if n.FolderIndexing("data") {
		t.Fatal("the completed first pass left firstPassPending set")
	}
	if adv := n.advertisedFolders(7); len(adv) != 1 || adv[0] != "data" {
		t.Fatalf("advertised %v after the resumed first pass, want [data]", adv)
	}
	if got := liveFileCount(n.Folders["data"]); got != 1 {
		t.Fatalf("index holds %d files after the resumed first pass, want 1 (root %s)", got, roots["data"])
	}
}

// The safety walk must adopt a first pass that is owed with no owner, not skip
// it on the mark: a paused folder resumed without any rescan request would
// otherwise stay unindexed until the next restart.
func TestSafetyWalkAdoptsOwedFirstPass(t *testing.T) {
	n, _ := startupFixture(t, "data")

	if err := n.SetFolderPaused("data", true); err != nil {
		t.Fatal(err)
	}
	n.SetStartupScanning(true)
	if err := n.ScanAllFirstPass(); err != nil {
		t.Fatalf("startup walk: %v", err)
	}
	if err := n.SetFolderPaused("data", false); err != nil {
		t.Fatal(err)
	}
	if !n.FolderIndexing("data") {
		t.Fatal("the mark was cleared without a pass")
	}
	if err := n.ScanAll(); err != nil {
		t.Fatalf("safety walk: %v", err)
	}
	if n.FolderIndexing("data") {
		t.Fatal("the safety walk skipped a folder whose first pass nobody was serving")
	}
	if adv := n.advertisedFolders(7); len(adv) != 1 || adv[0] != "data" {
		t.Fatalf("advertised %v after the safety walk, want [data]", adv)
	}
}

// A folder's watcher is skipped while it is paused, so resuming it has to
// install one: otherwise its SMB changes wait for the safety walk (up to
// scan.full_max) instead of being seen by the watcher.
func TestResumeInstallsTheFoldersWatcher(t *testing.T) {
	root := t.TempDir()
	n := newRegistryNode(t, map[string]string{"data": root})
	if err := n.SetFolderPaused("data", true); err != nil {
		t.Fatal(err)
	}
	n.StartFolderWatchers()
	if n.Watching("data") {
		t.Fatal("a paused folder got a watcher: its tree was walked for events nobody reads")
	}
	if err := n.SetFolderPaused("data", false); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for !n.Watching("data") {
		if time.Now().After(deadline) {
			t.Fatal("resuming a folder did not install its watcher: its changes would wait for the safety walk")
		}
		time.Sleep(10 * time.Millisecond)
	}
}
