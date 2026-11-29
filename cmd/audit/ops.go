package main

import (
	"archive/tar"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
	"strings"
	"time"
)

// TestdataDir is the only subtree the daemon will let a generator write to, and
// therefore the only place this audit may put anything. Every mutating call is
// refused unless the directory it names is inside it.
const TestdataDir = "testdata/"

// guardSandbox refuses to run a mutation outside testdata/. The daemon enforces
// this too (testgen.resolve); this is the second lock, because a harness that
// can only be safe when the server is safe is not safe.
func guardSandbox(dir string) error {
	d := path.Clean("/" + strings.TrimSpace(dir))
	if !strings.HasPrefix(d, "/"+TestdataDir[:len(TestdataDir)-1]+"/") && d != "/"+TestdataDir[:len(TestdataDir)-1] {
		return fmt.Errorf("refusing %q: the audit may only write under %s", dir, TestdataDir)
	}
	return nil
}

// backup downloads /api/backup, writes it, and reports what it contains: the
// point of taking one before a destructive-feeling test is being able to prove
// you have one, and to check its index snapshots are real SQLite files.
func backup(base, out string) error {
	cl := &http.Client{Timeout: 15 * time.Minute}
	resp, err := cl.Get(strings.TrimRight(base, "/") + "/api/backup")
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != 200 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("backup: HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(b)))
	}
	f, err := os.Create(out)
	if err != nil {
		return err
	}
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(f, h), resp.Body)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	members, indexDBs, err := inspectBackup(out)
	if err != nil {
		return fmt.Errorf("backup written (%d bytes) but unreadable: %w", n, err)
	}
	fmt.Printf("backup: %s\n  bytes=%d sha256=%s\n  members=%d index_snapshots=%d\n",
		out, n, hex.EncodeToString(h.Sum(nil)), members, indexDBs)
	for _, m := range []string{"config.yaml", "MANIFEST.txt"} {
		if !containsMember(out, m) {
			return fmt.Errorf("backup is missing %s — restore would be incomplete", m)
		}
	}
	// Every folder the daemon knows must be IN the archive. A backup that
	// silently omits the big index (VACUUM INTO needs as much temp space as the
	// database) looks successful and restores a node that has to re-walk a
	// million files — or, worse, one that reports a smaller index than the disk.
	folders, err := fetchFolderIDs(base)
	if err != nil {
		return fmt.Errorf("backup: cannot list folders to verify against: %w", err)
	}
	have, err := indexMembers(out)
	if err != nil {
		return err
	}
	var missing []string
	for _, id := range folders {
		if !have[id] {
			missing = append(missing, id)
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("backup is missing the index snapshot for %d folder(s): %s — "+
			"the daemon logs why (usually no temp space for VACUUM INTO); this archive is not a safe restore point",
			len(missing), strings.Join(missing, ", "))
	}
	return nil
}

// fetchFolderIDs lists the folder ids the daemon serves, so a backup can be
// checked for completeness rather than for "at least one index".
func fetchFolderIDs(base string) ([]string, error) {
	cl := &http.Client{Timeout: 30 * time.Second}
	resp, err := cl.Get(strings.TrimRight(base, "/") + "/api/folders")
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("GET /api/folders: HTTP %d", resp.StatusCode)
	}
	var rows []struct {
		ID string `json:"id"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&rows); err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(rows))
	for _, r := range rows {
		if r.ID != "" {
			ids = append(ids, r.ID)
		}
	}
	return ids, nil
}

// indexMembers reports which folder ids have a valid SQLite snapshot in the
// archive.
func indexMembers(file string) (map[string]bool, error) {
	out := map[string]bool{}
	f, err := os.Open(file)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	gz, err := gzip.NewReader(f)
	if err != nil {
		return nil, err
	}
	tr := tar.NewReader(gz)
	for {
		h, err := tr.Next()
		if err == io.EOF {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		name := strings.TrimPrefix(h.Name, "index/")
		if name == h.Name || !strings.HasSuffix(name, ".db") {
			continue
		}
		head := make([]byte, 16)
		if _, err := io.ReadFull(tr, head); err == nil && strings.HasPrefix(string(head), "SQLite format 3") {
			out[strings.TrimSuffix(name, ".db")] = true
		}
	}
}

func inspectBackup(file string) (members, indexDBs int, err error) {
	f, err := os.Open(file)
	if err != nil {
		return 0, 0, err
	}
	defer func() { _ = f.Close() }()
	gz, err := gzip.NewReader(f)
	if err != nil {
		return 0, 0, err
	}
	tr := tar.NewReader(gz)
	for {
		h, err := tr.Next()
		if err == io.EOF {
			return members, indexDBs, nil
		}
		if err != nil {
			return members, indexDBs, err
		}
		members++
		if strings.HasPrefix(h.Name, "index/") && strings.HasSuffix(h.Name, ".db") {
			head := make([]byte, 16)
			if _, err := io.ReadFull(tr, head); err == nil && strings.HasPrefix(string(head), "SQLite format 3") {
				indexDBs++
			}
		}
	}
}

func containsMember(file, want string) bool {
	f, err := os.Open(file)
	if err != nil {
		return false
	}
	defer func() { _ = f.Close() }()
	gz, err := gzip.NewReader(f)
	if err != nil {
		return false
	}
	tr := tar.NewReader(gz)
	for {
		h, err := tr.Next()
		if err != nil {
			return false
		}
		if h.Name == want {
			return true
		}
	}
}

// testgenSpec mirrors the fields the daemon's testdata endpoint accepts. Keeping
// our own copy means a daemon-side rename surfaces as a 400 rather than a silent
// no-op.
type testgenSpec struct {
	Kind       string `json:"kind"`
	Dir        string `json:"dir"`
	To         string `json:"to,omitempty"`
	Files      int    `json:"files,omitempty"`
	Size       int64  `json:"size,omitempty"`
	Seed       int64  `json:"seed,omitempty"`
	StartAt    int    `json:"start_at,omitempty"`
	MTime      int64  `json:"mtime,omitempty"`
	GapSeconds int    `json:"gap_seconds,omitempty"`
	Confirm    bool   `json:"confirm"`
}

type testgenResult struct {
	Kind    string `json:"kind"`
	Dir     string `json:"dir"`
	Files   int    `json:"files"`
	Bytes   int64  `json:"bytes"`
	Elapsed int64  `json:"elapsed_ms"`
}

// seed generates (or adds to) the sandbox corpus through the daemon, so content
// is produced by the code under test rather than by the harness.
func seed(base, folder string, spec testgenSpec) (testgenResult, error) {
	var out testgenResult
	if err := guardSandbox(spec.Dir); err != nil {
		return out, err
	}
	spec.Confirm = true
	body, _ := json.Marshal(spec)
	cl := &http.Client{Timeout: 30 * time.Minute}
	resp, err := cl.Post(strings.TrimRight(base, "/")+"/api/folders/"+folder+"/testdata", "application/json", strings.NewReader(string(body)))
	if err != nil {
		return out, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != 200 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return out, fmt.Errorf("testdata %s: HTTP %d: %s", spec.Kind, resp.StatusCode, strings.TrimSpace(string(b)))
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return out, err
	}
	fmt.Printf("seed %s dir=%s files=%d bytes=%d in %dms\n", out.Kind, out.Dir, out.Files, out.Bytes, out.Elapsed)
	return out, nil
}

// snap is a point-in-time view used for the outside-the-sandbox invariant: the
// folder's numbers must move by exactly the sandbox's own delta, no more.
type snap struct {
	Taken    int64  `json:"taken"`
	Device   string `json:"device"`
	Version  string `json:"version"`
	Folder   string `json:"folder"`
	Files    int64  `json:"files"`
	Size     int64  `json:"size"`
	Pending  int    `json:"pending_files"`
	Drift    int    `json:"drift_missing"`
	DriftUnk int    `json:"drift_unknown"`
	LastSync *int64 `json:"last_sync,omitempty"`
}

func snapshot(base, folder, out string) error {
	v, err := fetchStatus(base)
	if err != nil {
		return err
	}
	i, ok := v.folder(folder)
	if !ok {
		return fmt.Errorf("folder %q not found on %s", folder, base)
	}
	f := v.Folders[i]
	s := snap{Taken: time.Now().Unix(), Device: v.Device, Version: v.Version, Folder: folder,
		Files: f.Files, Size: f.Size, Pending: f.PendingFiles, Drift: f.DriftMissing, DriftUnk: f.DriftUnknown}
	if out == "" {
		b, _ := json.MarshalIndent(s, "", "  ")
		fmt.Println(string(b))
		return nil
	}
	b, _ := json.MarshalIndent(s, "", "  ")
	if err := os.WriteFile(out, b, 0o644); err != nil {
		return err
	}
	fmt.Printf("snapshot: %s (files=%d size=%d drift=%d/%d)\n", out, s.Files, s.Size, s.Drift, s.DriftUnk)
	return nil
}

// diffSnapshots reports the delta between two views and, given the sandbox's own
// expected file/byte delta, whether anything outside it moved.
func diffSnapshots(before, after string, sandboxFiles int, sandboxBytes int64) error {
	var a, b snap
	for _, x := range []struct {
		p string
		v *snap
	}{{before, &a}, {after, &b}} {
		data, err := os.ReadFile(x.p)
		if err != nil {
			return err
		}
		if err := json.Unmarshal(data, x.v); err != nil {
			return err
		}
	}
	df := b.Files - a.Files
	db := b.Size - a.Size
	fmt.Printf("delta: files %+d, bytes %+d (sandbox wrote %d files, %d bytes)\n", df, db, sandboxFiles, sandboxBytes)
	if df != int64(sandboxFiles) || db != sandboxBytes {
		return fmt.Errorf("the folder moved by more than the sandbox did: files %+d vs %d, bytes %+d vs %d — something outside testdata/ changed",
			df, sandboxFiles, db, sandboxBytes)
	}
	if b.Drift != 0 || b.DriftUnk != 0 {
		return fmt.Errorf("drift after the phase: missing=%d unknown=%d, want 0/0", b.Drift, b.DriftUnk)
	}
	return nil
}
