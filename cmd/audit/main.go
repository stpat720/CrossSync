// Command audit drives the CrossSync battle-test defined in docs/audit-plan.md.
//
// It is deliberately a separate binary from the daemon: the audit must be able to
// point two daemons at a scratch share, mutate it 300k files at a time, and fail
// loudly, without any of that code being reachable from production.
//
// Implemented today: plan, gen, check. The mutating phases (P1–P9) are specified
// in docs/audit-plan.md and land one per pass; each one is a subcommand here so
// the report format and the gates stay in one place.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"
)

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	cmd, args := os.Args[1], os.Args[2:]
	switch cmd {
	case "plan":
		plan()
	case "gen":
		fs := flag.NewFlagSet("gen", flag.ExitOnError)
		root := fs.String("root", "", "corpus root, INSIDE the folder's testdata/ subtree")
		files := fs.Int("files", 300000, "small files to create")
		big := fs.Int("big", 40, "large files to create")
		bigMB := fs.Int("bigsize", 4096, "size of each large file, MiB")
		dirs := fs.Int("dirs", 120, "project directories")
		_ = fs.Parse(args)
		if *root == "" {
			fatal("gen: -root is required")
		}
		if err := guardSandbox(strings.ReplaceAll(*root, "\\", "/")); err != nil {
			fatal("gen: %v", err)
		}
		if err := generate(*root, *files, *dirs, *big, int64(*bigMB)<<20); err != nil {
			fatal("gen: %v", err)
		}
	case "backup":
		fs := flag.NewFlagSet("backup", flag.ExitOnError)
		url := fs.String("url", "", "daemon base URL")
		out := fs.String("out", "", "file to write the tar.gz to")
		_ = fs.Parse(args)
		if *url == "" || *out == "" {
			fatal("backup: -url and -out are required")
		}
		if err := backup(*url, *out); err != nil {
			fatal("backup: %v", err)
		}
	case "restore-check":
		fs := flag.NewFlagSet("restore-check", flag.ExitOnError)
		file := fs.String("archive", "", "backup tar.gz to verify")
		_ = fs.Parse(args)
		if *file == "" {
			fatal("restore-check: -archive is required")
		}
		members, dbs, err := inspectBackup(*file)
		if err != nil {
			fatal("restore-check: %v", err)
		}
		if members == 0 || dbs == 0 {
			fatal("restore-check: %d members, %d valid index snapshots — not restorable", members, dbs)
		}
		fmt.Printf("restore-check: ok — %d members, %d index snapshot(s)\n"+
			"  restore: stop the daemon, untar config.yaml/cert.pem/key.pem over /config,\n"+
			"  place index/<folder>.db as <meta_dir>/<folder>/index.db, start the daemon.\n", members, dbs)
	case "seed":
		fs := flag.NewFlagSet("seed", flag.ExitOnError)
		url := fs.String("url", "", "daemon base URL")
		folder := fs.String("folder", "", "folder id")
		dir := fs.String("dir", TestdataDir+"audit", "sandbox dir (must be under testdata/)")
		kind := fs.String("kind", "base", "base|add|modify|rename|truncate|cleanup")
		files := fs.Int("files", 0, "files to create")
		size := fs.Int64("size", 0, "bytes per file")
		seedVal := fs.Int64("seed", 1, "deterministic content seed")
		start := fs.Int("start", 0, "first file number")
		gap := fs.Int("gap", 1, "seconds between deterministic mtimes")
		_ = fs.Parse(args)
		if *url == "" || *folder == "" {
			fatal("seed: -url and -folder are required")
		}
		_, err := seed(*url, *folder, testgenSpec{Kind: *kind, Dir: *dir, Files: *files,
			Size: *size, Seed: *seedVal, StartAt: *start, GapSeconds: *gap})
		if err != nil {
			fatal("seed: %v", err)
		}
	case "snapshot":
		fs := flag.NewFlagSet("snapshot", flag.ExitOnError)
		url := fs.String("url", "", "daemon base URL")
		folder := fs.String("folder", "", "folder id")
		out := fs.String("out", "", "file to write (empty = stdout)")
		_ = fs.Parse(args)
		if *url == "" || *folder == "" {
			fatal("snapshot: -url and -folder are required")
		}
		if err := snapshot(*url, *folder, *out); err != nil {
			fatal("snapshot: %v", err)
		}
	case "diff":
		fs := flag.NewFlagSet("diff", flag.ExitOnError)
		before := fs.String("before", "", "snapshot before the phase")
		after := fs.String("after", "", "snapshot after the phase")
		sf := fs.Int("sandbox-files", 0, "files the sandbox wrote")
		sb := fs.Int64("sandbox-bytes", 0, "bytes the sandbox wrote")
		_ = fs.Parse(args)
		if *before == "" || *after == "" {
			fatal("diff: -before and -after are required")
		}
		if err := diffSnapshots(*before, *after, *sf, *sb); err != nil {
			fatal("diff: %v", err)
		}
	case "run":
		fs := flag.NewFlagSet("run", flag.ExitOnError)
		a := fs.String("a", "", "daemon A base URL")
		b := fs.String("b", "", "daemon B base URL")
		folder := fs.String("folder", "", "folder id")
		dir := fs.String("dir", TestdataDir+"audit-2026-11", "sandbox dir under testdata/")
		aRoot := fs.String("a-root", "", "local mount of A's share (e.g. Q:/) — write/cleanup locally, no folder lock")
		phases := fs.String("phases", "P1,P3,P4,P6", "comma-separated phase list")
		files := fs.Int("files", 100000, "small files for P1")
		size := fs.Int64("size", 1024, "bytes per small file")
		big := fs.Int64("big", 0, "one large file of this many bytes (P1)")
		out := fs.String("out", "audit-report.json", "report file")
		clean := fs.Bool("clean", false, "delete the previous sandbox first (opt-in: its deletions move the baseline)")
		_ = fs.Parse(args)
		if *a == "" || *b == "" || *folder == "" {
			fatal("run: -a, -b and -folder are required")
		}
		if err := guardSandbox(*dir); err != nil {
			fatal("run: %v", err)
		}
		var list []string
		for _, p := range strings.Split(*phases, ",") {
			if p = strings.TrimSpace(p); p != "" {
				list = append(list, p)
			}
		}
		if err := runPhases(list, *a, *b, *folder, *dir, *aRoot, *files, *size, *big, *out, *clean); err != nil {
			fatal("run: %v", err)
		}
	case "cleanup":
		fs := flag.NewFlagSet("cleanup", flag.ExitOnError)
		a := fs.String("a", "", "daemon base URL (the side that owns the corpus)")
		b := fs.String("b", "", "optional peer, cleaned best-effort")
		folder := fs.String("folder", "", "folder id")
		dir := fs.String("dir", TestdataDir+"audit-2026-11", "sandbox dir under testdata/")
		_ = fs.Parse(args)
		if *a == "" || *folder == "" {
			fatal("cleanup: -a and -folder are required")
		}
		if err := cleanupWithRetry(*a, *folder, *dir); err != nil {
			fatal("cleanup: %v", err)
		}
		if *b != "" {
			if err := cleanup(*b, *folder, *dir); err != nil {
				fmt.Printf("cleanup on peer (best effort): %v\n", err)
			}
		}
	case "check":
		fs := flag.NewFlagSet("check", flag.ExitOnError)
		a := fs.String("a", "", "daemon A base URL, e.g. http://192.168.18.36:55656")
		b := fs.String("b", "", "daemon B base URL")
		folder := fs.String("folder", "", "folder id shared by both daemons")
		wait := fs.Duration("wait", 30*time.Minute, "how long to wait for convergence")
		interval := fs.Duration("interval", 5*time.Second, "poll interval")
		_ = fs.Parse(args)
		if *a == "" || *b == "" || *folder == "" {
			fatal("check: -a, -b and -folder are required")
		}
		if err := checkConverged(*a, *b, *folder, *wait, *interval); err != nil {
			fatal("check: %v", err)
		}
	case "verify":
		fs := flag.NewFlagSet("verify", flag.ExitOnError)
		root := fs.String("root", "", "corpus root to measure")
		_ = fs.Parse(args)
		if *root == "" {
			fatal("verify: -root is required")
		}
		n, bytes, err := measure(*root)
		if err != nil {
			fatal("verify: %v", err)
		}
		fmt.Printf("files=%d bytes=%d\n", n, bytes)
	default:
		usage()
	}
}

func usage() {
	fmt.Fprint(os.Stderr, `crosssync audit

  audit plan                      print the phases, gates and targets
  audit backup -url URL -out FILE      download config+index snapshot (tar.gz)
  audit restore-check -archive FILE    verify an archive is restorable
  audit seed -url URL -folder ID [-dir testdata/audit] [-kind base] [-files N] [-size B]
                                       build the sandbox corpus through the daemon
  audit snapshot -url URL -folder ID [-out FILE]
                                       record folder counters (before/after)
  audit diff -before A -after B [-sandbox-files N] [-sandbox-bytes B]
                                       assert only the sandbox moved
  audit gen -root DIR [-files N] [-dirs N] [-big N] [-bigsize MiB]
                                  generate a corpus locally (must be under testdata/)
  audit verify -root DIR          count what is on disk (files, bytes)
  audit run -a URL -b URL -folder ID [-phases P1,P3,P4,P6] [-files N] [-big BYTES]
                                  run phases; each is preceded by cleanup so it
                                  can be re-run on its own
  audit cleanup -a URL [-b URL] -folder ID [-dir testdata/audit-2026-11]
                                  remove the sandbox subtree
  audit check -a URL -b URL -folder ID [-wait 30m]
                                  wait for both indexes to converge and report

Everything the audit writes is confined to <folder>/testdata/ (the daemon refuses
anything else, and so does this tool). See docs/audit-plan.md.
`)
	os.Exit(2)
}

func fatal(format string, args ...any) {
	fmt.Fprintf(os.Stderr, format+"\n", args...)
	os.Exit(1)
}

// plan prints the phase list so an operator can see what a run will do before it
// does it.
func plan() {
	fmt.Print(`CrossSync battle-test (docs/audit-plan.md)

  P0  baseline      integrity ok, production untouched, raw share throughput
  P1  convergence   300k files + 40 large -> identical indexes
  P2  large files   2/4/8 GB, sequential then 2 at once: MB/s, detect latency
  P3  small files   100 files 10 s apart: p95 detect->visible < 5 s
  P4  concurrent    3-way edit: one live file + one conflict copy, no lost update
  P5  save+rename   tmp write then rename over the live file, 50x each side
  P6  moves         500 files + 20 dirs: peer bytes < 1% of moved bytes
  P7  deletions     0.3% then 50%: guard trips, hold copies, exact restore
  P8  walk+watcher  file created mid-walk appears < 30 s, no tombstone
  P9  crash         restart peer during 8 GB transfer: completes, hash equal
  P10 integrity     integrity_check ok, drift 0, counts equal, production clean

Gates are per phase; a phase fails on its numbers rather than noting them.
`)
}

// folderView is the subset of /api/status the audit reads.
type folderView struct {
	Device  string `json:"device"`
	Version string `json:"version"`
	Folders []struct {
		ID            string `json:"id"`
		Name          string `json:"name"`
		Files         int64  `json:"files"`
		Size          int64  `json:"size"`
		PendingFiles  int    `json:"pending_files"`
		PendingUp     int    `json:"pending_up"`
		PendingReason string `json:"pending_reason"`
		BytesUp       int64  `json:"bytes_up"`
		BytesDown     int64  `json:"bytes_down"`
		FilesDown     int64  `json:"files_down"`
		DriftMissing  int    `json:"drift_missing"`
		DriftUnknown  int    `json:"drift_unknown"`
		Round         *struct {
			FilesTotal int   `json:"files_total"`
			FilesDone  int   `json:"files_done"`
			BytesTotal int64 `json:"bytes_total"`
			BytesDone  int64 `json:"bytes_done"`
		} `json:"round"`
	} `json:"folders"`
	Sync struct {
		Running bool   `json:"running"`
		Error   string `json:"error"`
	} `json:"sync"`
}

func fetchStatus(base string) (*folderView, error) {
	cl := &http.Client{Timeout: 20 * time.Second}
	resp, err := cl.Get(strings.TrimRight(base, "/") + "/api/status")
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("%s: HTTP %d", base, resp.StatusCode)
	}
	var v folderView
	if err := json.NewDecoder(resp.Body).Decode(&v); err != nil {
		return nil, fmt.Errorf("%s: decode: %w", base, err)
	}
	return &v, nil
}

func (v *folderView) folder(id string) (int, bool) {
	for i := range v.Folders {
		if v.Folders[i].ID == id {
			return i, true
		}
	}
	return -1, false
}

// checkConverged waits until both daemons agree, then reports the numbers the
// gates are built on. It is read-only: safe to run against production to answer
// "are they actually in sync".
func checkConverged(aURL, bURL, folder string, wait, interval time.Duration) error {
	start := time.Now()
	deadline := start.Add(wait)
	var last string
	for {
		a, err := fetchStatus(aURL)
		if err != nil {
			last = err.Error()
		} else if b, berr := fetchStatus(bURL); berr != nil {
			last = berr.Error()
		} else {
			ai, aok := a.folder(folder)
			bi, bok := b.folder(folder)
			if !aok || !bok {
				return fmt.Errorf("folder %q missing on A(%v) or B(%v)", folder, aok, bok)
			}
			fa, fb := a.Folders[ai], b.Folders[bi]
			last = fmt.Sprintf("A files=%d size=%d pend=%d drift=%d/%d | B files=%d size=%d pend=%d drift=%d/%d",
				fa.Files, fa.Size, fa.PendingFiles, fa.DriftMissing, fa.DriftUnknown,
				fb.Files, fb.Size, fb.PendingFiles, fb.DriftMissing, fb.DriftUnknown)
			converged := fa.Files == fb.Files && fa.Size == fb.Size &&
				fa.PendingFiles == 0 && fb.PendingFiles == 0 &&
				fa.DriftMissing == 0 && fb.DriftMissing == 0
			if converged {
				fmt.Printf("converged in %s\n%s\nversion A=%s B=%s\n",
					time.Since(start).Round(time.Second), last, a.Version, b.Version)
				if a.Version != b.Version {
					return fmt.Errorf("versions differ (A=%s B=%s): an audit must run one binary", a.Version, b.Version)
				}
				return nil
			}
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("not converged after %s: %s", wait, last)
		}
		time.Sleep(interval)
	}
}
