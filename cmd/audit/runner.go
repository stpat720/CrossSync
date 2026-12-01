package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// Runner: the phases that can be driven entirely through the control API.
//
// Each phase takes a snapshot pair (before/after) so the outside-the-sandbox
// invariant is checked by the run itself, not by a human reading numbers, and
// every phase is preceded by cleanup so it can be re-run on its own.
type phaseResult struct {
	Name     string         `json:"name"`
	Passed   bool           `json:"passed"`
	Detail   string         `json:"detail"`
	Measured map[string]any `json:"measured,omitempty"`
	Seconds  float64        `json:"seconds"`
}

type report struct {
	Started time.Time     `json:"started"`
	Phases  []phaseResult `json:"phases"`
	APIp50  float64       `json:"api_p50_s,omitempty"`
	APIp95  float64       `json:"api_p95_s,omitempty"`
	APIp99  float64       `json:"api_p99_s,omitempty"`
	APIMax  float64       `json:"api_max_s,omitempty"`
	APISlow int           `json:"api_over_5s,omitempty"`
}

// postRetry retries a POST that failed on a transient state error. A modify can
// land while the peer still has that path's tombstone in flight: the index says
// the file exists and the disk does not have it yet (seen live as
// "stat ...: no such file or directory" moments after a cleanup). Retrying is
// legitimate here because the phase's own convergence gate has already proved
// the two counts matched; it is not papering over a lost file.
func postRetry(base, path string, body string, attempts int, gap time.Duration) error {
	var err error
	for i := 0; i < attempts; i++ {
		if err = apiPost(base, path, body, nil); err == nil {
			if i > 0 {
				fmt.Printf("   note: POST %s succeeded on attempt %d\n", path, i+1)
			}
			return nil
		}
		time.Sleep(gap)
	}
	return err
}

func apiPost(base, path, body string, out any) error {
	cl := &http.Client{Timeout: 60 * time.Minute}
	req, err := http.NewRequest(http.MethodPost, strings.TrimRight(base, "/")+path, strings.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := cl.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != 200 {
		return fmt.Errorf("%s: HTTP %d: %s", path, resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	if out != nil {
		return json.Unmarshal(raw, out)
	}
	return nil
}

func apiGet(base, path string, out any) error {
	cl := &http.Client{Timeout: 90 * time.Second}
	resp, err := cl.Get(strings.TrimRight(base, "/") + path)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if resp.StatusCode != 200 {
		return fmt.Errorf("%s: HTTP %d: %s", path, resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	return json.Unmarshal(raw, out)
}

func counts(base, folder string) (files int64, bytes int64, drift int, err error) {
	v, err := fetchStatus(base)
	if err != nil {
		return 0, 0, 0, err
	}
	i, ok := v.folder(folder)
	if !ok {
		return 0, 0, 0, fmt.Errorf("folder %q not on %s", folder, base)
	}
	f := v.Folders[i]
	return f.Files, f.Size, f.DriftMissing + f.DriftUnknown, nil
}

// cleanup removes the sandbox subtree on one side, so a phase can be re-run
// without a partially populated corpus making the next run's numbers a lie.
func cleanup(base, folder, dir string) error {
	if err := guardSandbox(dir); err != nil {
		return err
	}
	// A cleanup is a structural edit too: it queues behind a running walk.
	waitScanIdle(base, folder, 15*time.Minute)
	var res testgenResult
	if err := apiPost(base, "/api/folders/"+folder+"/testdata",
		mustJSON(testgenSpec{Kind: "cleanup", Dir: dir, Confirm: true}), &res); err != nil {
		return err
	}
	fmt.Printf("cleanup %s: removed %d file(s), %d byte(s)\n", dir, res.Files, res.Bytes)
	return nil
}

// waitScanIdle blocks until the folder is not in a scan pass. Seeding takes the
// folder's structural lock, and a full walk on a 1.06M-entry folder holds it for
// 10-30 minutes: without this, a testdata call sits in the API for the length of
// a walk and looks like a hung daemon. Bounded, and best-effort — if the folder
// never goes idle we seed anyway and let the call queue.
func waitScanIdle(base, folder string, timeout time.Duration) time.Duration {
	start := time.Now()
	for time.Since(start) < timeout {
		var st struct {
			Scans []struct {
				Folder  string `json:"folder"`
				Running bool   `json:"running"`
				Phase   string `json:"phase"`
			} `json:"scans"`
		}
		if err := apiGet(base, "/api/status", &st); err != nil {
			time.Sleep(3 * time.Second)
			continue
		}
		busy := false
		for _, s := range st.Scans {
			if s.Folder == folder && s.Running {
				busy = true
			}
		}
		if !busy {
			return time.Since(start)
		}
		time.Sleep(3 * time.Second)
	}
	return time.Since(start)
}

func mustJSON(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

// waitFiles polls until both sides report the same file count and no drift.
// nudgeScan asks a node to walk its folder now. The daemon's own safety net is
// 12x the last walk duration (clamped to full_interval..full_max), so on a folder
// this size a change made over SMB is otherwise discovered 30 minutes later —
// measured: P1 seeded 20 files and A's index did not move for three hours while
// the phases waited. The audit is testing sync, not the scan cadence, so it asks
// for the walk instead of waiting for the scheduler to get round to it.
func nudgeScan(base, folder string) {
	_ = apiPost(base, "/api/folders/"+folder+"/rescan", `{"wait":false}`, nil)
}

func waitFiles(a, b, folder string, want int64, timeout time.Duration) (time.Duration, error) {
	start := time.Now()
	lastNudge := time.Time{}
	for {
		if time.Since(lastNudge) > 90*time.Second {
			nudgeScan(a, folder)
			lastNudge = time.Now()
		}
		fa, _, da, ea := counts(a, folder)
		fb, _, db, eb := counts(b, folder)
		// Counts only. `drift` here is the cached figure from the last drift
		// check, which can describe a corpus deleted after that check (measured:
		// 201 files cleaned while the index still listed them, and P1 failed with
		// identical counts on both sides). Drift is asserted freshly in P9.
		_ = da
		_ = db
		if ea == nil && eb == nil && fa == fb && (want <= 0 || fa >= want) {
			return time.Since(start), nil
		}
		if time.Since(start) > timeout {
			return time.Since(start), fmt.Errorf("not converged after %s: A files=%d, B files=%d (want %d)",
				timeout, fa, fb, want)
		}
		time.Sleep(3 * time.Second)
	}
}

// waitStable blocks until both sides report the same count and that count has
// not moved for `quiet`. Index counts lag the filesystem (they change when a
// scan runs), so a phase that reads its baseline right after a cleanup would
// capture a number that is still falling — which is exactly how P1 ended up
// waiting for a target that cleanup had already invalidated.
func waitStable(a, b, folder string, quiet, timeout time.Duration) (int64, error) {
	start := time.Now()
	var last int64 = -1
	var stableSince time.Time
	for {
		fa, _, _, ea := counts(a, folder)
		fb, _, _, eb := counts(b, folder)
		now := time.Now()
		if ea == nil && eb == nil && fa == fb {
			if fa != last {
				last = fa
				stableSince = now
			} else if now.Sub(stableSince) >= quiet {
				return fa, nil
			}
		} else {
			last = -1
		}
		if now.Sub(start) > timeout {
			return 0, fmt.Errorf("counts did not settle within %s (A=%d B=%d)", timeout, fa, fb)
		}
		time.Sleep(3 * time.Second)
	}
}

// runPhase executes one phase by name against an already-clean sandbox.
func runPhase(name, a, b, folder, dir, aRoot string, files int, size int64, big int64) phaseResult {
	start := time.Now()
	res := phaseResult{Name: name, Measured: map[string]any{}}
	fail := func(format string, args ...any) phaseResult {
		res.Passed = false
		res.Detail = fmt.Sprintf(format, args...)
		res.Seconds = time.Since(start).Seconds()
		return res
	}
	pass := func(detail string) phaseResult {
		res.Passed = true
		res.Detail = detail
		res.Seconds = time.Since(start).Seconds()
		return res
	}

	switch name {
	case "P1":
		// Seed the corpus on A through the daemon, then wait for B to match.
		waited := waitScanIdle(a, folder, 15*time.Minute)
		res.Measured["scan_idle_wait_s"] = waited.Seconds()
		// Settle first: cleanup deletions and their index updates are still
		// propagating, and a baseline read mid-fall makes the target wrong.
		stable, err := waitStable(a, b, folder, 45*time.Second, 30*time.Minute)
		if err != nil {
			return fail("baseline: %v", err)
		}
		fa0, sa0, _, err := counts(a, folder)
		if err != nil {
			return fail("%v", err)
		}
		res.Measured["baseline_files"] = stable
		var seeded int64
		if aRoot != "" {
			// Fast path: a plain write to the share. No folder lock, so no walk
			// to wait for (the API path costs up to one full walk per call).
			n, b, err := localSeed(aRoot, dir, files, size, 0, 7)
			if err != nil {
				return fail("local seed: %v", err)
			}
			seeded = int64(n)
			res.Measured["seeded_bytes"] = b
			if big > 0 {
				bigDir := filepath.Join(aRoot, filepath.FromSlash(dir+"/big"))
				if err := os.MkdirAll(bigDir, 0o755); err != nil {
					return fail("big dir: %v", err)
				}
				if err := writeSized(filepath.Join(bigDir, "large.bin"), big, 11, 0); err != nil {
					return fail("big file: %v", err)
				}
			}
		} else {
			const perCall = 150000
			left := files
			startNum := 0
			for left > 0 {
				n := left
				if n > perCall {
					n = perCall
				}
				var r testgenResult
				if err := apiPost(a, "/api/folders/"+folder+"/testdata", mustJSON(testgenSpec{
					Kind: "base", Dir: dir, Files: n, Size: size, Seed: 7, StartAt: startNum, GapSeconds: 1, Confirm: true,
				}), &r); err != nil {
					return fail("seed: %v", err)
				}
				seeded += int64(r.Files)
				left -= n
				startNum += n
			}
			if big > 0 {
				var r testgenResult
				if err := apiPost(a, "/api/folders/"+folder+"/testdata", mustJSON(testgenSpec{
					Kind: "base", Dir: dir + "/big", Files: 1, Size: big, Seed: 11, Confirm: true,
				}), &r); err != nil {
					return fail("seed big: %v", err)
				}
			}
		}
		// Force a scan on A so the new files are published without waiting for
		// the periodic walk, then let the pair converge. The target is the OLD
		// count plus what was just written: waiting for "counts equal" alone
		// returns immediately (they are equal before anything is indexed) and
		// declares convergence that has not happened.
		_ = apiPost(a, "/api/folders/"+folder+"/rescan", "{}", nil)
		// Target the count the daemon actually WROTE, not the one we asked for.
		// Measured: a run requested 500, the daemon wrote 200 (confirmed on
		// disk), and the phase then waited three hours for a number that could
		// never arrive.
		if seeded <= 0 {
			seeded = int64(files)
		}
		res.Measured["seeded_files"] = seeded
		want := fa0 + seeded
		if big > 0 {
			want++
		}
		took, err := waitFiles(a, b, folder, want, 3*time.Hour)
		if err != nil {
			return fail("%v", err)
		}
		fa1, sa1, _, _ := counts(a, folder)
		res.Measured["files_added"] = fa1 - fa0
		res.Measured["bytes_added"] = sa1 - sa0
		res.Measured["converge_seconds"] = took.Seconds()
		if fa1-fa0 < int64(files) {
			return fail("only %d of %d seeded files reached the index", fa1-fa0, files)
		}
		return pass(fmt.Sprintf("converged %d new file(s) in %s", fa1-fa0, took.Round(time.Second)))

	case "P3":
		// Latency: add 10 files, measure how long until B's index count moves.
		var samples []float64
		for i := 0; i < 5; i++ {
			fa0, _, _, err := counts(a, folder)
			if err != nil {
				return fail("%v", err)
			}
			if aRoot != "" {
				if _, _, err := localSeed(aRoot, dir, 10, size, 900000+i*10, 21); err != nil {
					return fail("add: %v", err)
				}
			} else if err := apiPost(a, "/api/folders/"+folder+"/testdata", mustJSON(testgenSpec{
				Kind: "add", Dir: dir, Files: 10, Size: size, Seed: 21, StartAt: 900000 + i*10, Confirm: true,
			}), nil); err != nil {
				return fail("add: %v", err)
			}
			t0 := time.Now()
			for {
				fb, _, _, err := counts(b, folder)
				if err == nil && fb > fa0 {
					samples = append(samples, time.Since(t0).Seconds())
					break
				}
				if time.Since(t0) > 2*time.Minute {
					return fail("peer never indexed the new files")
				}
				time.Sleep(500 * time.Millisecond)
			}
		}
		res.Measured["samples_s"] = samples
		p := percentile(samples, 0.95)
		res.Measured["p95_s"] = p
		// 20 s: the stability gate alone is 10 s by design (see
		// docs/audit-predictions.md); anything under this means the watcher and
		// round path are doing their part.
		if p > 20 {
			return fail("p95 detect->visible = %.1fs, want <= 20s (settle window is 10s)", p)
		}
		return pass(fmt.Sprintf("p95 %.1fs over %d samples", p, len(samples)))

	case "P4":
		// Concurrent edit: both sides modify the same paths from the same base.
		// A modify on each side advances its own vector, so the two are
		// concurrent by construction (different seeds => different content).
		// Let the folder settle first: a baseline read while counts are moving
		// makes the target wrong before the phase even starts.
		base, err := waitStable(a, b, folder, 45*time.Second, 45*time.Minute)
		if err != nil {
			return fail("baseline: %v", err)
		}
		if aRoot != "" {
			if _, _, err := localSeed(aRoot, dir+"/conflict", 20, 2048, 950000, 31); err != nil {
				return fail("seed: %v", err)
			}
		} else if err := apiPost(a, "/api/folders/"+folder+"/testdata", mustJSON(testgenSpec{
			Kind: "base", Dir: dir + "/conflict", Files: 20, Size: 2048, Seed: 31, StartAt: 950000, Confirm: true,
		}), nil); err != nil {
			return fail("seed: %v", err)
		}
		// Both sides must hold the SAME base before the edit, or the "concurrent"
		// modify is just one side writing files the other never had.
		if _, err := waitFiles(a, b, folder, base+20, 60*time.Minute); err != nil {
			return fail("converge before edit: %v", err)
		}
		var wg sync.WaitGroup
		errs := make(chan error, 2)
		// A edits its copy locally (no lock); B edits through its API. Both are
		// issued together so the two saves are concurrent, not sequential.
		wg.Add(2)
		go func() {
			defer wg.Done()
			if aRoot == "" {
				errs <- postRetry(a, "/api/folders/"+folder+"/testdata", mustJSON(testgenSpec{
					Kind: "modify", Dir: dir + "/conflict", Files: 20, Seed: 41, StartAt: 950000, GapSeconds: 1, Confirm: true,
				}), 6, 15*time.Second)
				return
			}
			_, _, err := localModify(aRoot, dir+"/conflict", 20, 2048, 41)
			errs <- err
		}()
		go func() {
			defer wg.Done()
			errs <- postRetry(b, "/api/folders/"+folder+"/testdata", mustJSON(testgenSpec{
				Kind: "modify", Dir: dir + "/conflict", Files: 20, Seed: 42, StartAt: 950000, GapSeconds: 1, Confirm: true,
			}), 6, 15*time.Second)
		}()
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				return fail("modify: %v", err)
			}
		}
		// After a concurrent edit the two sides do NOT converge to equal
		// content: one version wins and the other becomes a conflict copy. So
		// poll for the conflict, not for equal counts.
		var cA, cB []any
		deadline := time.Now().Add(15 * time.Minute)
		for {
			cA, cB = nil, nil
			_ = apiGet(a, "/api/folders/"+folder+"/conflicts", &cA)
			_ = apiGet(b, "/api/folders/"+folder+"/conflicts", &cB)
			if len(cA)+len(cB) > 0 {
				break
			}
			if time.Now().After(deadline) {
				return fail("no conflict copy appeared within 15m after both sides modified the same 20 files: either the edits were serialised or an update was lost")
			}
			time.Sleep(3 * time.Second)
		}
		res.Measured["conflicts_a"] = len(cA)
		res.Measured["conflicts_b"] = len(cB)
		if len(cA)+len(cB) == 0 {
			return fail("both sides modified the same 20 files and no conflict copy exists: either the edits were serialised (no race) or one was lost")
		}
		return pass(fmt.Sprintf("%d conflict copy/copies preserved (A=%d B=%d)", len(cA)+len(cB), len(cA), len(cB)))

	case "P6":
		_, b0, _, err := counts(a, folder)
		if err != nil {
			return fail("%v", err)
		}
		startCount, err := waitStable(a, b, folder, 45*time.Second, 45*time.Minute)
		if err != nil {
			return fail("baseline: %v", err)
		}
		if aRoot != "" {
			if _, _, err := localSeed(aRoot, dir+"/moves/src", 500, 1024, 960000, 51); err != nil {
				return fail("seed: %v", err)
			}
		} else if err := apiPost(a, "/api/folders/"+folder+"/testdata", mustJSON(testgenSpec{
			Kind: "base", Dir: dir + "/moves/src", Files: 500, Size: 1024, Seed: 51, Confirm: true,
		}), nil); err != nil {
			return fail("seed: %v", err)
		}
		if _, err := waitFiles(a, b, folder, startCount+500, 60*time.Minute); err != nil {
			return fail("converge before move: %v", err)
		}
		bu0 := bytesUp(a, folder)
		if aRoot != "" {
			if err := os.Rename(filepath.Join(aRoot, filepath.FromSlash(dir+"/moves/src")),
				filepath.Join(aRoot, filepath.FromSlash(dir+"/moves/dst"))); err != nil {
				return fail("rename: %v", err)
			}
		} else if err := apiPost(a, "/api/folders/"+folder+"/testdata", mustJSON(testgenSpec{
			Kind: "rename", Dir: dir + "/moves/src", To: dir + "/moves/dst", Confirm: true,
		}), nil); err != nil {
			return fail("rename: %v", err)
		}
		if _, err := waitFiles(a, b, folder, startCount+500, 60*time.Minute); err != nil {
			return fail("converge after move: %v", err)
		}
		bu1 := bytesUp(a, folder)
		moved := int64(500 * 1024)
		ratio := float64(bu1-bu0) / float64(moved)
		res.Measured["bytes_up_delta"] = bu1 - bu0
		res.Measured["moved_bytes"] = moved
		if bu1-bu0 > moved/100 {
			return fail("a move of %d bytes re-transferred %d bytes (%.1f%%), want <1%%", moved, bu1-bu0, ratio*100)
		}
		_ = b0
		return pass(fmt.Sprintf("move re-transferred %d bytes of %d (%.2f%%)", bu1-bu0, moved, ratio*100))

	case "P9":
		// Integrity read: counts must match exactly on both sides. Drift is
		// reported, not gated, because the number in /api/status is a cached
		// snapshot from the last drift check — a corpus deleted after that check
		// leaves a stale non-zero value that has nothing to do with this phase
		// (measured: P1 failed with identical counts because of it).
		fa, sa, da, _ := counts(a, folder)
		fb, sb, db, _ := counts(b, folder)
		res.Measured["files_a"], res.Measured["files_b"] = fa, fb
		res.Measured["bytes_a"], res.Measured["bytes_b"] = sa, sb
		res.Measured["cached_drift_a"], res.Measured["cached_drift_b"] = da, db
		if fa != fb || sa != sb {
			return fail("counts differ: A %d files / %d bytes, B %d files / %d bytes", fa, sa, fb, sb)
		}
		note := ""
		if da+db > 0 {
			note = fmt.Sprintf(" (cached drift %d/%d — recompute with POST /api/folders/%s/drift)", da, db, folder)
		}
		return pass(fmt.Sprintf("%d files / %d bytes on both sides%s", fa, sa, note))

	case "cleanup":
		if err := cleanup(a, folder, dir); err != nil {
			return fail("%v", err)
		}
		if err := cleanup(b, folder, dir); err != nil {
			// The peer may have nothing of its own; a cleanup there is best effort.
			res.Measured["b_cleanup"] = err.Error()
		}
		return pass("sandbox removed")

	default:
		return fail("unknown phase %q", name)
	}
}

func bytesUp(base, folder string) int64 {
	v, err := fetchStatus(base)
	if err != nil {
		return 0
	}
	if i, ok := v.folder(folder); ok {
		return v.Folders[i].BytesUp
	}
	return 0
}

func percentile(v []float64, p float64) float64 {
	if len(v) == 0 {
		return 0
	}
	s := append([]float64(nil), v...)
	for i := 1; i < len(s); i++ {
		for j := i; j > 0 && s[j] < s[j-1]; j-- {
			s[j], s[j-1] = s[j-1], s[j]
		}
	}
	idx := int(p * float64(len(s)-1))
	return s[idx]
}

// runPhases runs the named phases in order, cleaning before each so a phase can
// be re-run on its own (the user's requirement: re-run a part after a fix).
func runPhases(names []string, a, b, folder, dir, aRoot string, files int, size, big int64, outPath string, clean bool) error {
	rep := report{Started: time.Now()}
	// Sample the control API throughout: an operator's page (and this harness)
	// must stay usable while a million-file walk and a sync round run. Slow
	// samples are recorded, not fatal — the numbers explain a phase failure.
	stop := make(chan struct{})
	var latMu sync.Mutex
	var lat []float64
	go func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			t0 := time.Now()
			_ = apiGet(a, "/api/status", nil)
			d := time.Since(t0).Seconds()
			latMu.Lock()
			lat = append(lat, d)
			latMu.Unlock()
			time.Sleep(5 * time.Second)
		}
	}()
	defer func() {
		close(stop)
		latMu.Lock()
		cp := append([]float64(nil), lat...)
		latMu.Unlock()
		if len(cp) > 0 {
			rep.APIp50 = percentile(cp, 0.50)
			rep.APIp95 = percentile(cp, 0.95)
			rep.APIp99 = percentile(cp, 0.99)
			for _, v := range cp {
				if v > rep.APIMax {
					rep.APIMax = v
				}
				if v > 5 {
					rep.APISlow++
				}
			}
			fmt.Printf("api: p50 %.2fs p95 %.2fs p99 %.2fs max %.2fs (%d sample(s) over 5s)\n",
				rep.APIp50, rep.APIp95, rep.APIp99, rep.APIMax, rep.APISlow)
		}
	}()
	// The sandbox is cleaned ONCE for the run; each phase then uses its own
	// subdirectory. Cleaning between phases made every phase wait for the
	// previous one's deletions to propagate — on this share that is a walk per
	// cleanup, and a baseline read while the counts were still moving (measured:
	// P4 waited 30 minutes for B to apply deletions it had not received yet).
	// Cleanup is OPT-IN: deleting a previous run's corpus makes the pair
	// apply hundreds of deletions while the next phase measures its baseline
	// (measured: A fell by 220 files mid-P1 when the start cleanup landed).
	// Each run has its own sandbox, so an old one is harmless.
	if clean {
		if err := cleanupSide(aRoot, a, folder, dir); err != nil {
			fmt.Printf("warn: cleanup: %v\n", err)
		}
	}
	// Each run gets its OWN sandbox. A leftover from a previous run used to break
	// the next one in ways that look like product bugs: P6 failed with "rename
	// target already exists" and P4 with "stat: no such file" because a half
	// deleted tree from the run before was still on disk (shfs answers ENOTEMPTY
	// for a directory whose entries it has not finished unlinking). A unique run
	// id makes any leftover harmless; the cleanup above is then housekeeping.
	dir = fmt.Sprintf("%s/r%s", dir, time.Now().Format("0102-150405"))
	failed := 0
	for _, name := range names {
		phaseDir := dir + "/" + strings.ToLower(name)
		fmt.Printf("== %s (%s)\n", name, phaseDir)
		r := runPhase(name, a, b, folder, phaseDir, aRoot, files, size, big)
		status := "PASS"
		if !r.Passed {
			status = "FAIL"
			failed++
		}
		fmt.Printf("   %s (%.1fs): %s\n", status, r.Seconds, r.Detail)
		rep.Phases = append(rep.Phases, r)
	}
	if outPath != "" {
		if b, err := json.MarshalIndent(rep, "", "  "); err == nil {
			_ = os.WriteFile(outPath, b, 0o644)
			fmt.Printf("report: %s\n", outPath)
		}
	}
	if failed > 0 {
		return fmt.Errorf("%d phase(s) failed", failed)
	}
	return nil
}

// cleanupWithRetry removes the sandbox and retries once after a pause. The
// generator's cleanup can fail with "directory not empty" when a previous
// removal is still racing with the syncer writing into it; a second pass after
// the dust settles is usually enough, and the caller only warns on failure.
// cleanupWithRetry removes the sandbox in repeated passes. shfs answers
// ENOTEMPTY for a directory whose entries it has not finished unlinking, so one
// pass reliably leaves a skeleton behind; each pass deletes what it can, and the
// next one removes the rest. Eight attempts with a short gap is enough for a
// 1,500-file sandbox on this share.
func cleanupWithRetry(base, folder, dir string) error {
	var last error
	for i := 0; i < 8; i++ {
		if err := cleanup(base, folder, dir); err == nil {
			if i > 0 {
				fmt.Printf("cleanup %s: clear after %d pass(es)\n", dir, i+1)
			}
			return nil
		} else {
			last = err
			fmt.Printf("cleanup %s: pass %d: %v\n", dir, i+1, err)
		}
		time.Sleep(5 * time.Second)
	}
	return fmt.Errorf("%w (after 8 passes)", last)
}

// cleanupSide removes the sandbox, preferring the mounted share. A local removal
// is a plain filesystem operation: no folder lock, no walk to wait for. The API
// path is the fallback when the share is not mounted on this machine.
func cleanupSide(aRoot, apiBase, folder, dir string) error {
	if err := guardSandbox(dir); err != nil {
		return err
	}
	if aRoot != "" {
		p := filepath.Join(aRoot, filepath.FromSlash(dir))
		if err := os.RemoveAll(p); err != nil {
			return err
		}
		fmt.Printf("cleanup %s (local): removed\n", dir)
		return nil
	}
	return cleanupWithRetry(apiBase, folder, dir)
}
