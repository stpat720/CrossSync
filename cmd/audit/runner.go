package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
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
	cl := &http.Client{Timeout: 60 * time.Second}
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
func waitFiles(a, b, folder string, want int64, timeout time.Duration) (time.Duration, error) {
	start := time.Now()
	for {
		fa, _, da, ea := counts(a, folder)
		fb, _, db, eb := counts(b, folder)
		if ea == nil && eb == nil && fa == fb && (want <= 0 || fa >= want) && da == 0 && db == 0 {
			return time.Since(start), nil
		}
		if time.Since(start) > timeout {
			return time.Since(start), fmt.Errorf("not converged after %s: A files=%d drift=%d, B files=%d drift=%d (want %d)",
				timeout, fa, da, fb, db, want)
		}
		time.Sleep(3 * time.Second)
	}
}

// runPhase executes one phase by name against an already-clean sandbox.
func runPhase(name, a, b, folder, dir string, files int, size int64, big int64) phaseResult {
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
		fa0, sa0, _, err := counts(a, folder)
		if err != nil {
			return fail("%v", err)
		}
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
				Kind: "base", Dir: dir, Files: n, Size: 1024, Seed: 7, StartAt: startNum, GapSeconds: 1, Confirm: true,
			}), &r); err != nil {
				return fail("seed: %v", err)
			}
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
		// Force a scan on A so the new files are published without waiting for
		// the periodic walk, then let the pair converge. The target is the OLD
		// count plus what was just written: waiting for "counts equal" alone
		// returns immediately (they are equal before anything is indexed) and
		// declares convergence that has not happened.
		_ = apiPost(a, "/api/folders/"+folder+"/rescan", "{}", nil)
		want := fa0 + int64(files)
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
			var r testgenResult
			if err := apiPost(a, "/api/folders/"+folder+"/testdata", mustJSON(testgenSpec{
				Kind: "add", Dir: dir, Files: 10, Size: 1024, Seed: 21, StartAt: 900000 + i*10, Confirm: true,
			}), &r); err != nil {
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
		base, _, _, err := counts(a, folder)
		if err != nil {
			return fail("%v", err)
		}
		if err := apiPost(a, "/api/folders/"+folder+"/testdata", mustJSON(testgenSpec{
			Kind: "base", Dir: dir + "/conflict", Files: 20, Size: 2048, Seed: 31, StartAt: 950000, Confirm: true,
		}), nil); err != nil {
			return fail("seed: %v", err)
		}
		// Both sides must hold the SAME base before the edit, or the "concurrent"
		// modify is just one side writing files the other never had.
		if _, err := waitFiles(a, b, folder, base+20, 30*time.Minute); err != nil {
			return fail("converge before edit: %v", err)
		}
		var wg sync.WaitGroup
		errs := make(chan error, 2)
		for i, url := range []string{a, b} {
			wg.Add(1)
			go func(i int, url string) {
				defer wg.Done()
				errs <- apiPost(url, "/api/folders/"+folder+"/testdata", mustJSON(testgenSpec{
					Kind: "modify", Dir: dir + "/conflict", Files: 20, Seed: int64(41 + i), GapSeconds: 1, Confirm: true,
				}), nil)
			}(i, url)
		}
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
		startCount, _, _, err := counts(a, folder)
		if err != nil {
			return fail("%v", err)
		}
		if err := apiPost(a, "/api/folders/"+folder+"/testdata", mustJSON(testgenSpec{
			Kind: "base", Dir: dir + "/moves/src", Files: 500, Size: 1024, Seed: 51, Confirm: true,
		}), nil); err != nil {
			return fail("seed: %v", err)
		}
		if _, err := waitFiles(a, b, folder, startCount+500, 30*time.Minute); err != nil {
			return fail("converge before move: %v", err)
		}
		bu0 := bytesUp(a, folder)
		if err := apiPost(a, "/api/folders/"+folder+"/testdata", mustJSON(testgenSpec{
			Kind: "rename", Dir: dir + "/moves/src", To: dir + "/moves/dst", Confirm: true,
		}), nil); err != nil {
			return fail("rename: %v", err)
		}
		if _, err := waitFiles(a, b, folder, startCount+500, 30*time.Minute); err != nil {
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
func runPhases(names []string, a, b, folder, dir string, files int, size, big int64, outPath string) error {
	rep := report{Started: time.Now()}
	failed := 0
	for _, name := range names {
		if name != "cleanup" {
			if err := cleanup(a, folder, dir); err != nil {
				fmt.Printf("warn: cleanup before %s: %v\n", name, err)
			}
			_ = cleanup(b, folder, dir)
		}
		fmt.Printf("== %s\n", name)
		r := runPhase(name, a, b, folder, dir, files, size, big)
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
