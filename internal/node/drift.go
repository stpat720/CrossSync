package node

import (
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"crosssync/internal/events"
	"crosssync/internal/index"
	"crosssync/internal/staging"
	"crosssync/internal/walkfd"
)

// DriftReport is what a drift check found: names that exist in only one of the two
// worlds the daemon keeps in step. It is a READ-ONLY comparison — unlike a scan it
// neither applies changes nor advances the settling/deletion tables, so it can be
// run at any time without consequences.
type DriftReport struct {
	Folder string `json:"folder"`
	// OnDisk is the number of entries the walk saw (files and directories,
	// excluding reserved and bookkeeping names).
	OnDisk int `json:"on_disk"`
	// Indexed is the number of live entries in the index.
	Indexed int `json:"indexed"`
	// Missing lists index entries whose file is not on disk (truncated sample).
	Missing []string `json:"missing,omitempty"`
	// Unknown lists files on disk with no index entry (truncated sample).
	Unknown []string `json:"unknown,omitempty"`
	// MissingCount/UnknownCount are the full counts, even when the samples are
	// truncated.
	MissingCount int       `json:"missing_count"`
	UnknownCount int       `json:"unknown_count"`
	Checked      time.Time `json:"checked"`
}

// driftSampleSize bounds the sample returned to a caller; the counts are exact.
const driftSampleSize = 50

// CheckDrift walks a folder and reports where the index and the disk disagree,
// without changing either.
//
// The scan reconciles the two, so in principle they never disagree — but they can,
// and silently: a name that the walk deliberately ignores (a FUSE ghost), an index
// entry whose file vanished while nothing was scanning, a partially applied pass.
// Until now the only way to notice was for an operator to spot a number that looked
// wrong. This turns that into a check with an answer.
func (n *Node) CheckDrift(id string) (DriftReport, error) {
	f, ok := n.lookupFolder(id)
	if !ok {
		return DriftReport{}, fmt.Errorf("unknown folder %q", id)
	}
	// RLock: the check is read-only (it stats the disk and lists the index),
	// and a writer lock held across a whole-tree walk blocked every scan start
	// for the walk's duration — measured live: the boot maintenance drift walk
	// of the 1.06M-entry Assets folder held f.mu for ~35 s after a restart and
	// delayed a resume's first pass by exactly that. Structural changes still
	// take f.mu.Lock, so the folder cannot be swapped mid-check.
	f.mu.RLock()
	defer f.mu.RUnlock()

	rep := DriftReport{Folder: id, Checked: time.Now()}
	seen := make(map[string]struct{}, 1024)
	root := f.Root
	// walkfd: dirfd-relative stat, like the scanner walk (filepath.WalkDir's
	// full-path lstat made this walk ~4.6x slower on shfs).
	err := walkfd.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		if p == root {
			return nil
		}
		rel, rerr := filepath.Rel(root, p)
		if rerr != nil {
			return rerr
		}
		relSlash := filepath.ToSlash(rel)
		// The same exclusions the scanner uses: CrossSync's own areas and the
		// filesystem's bookkeeping names are not data and are not expected in
		// the index.
		if staging.IsReserved(relSlash) || staging.IsTransient(relSlash) {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if f.Engine != nil && f.Engine.Ignore != nil {
			if ignored, _ := f.Engine.Ignore.Match(relSlash, d.IsDir()); ignored {
				if d.IsDir() {
					return filepath.SkipDir
				}
				return nil
			}
		}
		// The include (whitelist) gate is the scanner's OTHER exclusion: with
		// a whitelist set, a path that does not match is never indexed, so it
		// is not drift either. Same rule as the scanner's walk — no SkipDir
		// for a directory, a descendant may still match.
		if f.Engine != nil && f.Engine.Include != nil {
			if matched, _ := f.Engine.Include.Match(relSlash, d.IsDir()); !matched {
				return nil
			}
		}
		seen[relSlash] = struct{}{}
		return nil
	})
	if err != nil {
		return rep, err
	}
	rep.OnDisk = len(seen)

	// One pass over the index: every live entry must be on disk, and every name on
	// disk must have an entry.
	live := make(map[string]struct{}, len(seen))
	if err := f.Ix.List(func(fi *index.FileInfo) error {
		if fi.Deleted {
			return nil
		}
		live[fi.Name] = struct{}{}
		return nil
	}); err != nil {
		return rep, err
	}
	rep.Indexed = len(live)

	for name := range live {
		if _, ok := seen[name]; !ok {
			rep.MissingCount++
			if len(rep.Missing) < driftSampleSize {
				rep.Missing = append(rep.Missing, name)
			}
		}
	}
	for name := range seen {
		if _, ok := live[name]; !ok {
			rep.UnknownCount++
			if len(rep.Unknown) < driftSampleSize {
				rep.Unknown = append(rep.Unknown, name)
			}
		}
	}
	sort.Strings(rep.Missing)
	sort.Strings(rep.Unknown)
	f.driftMissing.Store(int64(rep.MissingCount))
	f.driftUnknown.Store(int64(rep.UnknownCount))
	return rep, nil
}

// FolderDrift returns the counts from the last drift check for a folder (0,0
// before the first one).
func (n *Node) FolderDrift(id string) (missing, unknown int) {
	f, ok := n.lookupFolder(id)
	if !ok {
		return 0, 0
	}
	return int(f.driftMissing.Load()), int(f.driftUnknown.Load())
}

// RecordDrift raises one warning per folder when a drift check finds a
// disagreement, and clears it when the next check is clean. The message names
// the sample so the operator has somewhere to start looking.
//
// ONE open event per folder, always the latest observation: a check that finds
// drift first auto-resolves every earlier open "index and disk disagree" record,
// then writes its own. Before this, every 24 h check (and every boot) appended
// another open record and none was ever cleared by a later dirty check, so
// Tower's Assets folder carried 64 open copies of a condition that the manual
// check had already shown gone ("drift 0/0") — the attention list read as 64
// problems when there was one (or, by then, none). Callers: the maintenance
// check AND the manual "Check index vs disk" endpoint, which used to update the
// counters without touching the events at all.
func (n *Node) RecordDrift(rep DriftReport) {
	if n.Events == nil {
		return
	}
	total := rep.MissingCount + rep.UnknownCount
	// Whatever the outcome, the previous observation is superseded: a clean
	// check clears the condition, a dirty one replaces it with today's text.
	if _, rerr := n.Events.ResolveAutoReasonPrefix(rep.Folder, events.CatSystem, "index and disk disagree", "drift check"); rerr != nil {
		n.Logf("folder %s: clear drift warning: %v", rep.Folder, rerr)
	}
	if total == 0 {
		return
	}
	detail := ""
	if len(rep.Missing) > 0 {
		detail += fmt.Sprintf("; missing from disk: %s", strings.Join(rep.Missing[:min(3, len(rep.Missing))], ", "))
	}
	if len(rep.Unknown) > 0 {
		detail += fmt.Sprintf("; not in the index: %s", strings.Join(rep.Unknown[:min(3, len(rep.Unknown))], ", "))
	}
	n.recordEvent(&events.Event{
		TS: time.Now(), Folder: rep.Folder, Category: events.CatSystem, Severity: events.SevWarn,
		Reason: fmt.Sprintf("index and disk disagree: %d entr(y/ies) missing from disk, %d file(s) not indexed%s",
			rep.MissingCount, rep.UnknownCount, detail),
	})
}

