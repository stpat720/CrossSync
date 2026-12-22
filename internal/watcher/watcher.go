// Package watcher implements filesystem change detection via fsnotify
// (inotify on Linux, ReadDirectoryChangesW on Windows). It watches every
// directory under a folder root, filters out our own reserved namespaces
// (staging temps, version archives — self-trigger suppression), and emits
// debounced, deduplicated batches of changed relative paths.
package watcher

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fsnotify/fsnotify"

	"crosssync/internal/walkfd"
)

// Debounce is how long events are accumulated before a batch is emitted.
const Debounce = 250 * time.Millisecond

// Watcher watches one folder root.
type Watcher struct {
	Root string
	Fs   *fsnotify.Watcher
	logf func(format string, args ...any)

	changes chan []Change

	mu sync.Mutex
	// pending maps a relative path to whether the LAST event seen for it was an
	// unlink. A later Create/Write clears it: the path exists again. The bit is
	// carried to the scanner because an add is provable with one stat while a
	// deletion is only ever absence — without it every delete waits for a second
	// scan, and a watcher pass never has one (the next is a full walk, minutes
	// later).
	pending map[string]bool
	timer   *time.Timer
	watches int

	// missed counts events this watcher lost: an fsnotify overflow counts as
	// one, a batch dropped because the consumer was too busy counts its
	// paths. lost is a coalesced (buffered 1) wake-up for the consumer: the
	// paths are gone, so the only safe catch-up is a full pass for the folder.
	missed atomic.Int64
	lost   chan struct{}

	stop chan struct{}
	done chan struct{}
}

// New creates a watcher for root. Call Start to begin watching.
func New(root string, logf func(format string, args ...any)) (*Watcher, error) {
	fs, err := fsnotify.NewWatcher()
	if err != nil {
		return nil, err
	}
	if logf == nil {
		logf = func(string, ...any) {}
	}
	return &Watcher{
		Root:    root,
		Fs:      fs,
		logf:    logf,
		changes: make(chan []Change, 8),
		pending: map[string]bool{},
		lost:    make(chan struct{}, 1),
		stop:    make(chan struct{}),
		done:    make(chan struct{}),
	}, nil
}

// Start walks the tree (skipping reserved namespaces) and adds a watch to
// every directory, then begins pumping events.
func (w *Watcher) Start() error {
	if err := w.addTree(w.Root); err != nil {
		return err
	}
	go w.pump()
	return nil
}

// addTree recursively adds a watch to every directory under dir, skipping
// reserved namespaces (our own staging/versioning areas).
//
// walkfd: the install walks the whole share (108,450 directories on the
// Assets folder) with dirfd-relative stat. Measured: 2m8s before and after
// (12:31:14 → 12:33:22 resume install) — the cost is one inotify_add_watch
// syscall per directory (each a path lookup through FUSE), not the walk's
// stat, so walkfd alone does not shorten it.
func (w *Watcher) addTree(dir string) error {
	return walkfd.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return err
		}
		if !d.IsDir() {
			return nil
		}
		rel, rerr := filepath.Rel(w.Root, p)
		if rerr == nil && isReserved(rel) {
			return filepath.SkipDir
		}
		if rerr := w.Fs.Add(p); rerr != nil {
			w.logf("watcher: add %s: %v", p, rerr)
			return nil
		}
		w.mu.Lock()
		w.watches++
		w.mu.Unlock()
		return nil
	})
}

// Change is one path from a batch, with the operation the kernel reported.
type Change struct {
	Path    string
	Removed bool // fsnotify said Remove: the path was unlinked
}

// Changes returns a channel of debounced, deduplicated batches of changed
// relative paths (slash-separated). The consumer should trigger a scan per
// batch.
func (w *Watcher) Changes() <-chan []Change { return w.changes }

// WatchCount returns the number of directories currently watched.
func (w *Watcher) WatchCount() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.watches
}

// Close stops the watcher.
func (w *Watcher) Close() error {
	close(w.stop)
	<-w.done
	return w.Fs.Close()
}

func (w *Watcher) pump() {
	defer close(w.done)
	for {
		select {
		case ev, ok := <-w.Fs.Events:
			if !ok {
				return
			}
			w.handle(ev)
		case err, ok := <-w.Fs.Errors:
			if !ok {
				return
			}
			w.logf("watcher: %v", err)
			// An fsnotify queue/buffer overflow means the kernel dropped
			// events for this watch: which paths changed is unknown. Count it
			// and wake the consumer, whose only safe catch-up is a full pass.
			if errors.Is(err, fsnotify.ErrEventOverflow) {
				w.missed.Add(1)
				w.signalLost()
			}
		case <-w.stop:
			return
		}
	}
}

// Lost signals (coalesced, buffered 1) that this watcher lost events: an
// fsnotify overflow, or a batch dropped because the consumer's channel was
// full. The consumer must treat it as "unknown paths changed, run a full
// pass for the folder".
func (w *Watcher) Lost() <-chan struct{} { return w.lost }

// Missed returns how many events this watcher has lost since it started:
// an fsnotify overflow counts 1, a dropped batch its path count.
func (w *Watcher) Missed() int64 { return w.missed.Load() }

func (w *Watcher) signalLost() {
	select {
	case w.lost <- struct{}{}:
	default:
	}
}

func (w *Watcher) handle(ev fsnotify.Event) {
	rel, err := filepath.Rel(w.Root, ev.Name)
	if err != nil {
		return
	}
	rel = filepath.ToSlash(rel)
	if isReserved(rel) {
		// Self-trigger suppression: our own staging/version writes never
		// schedule a rescan.
		return
	}
	if ev.Op&(fsnotify.Create) != 0 {
		if st, err := os.Stat(ev.Name); err == nil && st.IsDir() && !isReserved(rel) {
			_ = w.Fs.Add(ev.Name)
			w.mu.Lock()
			w.watches++
			w.mu.Unlock()
		}
	}
	if ev.Op&(fsnotify.Remove|fsnotify.Rename) != 0 {
		// fsnotify removes watches automatically on delete; on rename the
		// watch survives and must be dropped, otherwise stale.
		_ = w.Fs.Remove(ev.Name)
	}
	w.mu.Lock()
	if prev, seen := w.pending[rel]; !seen || prev {
		// Only a Remove makes it a deletion; a later Create/Write means the path
		// is back (a replacement, a touch, an editor's save).
		w.pending[rel] = ev.Op&fsnotify.Remove != 0
	}
	if w.timer == nil {
		w.timer = time.AfterFunc(Debounce, w.flush)
	}
	w.mu.Unlock()
}

func (w *Watcher) flush() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.timer != nil {
		w.timer.Stop()
		w.timer = nil
	}
	if len(w.pending) == 0 {
		return
	}
	batch := make([]Change, 0, len(w.pending))
	for k, removed := range w.pending {
		batch = append(batch, Change{Path: k, Removed: removed})
	}
	w.pending = map[string]bool{}
	sort.Slice(batch, func(i, j int) bool { return batch[i].Path < batch[j].Path })
	select {
	case w.changes <- batch:
	default:
		// Consumer busy; drop rather than grow unbounded. Counted, and the
		// consumer is woken for a full catch-up pass: the periodic walk is
		// now a daily backstop, so a drop cannot wait for it.
		w.missed.Add(int64(len(batch)))
		w.signalLost()
		w.logf("watcher: dropped change batch (%d path(s); consumer busy)", len(batch))
	}
}

// isReserved reports whether a relative path is in our reserved namespace:
// any `.sfx-*` entry (staging dir, version archives, temp files). These are
// produced by our own writes and must never trigger a rescan.
func isReserved(rel string) bool {
	parts := strings.Split(rel, "/")
	for _, p := range parts {
		if strings.HasPrefix(p, ".sfx-") {
			return true
		}
	}
	return false
}
