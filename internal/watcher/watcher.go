// Package watcher implements filesystem change detection via fsnotify
// (inotify on Linux, ReadDirectoryChangesW on Windows). It watches every
// directory under a folder root, filters out our own reserved namespaces
// (staging temps, version archives — self-trigger suppression), and emits
// debounced, deduplicated batches of changed relative paths.
package watcher

import (
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"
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
func (w *Watcher) addTree(dir string) error {
	return filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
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
		case <-w.stop:
			return
		}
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
		// Consumer busy; drop rather than grow unbounded. The periodic
		// rescan is the safety net that covers dropped batches.
		w.logf("watcher: dropped change batch (consumer busy)")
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
