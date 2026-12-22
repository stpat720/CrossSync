package watcher

import (
	"testing"
	"time"

	"github.com/fsnotify/fsnotify"
)

// TestWatcherCountsDroppedBatch: when the changes channel is full the batch is
// dropped — counted (by its path count) and Lost() signalled. That signal is
// what makes the node run a full catch-up pass at once instead of waiting for
// the daily backstop walk.
func TestWatcherCountsDroppedBatch(t *testing.T) {
	w, err := New(t.TempDir(), t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Fs.Close() }() // no pump goroutine in this test

	// Fill the buffered channel (8) without reading it.
	for i := 0; i < cap(w.changes); i++ {
		w.mu.Lock()
		w.pending[string(rune('a'+i))] = false
		w.mu.Unlock()
		w.flush()
	}
	if got := w.Missed(); got != 0 {
		t.Fatalf("Missed() = %d before any drop, want 0", got)
	}
	select {
	case <-w.Lost():
		t.Fatal("Lost() signalled although nothing was dropped")
	default:
	}

	w.mu.Lock()
	w.pending["x"] = false
	w.pending["y"] = false
	w.mu.Unlock()
	w.flush()
	if got := w.Missed(); got != 2 {
		t.Fatalf("Missed() = %d after a 2-path drop, want 2", got)
	}
	select {
	case <-w.Lost():
	default:
		t.Fatal("Lost() not signalled after a dropped batch")
	}
}

// TestWatcherCountsOverflow: an fsnotify overflow on the Errors channel loses
// an unknown number of events — counted as 1 and Lost() signalled, because
// which paths changed is unknown.
func TestWatcherCountsOverflow(t *testing.T) {
	w, err := New(t.TempDir(), t.Logf)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()

	w.Fs.Errors <- fsnotify.ErrEventOverflow
	deadline := time.After(5 * time.Second)
	for {
		select {
		case <-w.Lost():
			if got := w.Missed(); got != 1 {
				t.Fatalf("Missed() = %d after an overflow, want 1", got)
			}
			return
		case <-deadline:
			t.Fatal("Lost() not signalled after fsnotify.ErrEventOverflow")
		case <-time.After(10 * time.Millisecond):
		}
	}
}
