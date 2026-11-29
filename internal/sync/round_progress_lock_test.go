package sync

import (
	"testing"
	"time"
)

// TestRoundProgressNeverTakesTheEngineLock is the regression test for a live
// stall this audit found: /api/status blocked in RoundProgress waiting on the
// engine lock, which rebuildPendingLocked holds across a full index walk.
// Measured on a 1.06M-file folder: status p95 35 s, p99 66 s, max 90 s, and
// every sync phase that polls status timed out.
//
// The progress fields are atomics, so this must return immediately even while
// the lock is held.
func TestRoundProgressNeverTakesTheEngineLock(t *testing.T) {
	e := &Engine{}
	e.BeginRound(1)
	e.BeginRoundWork(1, 10, 100)
	e.RoundFileDone(1, 10)

	e.mu.Lock() // stand in for rebuildPendingLocked
	done := make(chan struct{})
	go func() {
		ft, fd, _, _, _, active := e.RoundProgress()
		if !active || ft != 10 || fd != 1 {
			t.Errorf("RoundProgress = (%d,%d) active=%v, want (10,1) true", ft, fd, active)
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		e.mu.Unlock()
		t.Fatal("RoundProgress blocked on the engine lock: /api/status would wait for the pending rebuild")
	}
	e.mu.Unlock()
}
