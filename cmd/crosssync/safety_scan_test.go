package main

import (
	"testing"
	"time"

	"crosssync/internal/config"
)

// TestSafetyIntervalBounds pins the full-walk schedule: since the watcher is
// the primary detector, the default periodic full walk is a DAILY backstop
// (24h), not the old 3–15 min adaptive loop (it was the detector then). The
// bounds still work for an operator who wants a frequent walk: the gap is 12x
// the measured walk, clamped to [full_interval, full_max], and never below 2x
// the walk so a huge folder is not walked back-to-back.
func TestSafetyIntervalBounds(t *testing.T) {
	cfg := &config.Config{} // defaults: 24h floor, 24h ceiling — a daily backstop

	for _, walk := range []time.Duration{time.Second, 20 * time.Second, 2 * time.Minute, 20 * time.Minute} {
		if got := safetyInterval(walk, cfg); got != 24*time.Hour {
			t.Fatalf("safetyInterval(%s) with defaults = %s, want 24h (daily backstop)", walk, got)
		}
	}

	// A folder whose walk is longer than half the day: the 2x floor still
	// wins, so the backstop can never become a permanent 100% duty loop.
	huge := 13 * time.Hour
	if got := safetyInterval(huge, cfg); got != 26*time.Hour {
		t.Fatalf("huge-folder gap = %s, want 26h (2x the walk)", got)
	}

	// An operator asking for frequent walks: the old adaptive bounds apply.
	tuned := &config.Config{Scan: config.ScanTuning{FullInterval: "30s", FullMax: "5m"}}
	if got := safetyInterval(time.Second, tuned); got != 30*time.Second {
		t.Fatalf("tuned floor = %s, want 30s", got)
	}
	if got := safetyInterval(20*time.Second, tuned); got != 4*time.Minute {
		t.Fatalf("tuned adaptive gap = %s, want 4m (12x the walk)", got)
	}
	if got := safetyInterval(2*time.Minute, tuned); got != 5*time.Minute {
		t.Fatalf("tuned ceiling = %s, want 5m", got)
	}
}

// TestScanTuningDefaults: absent or unparsable values fall back to the
// defaults (a daily backstop) rather than disabling the safety net.
func TestScanTuningDefaults(t *testing.T) {
	var s config.ScanTuning
	if got := s.FullIntervalOrDefault(); got != 24*time.Hour {
		t.Fatalf("default floor = %s, want 24h", got)
	}
	if got := s.FullMaxOrDefault(); got != 24*time.Hour {
		t.Fatalf("default ceiling = %s, want 24h", got)
	}
	bad := config.ScanTuning{FullInterval: "nonsense", FullMax: "-5m"}
	if got := bad.FullIntervalOrDefault(); got != 24*time.Hour {
		t.Fatalf("unparsable floor = %s, want the 24h default", got)
	}
	if got := bad.FullMaxOrDefault(); got != 24*time.Hour {
		t.Fatalf("negative ceiling = %s, want the 24h default", got)
	}
}
