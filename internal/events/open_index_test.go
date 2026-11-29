package events

import (
	"fmt"
	"path/filepath"
	"testing"
	"time"
)

// TestSevWarnIsOne pins the constant countOpen spells out literally. The partial
// index idx_events_open only applies when the query's WHERE matches its
// predicate, so this value and the SQL must not drift apart.
func TestSevWarnIsOne(t *testing.T) {
	if got := int(SevWarn); got != 1 {
		t.Fatalf("SevWarn = %d, but countOpen's SQL says severity>=1; fix one of them", got)
	}
}

// TestOpenCountUsesPartialIndex pins the fix for a live stall: the "needs
// attention" count runs on the status path every five seconds, and on a folder
// that applied 1.38M files the log held 1,383,453 rows — a full scan of those
// held the store lock for minutes, blocking the sync round's own event writes,
// and the round never finished. The partial index over just the open warn+ rows
// must be the plan SQLite picks.
func TestOpenCountUsesPartialIndex(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "events.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()

	// Bulk, exactly like a large sync: thousands of applied (severity 0) rows.
	batch := make([]*Event, 0, 2000)
	for i := 0; i < 2000; i++ {
		batch = append(batch, &Event{
			TS: time.Now(), Folder: "data", Path: fmt.Sprintf("f/%d.bin", i),
			Category: CatApplied, Severity: SevInfo, Reason: "pulled from peer",
		})
	}
	if err := s.RecordBatch(batch); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Record(&Event{TS: time.Now(), Folder: "data", Path: "peers/x", Category: CatPeer,
		Severity: SevWarn, Reason: "peer offline"}); err != nil {
		t.Fatal(err)
	}

	var plan string
	rows, err := s.db.Query(`EXPLAIN QUERY PLAN SELECT COUNT(*) FROM (SELECT 1 FROM events
		WHERE resolution=0 AND severity>=1 AND folder=? GROUP BY folder, path, category)`, "data")
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var id, parent, notused int
		var detail string
		if err := rows.Scan(&id, &parent, &notused, &detail); err != nil {
			_ = rows.Close()
			t.Fatal(err)
		}
		plan += detail + " | "
	}
	_ = rows.Close()
	if !contains(plan, "idx_events_open") {
		t.Fatalf("open-count query does not use idx_events_open; plan = %s", plan)
	}

	n, err := s.CountOpenFolder("data")
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("CountOpenFolder = %d, want 1 (the peer warning only)", n)
	}
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}
