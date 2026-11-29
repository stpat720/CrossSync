// Package events implements the durable, append-only event store: every
// condition (conflict, skipped-by-rule, versioned, applied change, peer
// state, error) is a permanent, queryable record. Acknowledging an event
// only records who/when; the record stays, and a still-persistent condition
// re-opens it on the next occurrence — nothing is ever dismissed forever.
package events

import (
	"database/sql"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"crosssync/internal/lockorder"

	_ "modernc.org/sqlite"
)

// Category classifies what happened.
type Category string

const (
	CatApplied   Category = "applied"   // a change was applied locally
	CatConflict  Category = "conflict"  // a conflict copy was created
	CatVersioned Category = "versioned" // an old version was archived
	CatSkipped   Category = "skipped"   // ignored by a rule
	CatUnsynced  Category = "unsynced"  // left unsynced (waiting/error)
	CatError     Category = "error"
	CatWarning   Category = "warning"
	CatPeer      Category = "peer"   // peer connectivity
	CatSystem    Category = "system" // daemon start/stop
)

// Severity of an event.
type Severity int

const (
	SevInfo Severity = iota
	SevWarn
	SevError
)

// Resolution state of an event.
type Resolution int

const (
	ResOpen         Resolution = iota // needs attention
	ResAcknowledged                   // someone acknowledged it (record persists)
	ResResolved                       // condition no longer present
	ResAutoResolved                   // resolved programmatically
)

// Event is one immutable record in the store.
type Event struct {
	ID         int64
	TS         time.Time
	Folder     string
	Path       string
	Category   Category
	Severity   Severity
	Reason     string
	Resolution Resolution
	AckBy      string
	AckTS      *time.Time
	Linked     string // optional linked state, e.g. the matching ignore rule
	PeerID     uint64 // device that caused the event (0 = this device)
}

// Filter selects events to return. Zero values are wildcards.
type Filter struct {
	Folder      string
	Path        string
	Category    Category
	MinSeverity *Severity
	OpenOnly    bool // only open events
	Limit       int  // 0 = no limit
	AfterID     int64
	Since       int64 // only events at/after this unix time (0 = all)
	PeerID      uint64
	PeerName    string
	Self        bool // only events caused by THIS device (peer_id=0)
}

// Store is a SQLite-backed append-only event store.
//
// Its lock is held across every statement AND across decoding a whole result
// set (Query), so it must never be taken while the engine lock is held and no
// caller may take the engine lock while it holds this one — that pair is the
// inversion that wedged a live first index pass. Store never calls into the
// engine (it has no engine dependency at all); the node pairs the two locks
// with lockorder so a future caller that nests them is named in the log.
type Store struct {
	mu lockorder.Mutex
	db *sql.DB

	// txHook, when set, is called after each write transaction with the number
	// of event ROWS it committed (Record -> 1, RecordBatch -> len(batch)). A
	// test seam, like hold's BeginBatch counter: it is how a test proves that N
	// applied changes cost ONE transaction instead of N. Nil in production.
	txHook func(rows int)
	// txCount counts committed write transactions (atomic: read from test
	// goroutines and by diagnostics while writes are in flight).
	txCount atomic.Int64
}

const schema = `
CREATE TABLE IF NOT EXISTS events (
	id         INTEGER PRIMARY KEY AUTOINCREMENT,
	ts         INTEGER NOT NULL,
	ts_ns      INTEGER NOT NULL,
	folder     TEXT NOT NULL DEFAULT '',
	path       TEXT NOT NULL DEFAULT '',
	category   TEXT NOT NULL DEFAULT '',
	severity   INTEGER NOT NULL DEFAULT 0,
	reason     TEXT NOT NULL DEFAULT '',
	resolution INTEGER NOT NULL DEFAULT 0,
	ack_by     TEXT NOT NULL DEFAULT '',
	ack_ts     INTEGER,
	linked     TEXT NOT NULL DEFAULT '',
	peer_id    INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_events_ts ON events(ts);
CREATE INDEX IF NOT EXISTS idx_events_category ON events(category);
CREATE INDEX IF NOT EXISTS idx_events_resolution ON events(resolution);
CREATE INDEX IF NOT EXISTS idx_events_folder_path ON events(folder, path);
`

// Open opens (creating if needed) the event store at path.
func Open(path string) (*Store, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	s := &Store{db: db}
	// Name the store's lock for the ordering detector: the node pairs it with
	// every engine lock (see Node.wireLockOrder) so nesting the two is named
	// instead of silently wedging a pass.
	s.mu.Init("event store lock", nil)
	if err := s.init(); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

// LockGuard exposes the store lock's ordering guard so the node can Pair it
// with the engine locks it must never be nested with.
func (s *Store) LockGuard() *lockorder.Guard { return s.mu.Guard() }

func (s *Store) init() error {
	// Events use synchronous=NORMAL. In WAL mode a crash or power loss still
	// leaves the database consistent; it can only drop the last few transactions,
	// which is the right trade for a LOG — the authoritative state is the file on
	// disk and the folder index, never this table. With FULL, every appended
	// event cost an fsync, and since each applied file appends several events that
	// fsync dominated the cost of a many-small-files sync (~100 ms per tiny file,
	// ~10 files/s on this hardware).
	for _, pragma := range []string{
		`PRAGMA journal_mode=WAL`,
		`PRAGMA synchronous=NORMAL`,
		`PRAGMA busy_timeout=10000`,
	} {
		if _, err := s.db.Exec(pragma); err != nil {
			return fmt.Errorf("events: %s: %w", pragma, err)
		}
	}
	if _, err := s.db.Exec(schema); err != nil {
		return fmt.Errorf("events: schema: %w", err)
	}
	// Lightweight migration for stores created before the peer_id column.
	rows, err := s.db.Query(`PRAGMA table_info(events)`)
	if err != nil {
		return err
	}
	hasPeer := false
	for rows.Next() {
		var cid int
		var name, ctype string
		var notnull int
		var dflt any
		var pk int
		if err := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err != nil {
			_ = rows.Close()
			return err
		}
		if name == "peer_id" {
			hasPeer = true
		}
	}
	_ = rows.Close()
	if !hasPeer {
		if _, err := s.db.Exec(`ALTER TABLE events ADD COLUMN peer_id INTEGER NOT NULL DEFAULT 0`); err != nil {
			return err
		}
	}
	// Index on peer_id must be created only after the column exists (fresh
	// stores get it via the schema above; migrated stores get it here).
	if _, err := s.db.Exec(`CREATE INDEX IF NOT EXISTS idx_events_peer ON events(peer_id)`); err != nil {
		return fmt.Errorf("events: idx_events_peer: %w", err)
	}
	// The "needs attention" count (countOpen) runs on the status path every five
	// seconds. Without this index it scans the WHOLE log: applied/informational
	// events are severity 0 and are the overwhelming majority — 1,383,453 rows
	// on a live million-file folder, where one such scan held the store lock for
	// minutes and stalled a sync round's event writes (the round never finished).
	// A partial index over exactly the open warn+ rows keeps the count
	// proportional to what actually needs attention. The predicate must be
	// literal (SQLite only uses a partial index when the query's WHERE provably
	// implies it), which is why countOpen spells out severity>=1.
	if _, err := s.db.Exec(`CREATE INDEX IF NOT EXISTS idx_events_open ON events(folder, path, category) WHERE resolution=0 AND severity>=1`); err != nil {
		return fmt.Errorf("events: idx_events_open: %w", err)
	}
	return nil
}

// QuickCheck runs SQLite's fast structural check. It only verifies the
// on-disk structure (not every page checksum), so it is cheap enough to run
// at daemon startup to catch unreadable or truncated event stores.
func (s *Store) QuickCheck() error {
	rows, err := s.db.Query(`PRAGMA quick_check`)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var result string
		if err := rows.Scan(&result); err != nil {
			return err
		}
		if result != "ok" {
			return fmt.Errorf("events quick check: %s", result)
		}
	}
	return rows.Err()
}

// Close closes the database.
func (s *Store) Close() error { return s.db.Close() }

// SetTxHook installs an observer that runs after each write transaction with
// the number of event rows it committed. A test seam (the store's equivalent of
// hold's BeginBatch counter) so a test can assert that applying a 500-change
// batch costs ONE durable write, not 500. It runs with the store lock RELEASED,
// so it may read the store back. Pass nil to remove it.
func (s *Store) SetTxHook(fn func(rows int)) {
	s.mu.Lock()
	s.txHook = fn
	s.mu.Unlock()
}

// TxCount reports how many write transactions this store has committed since
// it was opened (or since ResetTxCount). Cheap and lock-free: it is read by
// tests and diagnostics while a scan is writing.
func (s *Store) TxCount() int64 { return s.txCount.Load() }

// ResetTxCount zeroes the transaction counter (tests only).
func (s *Store) ResetTxCount() { s.txCount.Store(0) }

// noteTx records one committed write transaction of n rows and runs the hook
// WITHOUT the store lock held, so a hook may read the store back.
func (s *Store) noteTx(n int) {
	s.txCount.Add(1)
	s.mu.Lock()
	hook := s.txHook
	s.mu.Unlock()
	if hook != nil {
		hook(n)
	}
}

// recordTx writes one event inside an open transaction and returns its id.
// Callers hold s.mu. Shared by Record and RecordBatch so a single-event write
// and a batched one have exactly the same semantics.
func (s *Store) recordTx(tx *sql.Tx, e *Event) (int64, error) {
	if _, err := tx.Exec(
		`UPDATE events SET resolution=0, ack_by='', ack_ts=NULL
		 WHERE folder=? AND path=? AND category=? AND resolution=1`,
		e.Folder, e.Path, string(e.Category)); err != nil {
		return 0, err
	}
	var ackTS any
	if e.AckTS != nil {
		ackTS = e.AckTS.Unix()
	}
	res, err := tx.Exec(
		`INSERT INTO events(ts,ts_ns,folder,path,category,severity,reason,resolution,ack_by,ack_ts,linked,peer_id)
		 VALUES(?,?,?,?,?,?,?,?,?,?,?,?)`,
		e.TS.Unix(), e.TS.Nanosecond(), e.Folder, e.Path, string(e.Category),
		int(e.Severity), e.Reason, int(e.Resolution), e.AckBy, ackTS, e.Linked, int64(e.PeerID))
	if err != nil {
		return 0, err
	}
	return res.LastInsertId()
}

// Record appends one event and returns its id. If an acknowledged event
// already exists for the same (folder, path, category), it is re-opened
// first: a persistent condition cannot be permanently dismissed.
func (s *Store) Record(e *Event) (int64, error) {
	id, err := s.recordOne(e)
	if err != nil {
		return 0, err
	}
	s.noteTx(1)
	return id, nil
}

// recordOne writes one event in its own transaction. It holds the store lock
// only for the write, so the transaction observer runs outside it.
func (s *Store) recordOne(e *Event) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.Begin()
	if err != nil {
		return 0, err
	}
	id, err := s.recordTx(tx, e)
	if err != nil {
		_ = tx.Rollback()
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return id, nil
}

// RecordBatch appends many events in ONE transaction. This is the difference
// between an applied scan batch costing one durable write and costing one per
// change: a per-item commit inside a loop over thousands of files paces the
// whole pipeline at the event-write rate (the hold store and RefreshPendingStats
// were the same bug shape). All-or-nothing: a failing row rolls the batch back
// and returns the error, so a caller can retry the batch as a unit.
//
// Semantics per row are identical to Record (an acknowledged event with the
// same folder/path/category is re-opened first), so a condition recorded in a
// batch re-opens exactly as it would alone.
func (s *Store) RecordBatch(evs []*Event) error {
	if len(evs) == 0 {
		return nil
	}
	if err := s.recordMany(evs); err != nil {
		return err
	}
	s.noteTx(len(evs))
	return nil
}

// recordMany commits the whole slice in one transaction under the store lock.
func (s *Store) recordMany(evs []*Event) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	for _, e := range evs {
		if _, err := s.recordTx(tx, e); err != nil {
			_ = tx.Rollback()
			return err
		}
	}
	return tx.Commit()
}

// Query returns events matching the filter, newest first.
func (s *Store) Query(f Filter) ([]Event, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	q := `SELECT id,ts,ts_ns,folder,path,category,severity,reason,resolution,ack_by,ack_ts,linked,peer_id FROM events WHERE 1=1`
	var args []any
	if f.Folder != "" {
		q += ` AND folder=?`
		args = append(args, f.Folder)
	}
	if f.Path != "" {
		q += ` AND path=?`
		args = append(args, f.Path)
	}
	if f.Category != "" {
		q += ` AND category=?`
		args = append(args, string(f.Category))
	}
	if f.MinSeverity != nil {
		q += ` AND severity>=?`
		args = append(args, int(*f.MinSeverity))
	}
	if f.OpenOnly {
		// "needing attention" = open warn+ events, matching CountOpen and
		// the red badge. The limit is intentionally NOT applied: attention
		// must always be complete so an old open condition can never hide
		// from the attention view.
		q += ` AND resolution=0 AND severity>=?`
		args = append(args, int(SevWarn))
	}
	if f.AfterID > 0 {
		q += ` AND id>?`
		args = append(args, f.AfterID)
	}
	if f.Since > 0 {
		q += ` AND ts>=?`
		args = append(args, f.Since)
	}
	if f.Self {
		// Local actions only: peer_id=0 means "this device caused it" (e.g.
		// local deletes, pulls we initiated). Peer-connectivity events (the
		// 'peers' folder) are about REMOTE devices and are excluded — they
		// still show under the peer they concern.
		q += ` AND peer_id=0 AND folder<>'peers'`
	} else if f.PeerID > 0 {
		// Events caused BY this peer, plus the peer-connectivity events for
		// that peer (which are stored under folder='peers', path=peer name).
		// int64() stores ids above MaxInt64 (high bit set) as signed
		// two's-complement, which SQLite/database-sql accept; read back as
		// uint64 below.
		q += ` AND (peer_id=? OR (folder='peers' AND path=?))`
		args = append(args, int64(f.PeerID), f.PeerName)
	}
	q += ` ORDER BY id DESC`
	// Attention queries (open=1) are never limited: the attention view must
	// always be complete so an old open condition can never hide from it.
	if f.Limit > 0 && !f.OpenOnly {
		q += ` LIMIT ?`
		args = append(args, f.Limit)
	}
	rows, err := s.db.Query(q, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []Event
	for rows.Next() {
		var e Event
		var ts, tsNs, peerID int64
		var ackTS sql.NullInt64
		if err := rows.Scan(&e.ID, &ts, &tsNs, &e.Folder, &e.Path, &e.Category,
			&e.Severity, &e.Reason, &e.Resolution, &e.AckBy, &ackTS, &e.Linked, &peerID); err != nil {
			return nil, err
		}
		e.PeerID = uint64(peerID) // back from two's-complement to the real id
		e.TS = time.Unix(ts, tsNs)
		if ackTS.Valid {
			t := time.Unix(ackTS.Int64, 0)
			e.AckTS = &t
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// Acknowledge marks an event acknowledged by who (with a timestamp). The
// record is not deleted; it re-opens if the condition persists.
func (s *Store) Acknowledge(id int64, by string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.Exec(
		`UPDATE events SET resolution=1, ack_by=?, ack_ts=? WHERE id=?`,
		by, time.Now().Unix(), id)
	return err
}

// AcknowledgeCondition acknowledges every OPEN occurrence of a condition
// (folder+path+category) at once. Used by the grouped "needs attention"
// view so one problem is acked as one unit.
func (s *Store) AcknowledgeCondition(folder, path string, cat Category, by string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.Exec(
		`UPDATE events SET resolution=1, ack_by=?, ack_ts=? WHERE resolution=0 AND folder=? AND path=? AND category=?`,
		by, time.Now().Unix(), folder, path, string(cat))
	return err
}

// ReopenMatching re-opens acknowledged events matching folder+path+category.
// Used when a condition is observed to still be present.
func (s *Store) ReopenMatching(folder, path string, cat Category) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.Exec(
		`UPDATE events SET resolution=0, ack_by='', ack_ts=NULL
		 WHERE folder=? AND path=? AND category=? AND resolution=1`,
		folder, path, string(cat))
	return err
}

// Resolve marks an event resolved (condition no longer present).
func (s *Store) Resolve(id int64, by string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.Exec(
		`UPDATE events SET resolution=2, ack_by=?, ack_ts=? WHERE id=?`,
		by, time.Now().Unix(), id)
	return err
}

// ResolveCondition resolves every open occurrence of a condition (all open
// events for folder+path+category). Use this when the underlying condition
// is gone, so a persistent problem cannot leave stale open records. Only
// warn+ (attention) events are touched — routine info events of the same
// condition stay neutral history.
func (s *Store) ResolveCondition(folder, path string, cat Category, by string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.Exec(
		`UPDATE events SET resolution=2, ack_by=?, ack_ts=? WHERE resolution=0 AND folder=? AND path=? AND category=? AND severity>=?`,
		by, time.Now().Unix(), folder, path, string(cat), int(SevWarn))
	return err
}

// ResolveAutoCondition is ResolveCondition but marks events as
// auto-resolved (resolution=3): the condition cleared itself programmatically
// rather than by user action. Used e.g. when a peer comes back online, so
// the "peer offline" attention notes stay in history as auto-resolved
// instead of needing a manual dismiss. Only warn+ events are touched.
func (s *Store) ResolveAutoCondition(folder, path string, cat Category, by string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.Exec(
		`UPDATE events SET resolution=3, ack_by=?, ack_ts=? WHERE resolution=0 AND folder=? AND path=? AND category=? AND severity>=?`,
		by, time.Now().Unix(), folder, path, string(cat), int(SevWarn))
	return err
}

// ResolveAutoReasonPrefix auto-resolves open warn+ events of one category in a
// folder whose REASON starts with prefix. Folder-level notes (the mass-change
// heads-up) have no path, so their text is the condition's identity.
func (s *Store) ResolveAutoReasonPrefix(folder string, cat Category, prefix, by string) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	res, err := s.db.Exec(
		`UPDATE events SET resolution=3, ack_by=?, ack_ts=? WHERE resolution=0 AND folder=? AND category=? AND severity>=? AND reason LIKE ?||'%'`,
		by, time.Now().Unix(), folder, string(cat), int(SevWarn), prefix)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// HasOpenCondition reports whether any open warn+ event matches the condition —
// a cheap existence check so callers can skip a resolve write on every round.
func (s *Store) HasOpenCondition(folder, path string, cat Category) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var one int
	err := s.db.QueryRow(
		`SELECT 1 FROM events WHERE resolution=0 AND folder=? AND path=? AND category=? AND severity>=? LIMIT 1`,
		folder, path, string(cat), int(SevWarn)).Scan(&one)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// CountOpen returns the number of distinct conditions needing attention:
// open events of at least warning severity, deduplicated by (folder, path,
// category) so one persistent problem counts once no matter how many
// occurrences are recorded.
func (s *Store) CountOpen() (int64, error) {
	return s.countOpen("")
}

// CountOpenFolder is CountOpen restricted to one folder.
func (s *Store) CountOpenFolder(folder string) (int64, error) {
	return s.countOpen(folder)
}

func (s *Store) countOpen(folder string) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var n int64
	// severity>=1 is spelled out rather than bound: it must match the predicate
	// of idx_events_open literally, or SQLite cannot use the partial index and
	// this turns into a full scan of the log on the status path (see init).
	// TestSevWarnIsOne pins the constant.
	q := `SELECT COUNT(*) FROM (SELECT 1 FROM events
		WHERE resolution=0 AND severity>=1`
	var args []any
	if folder != "" {
		q += ` AND folder=?`
		args = append(args, folder)
	}
	q += ` GROUP BY folder, path, category)`
	err := s.db.QueryRow(q, args...).Scan(&n)
	return n, err
}

// OldestOpenWarn returns the timestamp of the oldest open warning/error
// event (the "needs attention" set). It is used as the smart archive
// cutoff: nothing that still needs attention is ever archived by default.
func (s *Store) OldestOpenWarn() (time.Time, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var ts int64
	err := s.db.QueryRow(
		`SELECT MIN(ts) FROM events WHERE resolution=0 AND severity>=?`,
		int(SevWarn)).Scan(&ts)
	if err != nil || ts == 0 {
		return time.Time{}, false
	}
	return time.Unix(ts, 0), true
}

// CountArchive returns how many events are older than cutoff, and how many
// of those are open attention events (open warn+). Used for the archive
// preview so the UI can warn before permanently deleting anything.
func (s *Store) CountArchive(cutoff time.Time) (older, openOlder int, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cu := cutoff.Unix()
	if err := s.db.QueryRow(`SELECT COUNT(*) FROM events WHERE ts<?`, cu).Scan(&older); err != nil {
		return 0, 0, err
	}
	if err := s.db.QueryRow(
		`SELECT COUNT(*) FROM events WHERE ts<? AND resolution=0 AND severity>=?`,
		cu, int(SevWarn)).Scan(&openOlder); err != nil {
		return 0, 0, err
	}
	return older, openOlder, nil
}

// Archive permanently deletes events older than cutoff. Open attention
// events (unviewed warning/error conditions) are preserved unless
// includeOpen is true — the caller must surface a warning in that case,
// because it silently drops badge items. It returns the number of events
// deleted, how many of those were open attention events, and how many open
// attention events were kept.
func (s *Store) Archive(cutoff time.Time, includeOpen bool) (deleted, deletedOpen, keptOpen int, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cu := cutoff.Unix()
	// How many open attention events sit below the cutoff (relevant for the
	// warning when includeOpen=true, and for keptOpen otherwise).
	var openOlder int
	if err := s.db.QueryRow(
		`SELECT COUNT(*) FROM events WHERE ts<? AND resolution=0 AND severity>=?`,
		cu, int(SevWarn)).Scan(&openOlder); err != nil {
		return 0, 0, 0, err
	}
	var res sql.Result
	if includeOpen {
		res, err = s.db.Exec(`DELETE FROM events WHERE ts<?`, cu)
	} else {
		res, err = s.db.Exec(
			`DELETE FROM events WHERE ts<? AND NOT (resolution=0 AND severity>=?)`,
			cu, int(SevWarn))
	}
	if err != nil {
		return 0, 0, 0, err
	}
	n, _ := res.RowsAffected()
	if n > 0 {
		// Reclaim the freed pages so the database file actually shrinks —
		// in WAL mode freed pages are recycled internally but the file
		// never loses them without a VACUUM.
		_, _ = s.db.Exec(`VACUUM`)
	}
	if includeOpen {
		return int(n), openOlder, 0, nil
	}
	return int(n), 0, openOlder, nil
}
