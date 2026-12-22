// Package index implements the per-folder metadata index, stored in a
// dedicated SQLite database per synced folder (WAL mode). The filesystem
// is always the source of truth; the index is a rebuildable cache.
package index

import (
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	_ "modernc.org/sqlite"

	"crosssync/internal/hash"
	"crosssync/internal/version"
)

// Type of a filesystem entry.
type Type int

const (
	TypeFile Type = iota
	TypeDirectory
	TypeSymlink
)

// FileInfo is the indexed metadata for one path in a folder.
type FileInfo struct {
	Name       string         // relative path, slash-separated
	Size       int64          // 0 for directories/symlinks
	ModifiedS  int64          // unix seconds
	ModifiedNs int32          // nanosecond remainder
	Mode       uint32         // permission bits
	Type       Type           // file/directory/symlink
	Deleted    bool           // tombstone
	Invalid    bool           // temporarily unavailable for sync
	Version    version.Vector // version vector
	Sequence   int64          // local monotonic sequence
	BlockSize  int32          // block size used for Blocks (0 if none)
	Blocks     []byte         // per-block SHA-256 hashes, 32 bytes each, packed: block i is Block(i)
}

// BlockHashSize is the size of one block hash in FileInfo.Blocks (SHA-256).
const BlockHashSize = 32

// blocksCol is the value written to the NOT NULL blocks column: a nil slice
// is stored as empty.
func blocksCol(b []byte) []byte {
	if b == nil {
		return []byte{}
	}
	return b
}

// NumBlocks is the number of block hashes in fi.Blocks.
func (fi *FileInfo) NumBlocks() int { return len(fi.Blocks) / BlockHashSize }

// Block returns the hash of block i (a slice of fi.Blocks, not a copy).
func (fi *FileInfo) Block(i int) []byte {
	return fi.Blocks[i*BlockHashSize : (i+1)*BlockHashSize]
}

// SetBlocks stores hashes as one packed buffer.
func (fi *FileInfo) SetBlocks(hashes [][]byte) { fi.Blocks = hash.Flatten(hashes) }

// BlockHashes returns the hashes as [][]byte views into fi.Blocks (no copies).
func (fi *FileInfo) BlockHashes() [][]byte {
	n := fi.NumBlocks()
	if n == 0 {
		return nil
	}
	out := make([][]byte, n)
	for i := 0; i < n; i++ {
		out[i] = fi.Block(i)
	}
	return out
}

// Clone returns a deep copy of the FileInfo.
//
// Blocks are ONE packed []byte (32 bytes per SHA-256 hash) instead of a
// [][]byte: the old shape cost a 24-byte slice header per block on top of the
// 32-byte hash. The in-memory peer view holds ~60 blocks per entry on the
// Assets share (8 TB / 1.06M files -> 7.6 MB per file -> 128 KiB blocks), so
// the headers alone were ~1.4 GB of the view's ~4.3 GB live heap — the heap
// profile of 2026-12-22 showed index.(*FileInfo).Clone at 88.9% of in-use
// space and the 8 GiB container OOM-killed on the first exchange.
func (fi *FileInfo) Clone() *FileInfo {
	out := *fi
	out.Version = fi.Version.Clone()
	if len(fi.Blocks) > 0 {
		out.Blocks = append([]byte(nil), fi.Blocks...)
	} else {
		out.Blocks = nil
	}
	return &out
}

// Index is a single-folder index backed by SQLite.
type Index struct {
	mu       sync.Mutex // serializes writes; reads are safe via SQLite
	db       *sql.DB
	path     string
	folderID string
	nextSeq  int64
	writes   atomic.Int64 // bumped on every files-table write; see WriteSeq
	// Write-latency instrumentation: the plan's Phase 1 target is a commit
	// under 20 ms, and it cannot be chased without a live figure. Measured on
	// the production pair at 8-11 s per commit, which multiplies every batch,
	// scan and delete path in the daemon.
	wcount  atomic.Int64 // completed write transactions
	wtotNs  atomic.Int64 // total duration
	wmaxNs  atomic.Int64 // worst single transaction
	indexID string       // cached; generated and persisted on first use
	hookMu  sync.RWMutex
	hook    func(string) // see SetWriteHook
	// Prepared statements for the two calls every walk makes per entry. With a
	// plain db.QueryRow/Exec, database/sql prepares, executes and closes a
	// statement on EVERY call; a 1.17M-entry walk therefore pays 1.17M
	// prepare/close cycles (~0.7 ms each here) while the filesystem walk itself
	// takes 36 s. Prepared once, the same walk is bounded by the lookups.
	stmtMu  sync.Mutex
	getStmt *sql.Stmt
	putStmt *sql.Stmt
	// statsMu guards the cached folder aggregate. Stats() is six SUM(CASE ...)
	// expressions plus two LIKE '%…%' predicates over the whole files table —
	// measured at 2.9 s on the live 1.17M-row index, and the status refresher
	// called it every 5 s whether or not anything had changed.
	statsMu     sync.Mutex
	statsCache  Stats
	statsWrites int64 // ix.writes value the cache was computed at
	statsAt     time.Time
}

const selectFileCols = `SELECT name,size,modified_s,modified_ns,mode,type,deleted,invalid,version,sequence,block_size,blocks FROM files WHERE name=?`

// prepared returns the named statement, preparing it on first use. database/sql
// keeps one server-side statement per connection, so this is safe with the read
// pool and takes effect on every connection it hands out.
func (ix *Index) prepared(slot **sql.Stmt, query string) (*sql.Stmt, error) {
	ix.stmtMu.Lock()
	defer ix.stmtMu.Unlock()
	if *slot != nil {
		return *slot, nil
	}
	st, err := ix.db.Prepare(query)
	if err != nil {
		return nil, err
	}
	*slot = st
	return st, nil
}

// schemaVersion is the index layout this binary understands. The value lives in
// SQLite's own PRAGMA user_version, so an index written by an older build can be
// migrated forward and one written by a NEWER build is refused instead of being
// silently mis-read. Two versions coexisting in a cluster is normal (0.1.103 and
// 0.1.104 ran side by side during development), so the check is per-index.
const schemaVersion = 3

// migrations[i] upgrades user_version i to i+1.
//
// 1 -> 2: index on (size, modified_s, modified_ns). A scoped scan pairs a rename
// by asking "which indexed path has this exact size and mtime"; without the
// index that question is a full table scan of 1.17M rows, which is why every
// change-carrying scoped pass cost 60-80 s.
var migrations = []string{
	"", // unused: migrations[v] upgrades v to v+1, so version 1 lives at index 1
	`CREATE INDEX IF NOT EXISTS files_meta ON files(size, modified_s, modified_ns)`,
	// 2 -> 3: covering index for the Stats aggregate (files, size, dirs,
	// tombstones, conflict copies). The aggregate reads deleted, type, size
	// and name of every row; without an index that is a scan of the whole
	// TABLE, and every table row also carries the blocks blob. Measured live
	// on the 1.06M-row Assets index (modernc SQLite): 35-56 s per call, and
	// the 5 s status refresher recomputed it after every applied change —
	// once per change-carrying pass, stalling the refresher and any first
	// pass that starts through scanPassRemovals. With (deleted, type, size,
	// name) in the index the scan is covering: no row, no blob.
	`CREATE INDEX IF NOT EXISTS files_stats ON files(deleted, type, size, name)`,
}

const schema = `
CREATE TABLE IF NOT EXISTS files (
	name        TEXT PRIMARY KEY,
	size        INTEGER NOT NULL DEFAULT 0,
	modified_s  INTEGER NOT NULL DEFAULT 0,
	modified_ns INTEGER NOT NULL DEFAULT 0,
	mode        INTEGER NOT NULL DEFAULT 0,
	type        INTEGER NOT NULL DEFAULT 0,
	deleted     INTEGER NOT NULL DEFAULT 0,
	invalid     INTEGER NOT NULL DEFAULT 0,
	version     TEXT NOT NULL DEFAULT '{}',
	sequence    INTEGER NOT NULL,
	block_size  INTEGER NOT NULL DEFAULT 0,
	blocks      BLOB NOT NULL DEFAULT x''
);
CREATE INDEX IF NOT EXISTS idx_files_sequence ON files(sequence);
CREATE TABLE IF NOT EXISTS meta (
	key   TEXT PRIMARY KEY,
	value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS settling (
	name      TEXT    PRIMARY KEY,
	obs_size  INTEGER NOT NULL,
	obs_s     INTEGER NOT NULL,
	obs_ns    INTEGER NOT NULL,
	obs_count INTEGER NOT NULL,
	first_s   INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS missing (
	name    TEXT    PRIMARY KEY,
	first_s INTEGER NOT NULL,
	count   INTEGER NOT NULL
);
`

// Open opens (creating if needed) the per-folder index database at path.
// The parent directory is created if it does not exist.
func Open(path, folderID string) (*Index, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	// busy_timeout is a PER-CONNECTION pragma, and the pool below hands out
	// more than one, so it is requested in the DSN (modernc applies _pragma
	// to every new connection). 60 s, not 10: one commit on the live 1.06M-row
	// index costs ~8-11 s (measured), so a writer that waits behind two of them
	// would otherwise give up with SQLITE_BUSY.
	// cache_size is per connection and this index is gigabytes, so the default
	// 2 MB cache thrashes on every walk (a point lookup then costs a page read
	// each). 64 MB per connection keeps the b-tree interior and the hot leaf
	// pages resident across a 1.17M-entry pass.
	dsn := "file:" + filepath.ToSlash(path) +
		"?_pragma=busy_timeout(60000)&_pragma=journal_mode(WAL)&_pragma=cache_size(-65536)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	// A pool of readers over WAL, NOT one connection. With a single connection
	// every read queues behind whatever full scan is running (a 1.06M-row
	// List/ListAll holds it for minutes), so the sync planner could not even
	// read the index while a walk applied - the live pair sat with a round
	// "running" for hours, counts 500 files apart, and every fold looked like a
	// wedge. WAL lets readers share the file; SQLite still serialises writers
	// itself, and busy_timeout (above) covers the wait.
	db.SetMaxOpenConns(6)
	db.SetMaxIdleConns(6)
	ix := &Index{db: db, path: path, folderID: folderID}
	if err := ix.init(); err != nil {
		_ = db.Close()
		return nil, err
	}
	return ix, nil
}

// migrate brings the on-disk schema to schemaVersion. A brand-new file is
// created at the current version in one step; an older file walks the registry;
// a newer file is refused with a message that names both versions, because
// reading it with older code is how an index gets silently corrupted.
func (ix *Index) migrate() error {
	var have int
	if err := ix.db.QueryRow(`PRAGMA user_version`).Scan(&have); err != nil {
		return fmt.Errorf("index: schema version: %w", err)
	}
	if have > schemaVersion {
		return fmt.Errorf("index: %s was written by a newer build (schema %d, this build understands %d); upgrade this node instead of downgrading", ix.path, have, schemaVersion)
	}
	if have == schemaVersion {
		return nil
	}
	if _, err := ix.db.Exec(schema); err != nil {
		return fmt.Errorf("index: schema: %w", err)
	}
	for v := have; v < schemaVersion; v++ {
		if v < len(migrations) {
			if _, err := ix.db.Exec(migrations[v]); err != nil {
				return fmt.Errorf("index: migrating schema %d to %d: %w", v, v+1, err)
			}
		}
	}
	if _, err := ix.db.Exec(fmt.Sprintf(`PRAGMA user_version=%d`, schemaVersion)); err != nil {
		return fmt.Errorf("index: record schema version: %w", err)
	}
	if have > 0 {
		return nil
	}
	return nil
}

func (ix *Index) init() error {
	if _, err := ix.db.Exec(`PRAGMA journal_mode=WAL`); err != nil {
		return fmt.Errorf("index: enable WAL: %w", err)
	}
	// synchronous=NORMAL, not FULL. In WAL mode NORMAL still guarantees a
	// consistent database after a crash or power loss — it only drops the
	// per-commit fsync, so the last few transactions can be lost. Losing them
	// is harmless HERE because this index is a CACHE of what is on disk: a
	// missing or stale row makes the next scan re-stat and re-hash the file, and
	// the data plane fsyncs the file itself (staging commit) before any entry is
	// written. With FULL, every Put cost one fsync, which dominated the cost of
	// syncing many small files (measured ~10 files/s on this hardware).
	if _, err := ix.db.Exec(`PRAGMA synchronous=NORMAL`); err != nil {
		return fmt.Errorf("index: synchronous: %w", err)
	}
	if _, err := ix.db.Exec(`PRAGMA busy_timeout=10000`); err != nil {
		return fmt.Errorf("index: busy timeout: %w", err)
	}
	if err := ix.migrate(); err != nil {
		return err
	}
	// The rename prefilter's index is ensured HERE, not only by the migration:
	// a build (0.1.189) bumped user_version to 2 without creating it, because
	// migrations[v] upgrades v to v+1 and the slice entry was at index 0. Those
	// databases now claim version 2 while lacking the index, so the migration
	// will never run for them. CREATE INDEX IF NOT EXISTS is idempotent and
	// costs one pass the first time.
	if _, err := ix.db.Exec(`CREATE INDEX IF NOT EXISTS files_meta ON files(size, modified_s, modified_ns)`); err != nil {
		return fmt.Errorf("index: files_meta: %w", err)
	}

	// Determine next sequence from the max stored sequence.
	var max int64
	if err := ix.db.QueryRow(`SELECT COALESCE(MAX(sequence),0) FROM files`).Scan(&max); err != nil {
		return fmt.Errorf("index: max sequence: %w", err)
	}
	ix.nextSeq = max + 1
	return nil
}

// Close closes the database.
// recordWrite updates the write-latency counters (Phase 1 instrumentation).
func (ix *Index) recordWrite(d time.Duration) {
	ns := d.Nanoseconds()
	ix.wcount.Add(1)
	ix.wtotNs.Add(ns)
	for {
		cur := ix.wmaxNs.Load()
		if ns <= cur || ix.wmaxNs.CompareAndSwap(cur, ns) {
			return
		}
	}
}

// WriteStats reports the number of completed index write transactions, the mean
// duration in milliseconds and the worst single one. Cheap and lock-free: the
// status poller reads it every few seconds.
func (ix *Index) WriteStats() (count int64, avgMs, maxMs float64) {
	n := ix.wcount.Load()
	if n == 0 {
		return 0, 0, 0
	}
	return n, float64(ix.wtotNs.Load()) / float64(n) / 1e6, float64(ix.wmaxNs.Load()) / 1e6
}

func (ix *Index) Close() error {
	ix.stmtMu.Lock()
	if ix.getStmt != nil {
		_ = ix.getStmt.Close()
		ix.getStmt = nil
	}
	if ix.putStmt != nil {
		_ = ix.putStmt.Close()
		ix.putStmt = nil
	}
	ix.stmtMu.Unlock()
	return ix.db.Close()
}

// SetWriteHook installs a callback invoked with the name of every entry put,
// batched, seeded or deleted. The engine uses it to keep the pending lists
// incremental: the index is the one place every write passes through,
// including the writes the session makes on behalf of a peer. It must not call
// back into the index (the hook runs while the write lock is held).
func (ix *Index) SetWriteHook(fn func(string)) {
	ix.hookMu.Lock()
	ix.hook = fn
	ix.hookMu.Unlock()
}

// touched reports the written names to the hook, if any.
func (ix *Index) touched(names ...string) {
	ix.hookMu.RLock()
	fn := ix.hook
	ix.hookMu.RUnlock()
	if fn == nil {
		return
	}
	for _, n := range names {
		if n != "" {
			fn(n)
		}
	}
}

// Path returns the database file path.
func (ix *Index) Path() string { return ix.path }

// FolderID returns the folder id this index belongs to.
func (ix *Index) FolderID() string { return ix.folderID }

// Stats is a single-pass aggregate of the index. For very large folders
// this is far cheaper than iterating every row in Go (COUNT/SUM run inside
// SQLite).
type Stats struct {
	Files         int   // live files + symlinks (not directories, not tombstones)
	Directories   int   // live directories
	Tombstones    int   // deleted entries (live files + dirs that are gone)
	ConflictFiles int   // live conflict copies (.sync-conflict-…)
	Size          int64 // bytes of live files + symlinks (dirs/tombstones are 0 anyway)
	ConflictBytes int64 // bytes used by live conflict copies
}

// Stats computes the aggregate counts/sizes. conflictSubstr is the
// substring that marks a conflict copy (e.g. the .sync-conflict- suffix);
// only live (non-deleted) names containing it count as conflicts.
func (ix *Index) Stats(conflictSubstr string) (Stats, error) {
	// Serve from cache while nothing has been written since the last
	// computation. The figure only changes when the files table does, and the
	// status poller asks every few seconds: measured, an uncached call is
	// ~2.9 s of table scan on a 1.17M-row index, i.e. a permanent background
	// tax for a number that had not moved.
	//
	// statsAt, not statsWrites, tells "computed": an index reopened with no
	// writes since has writes == 0, which the old `statsWrites != 0` guard
	// read as "never computed" — so EVERY call recomputed. Measured live on
	// Tower (1.06M rows, modernc SQLite on the array): the 5 s status
	// refresher sat in this aggregate for ~35 s per call, indefinitely, and a
	// first pass starting called it again on its way to startScan — the
	// resumed folder's first pass began 35-39 s after the operator unpaused it.
	ix.statsMu.Lock()
	if !ix.statsAt.IsZero() && ix.statsWrites == ix.writes.Load() && time.Since(ix.statsAt) < statsCacheTTL {
		st := ix.statsCache
		ix.statsMu.Unlock()
		return st, nil
	}
	ix.statsMu.Unlock()
	var st Stats
	like := "%" + conflictSubstr + "%"
	err := ix.db.QueryRow(statsQuery, like, like).
		Scan(&st.Files, &st.Size, &st.Directories, &st.Tombstones, &st.ConflictFiles, &st.ConflictBytes)
	if err != nil {
		return st, err
	}
	ix.statsMu.Lock()
	ix.statsCache = st
	ix.statsWrites = ix.writes.Load()
	ix.statsAt = time.Now()
	ix.statsMu.Unlock()
	return st, nil
}

// statsQuery is the Stats aggregate. INDEXED BY files_stats (migration 2 -> 3):
// a covering scan of the small (deleted, type, size, name) index instead of the
// whole table with its blocks blobs — every column read here is in that index.
// The plan is pinned by TestStatsQueryIsCovering.
//
// ConflictFiles/ConflictBytes are FILES only (type IN (0,2), like Files): a
// directory whose name carries the conflict suffix is a conflict dir, not a
// conflict file, and counting it made the "N conflict copies" figure include
// folders (conflict copies of directories are created as directories).
const statsQuery = `SELECT
	COALESCE(SUM(CASE WHEN deleted=0 AND type IN (0,2) THEN 1 ELSE 0 END),0),
	COALESCE(SUM(CASE WHEN deleted=0 AND type IN (0,2) THEN size ELSE 0 END),0),
	COALESCE(SUM(CASE WHEN deleted=0 AND type=1 THEN 1 ELSE 0 END),0),
	COALESCE(SUM(CASE WHEN deleted=1 THEN 1 ELSE 0 END),0),
	COALESCE(SUM(CASE WHEN deleted=0 AND type IN (0,2) AND name LIKE ? THEN 1 ELSE 0 END),0),
	COALESCE(SUM(CASE WHEN deleted=0 AND type IN (0,2) AND name LIKE ? THEN size ELSE 0 END),0)
	FROM files INDEXED BY files_stats`

// statsCacheTTL bounds how stale an UNCHANGED aggregate may be. Any write to the
// files table invalidates it immediately (statsWrites), so this only limits how
// often an idle folder recomputes a number that cannot have changed.
const statsCacheTTL = 10 * time.Minute

// IntegrityCheck runs SQLite's integrity check (full page verification).
// It is comparatively slow on large databases, so prefer QuickCheck for a
// fast startup check and run this when corruption is suspected.
func (ix *Index) IntegrityCheck() error {
	rows, err := ix.db.Query(`PRAGMA integrity_check`)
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
			return fmt.Errorf("index integrity: %s", result)
		}
	}
	return rows.Err()
}

// QuickCheck runs SQLite's fast structural check. It only verifies the
// on-disk structure (not every page checksum), so it is cheap enough to run
// at daemon startup to catch unreadable or truncated index files.
func (ix *Index) QuickCheck() error {
	rows, err := ix.db.Query(`PRAGMA quick_check`)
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
			return fmt.Errorf("index quick check: %s", result)
		}
	}
	return rows.Err()
}

// NextSequence reserves the next monotonic sequence number.
func (ix *Index) NextSequence() int64 {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	return ix.allocSequence()
}

func (ix *Index) allocSequence() int64 {
	seq := ix.nextSeq
	ix.nextSeq++
	return seq
}

// WriteSeq counts write operations against the files table. It is a cache key
// for "has anything changed since I computed this?", and it must be monotonic
// per WRITE rather than per sequence: an adopted entry carries the PEER's
// sequence, which can be lower than our nextSeq, so MaxSeq can stay put
// across a real change and a cached answer would look current.
func (ix *Index) WriteSeq() int64 { return ix.writes.Load() }

// MaxSeq returns the highest sequence assigned so far (0 when empty).
func (ix *Index) MaxSeq() int64 {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	return ix.nextSeq - 1
}

// IndexID returns this index's generation identifier, generating and
// persisting a random one on first use. The ID changes if the database is
// ever recreated from scratch, which forces a full re-exchange.
func (ix *Index) IndexID() (string, error) {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	if ix.indexID != "" {
		return ix.indexID, nil
	}
	var id string
	err := ix.db.QueryRow(`SELECT value FROM meta WHERE key='index_id'`).Scan(&id)
	if err == nil && id != "" {
		ix.indexID = id
		return id, nil
	}
	if err != nil && err != sql.ErrNoRows {
		return "", err
	}
	randBytes := make([]byte, 16)
	if _, err := rand.Read(randBytes); err != nil {
		return "", err
	}
	id = hex.EncodeToString(randBytes)
	if _, err := ix.db.Exec(`INSERT INTO meta(key,value) VALUES('index_id',?)`, id); err != nil {
		return "", err
	}
	ix.indexID = id
	return id, nil
}

const upsertFileSQL = `
		INSERT INTO files(name,size,modified_s,modified_ns,mode,type,deleted,invalid,version,sequence,block_size,blocks)
		VALUES(?,?,?,?,?,?,?,?,?,?,?,?)
		ON CONFLICT(name) DO UPDATE SET
			size=excluded.size, modified_s=excluded.modified_s,
			modified_ns=excluded.modified_ns, mode=excluded.mode,
			type=excluded.type, deleted=excluded.deleted,
			invalid=excluded.invalid, version=excluded.version,
			sequence=excluded.sequence, block_size=excluded.block_size,
			blocks=excluded.blocks`

// Put upserts a FileInfo. If fi.Sequence is 0 a new sequence is allocated.
func (ix *Index) Put(fi *FileInfo) error {
	defer ix.writes.Add(1)
	start := time.Now()
	defer func() { ix.recordWrite(time.Since(start)) }()
	ix.mu.Lock()
	defer ix.mu.Unlock()
	if fi.Sequence == 0 {
		fi.Sequence = ix.allocSequence()
	}
	ver, err := json.Marshal(fi.Version)
	if err != nil {
		return err
	}
	st, serr := ix.prepared(&ix.putStmt, upsertFileSQL)
	if serr != nil {
		return serr
	}
	_, err = st.Exec(
		fi.Name, fi.Size, fi.ModifiedS, fi.ModifiedNs, fi.Mode,
		int(fi.Type), boolInt(fi.Deleted), boolInt(fi.Invalid),
		string(ver), fi.Sequence, fi.BlockSize, blocksCol(fi.Blocks))
	if err != nil {
		return err
	}
	ix.touched(fi.Name)
	return nil
}

// PutBatch upserts many FileInfo entries in a single transaction: one WAL
// fsync instead of one per entry. That is the difference that matters when a
// single scan applies thousands of changes (e.g. a folder rename). Sequence
// allocation and the transaction run under the index lock, consistent with
// Put. The transaction is rolled back on any error, so a batch is atomic.
func (ix *Index) PutBatch(files []*FileInfo) error {
	defer ix.writes.Add(1)
	start := time.Now()
	defer func() { ix.recordWrite(time.Since(start)) }()
	ix.mu.Lock()
	defer ix.mu.Unlock()
	if len(files) == 0 {
		return nil
	}
	tx, err := ix.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }() // no-op after Commit
	stmt, err := tx.Prepare(`
		INSERT INTO files(name,size,modified_s,modified_ns,mode,type,deleted,invalid,version,sequence,block_size,blocks)
		VALUES(?,?,?,?,?,?,?,?,?,?,?,?)
		ON CONFLICT(name) DO UPDATE SET
			size=excluded.size, modified_s=excluded.modified_s,
			modified_ns=excluded.modified_ns, mode=excluded.mode,
			type=excluded.type, deleted=excluded.deleted,
			invalid=excluded.invalid, version=excluded.version,
			sequence=excluded.sequence, block_size=excluded.block_size,
			blocks=excluded.blocks`)
	if err != nil {
		return err
	}
	defer func() { _ = stmt.Close() }()
	for _, fi := range files {
		if fi.Sequence == 0 {
			fi.Sequence = ix.allocSequence()
		}
		ver, err := json.Marshal(fi.Version)
		if err != nil {
			return err
		}
		if _, err := stmt.Exec(fi.Name, fi.Size, fi.ModifiedS, fi.ModifiedNs, fi.Mode,
			int(fi.Type), boolInt(fi.Deleted), boolInt(fi.Invalid),
			string(ver), fi.Sequence, fi.BlockSize, blocksCol(fi.Blocks)); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	names := make([]string, len(files))
	for i, fi := range files {
		names[i] = fi.Name
	}
	ix.touched(names...)
	return nil
}

// Delete removes an entry from the index.
func (ix *Index) Delete(name string) error {
	defer ix.writes.Add(1)
	ix.mu.Lock()
	defer ix.mu.Unlock()
	_, err := ix.db.Exec(`DELETE FROM files WHERE name=?`, name)
	if err == nil {
		ix.touched(name)
	}
	return err
}

// SeedBulk inserts a large number of entries in one transaction, allocating
// fresh sequences from nextSeq. Unlike PutBatch (which upserts), it does no
// conflict handling and is meant for bulk population (tests, initial
// import). Returns the number of entries inserted.
func (ix *Index) SeedBulk(files []*FileInfo) error {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	if len(files) == 0 {
		return nil
	}
	tx, err := ix.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }() // no-op after Commit
	stmt, err := tx.Prepare(`
		INSERT INTO files(name,size,modified_s,modified_ns,mode,type,deleted,invalid,version,sequence,block_size,blocks)
		VALUES(?,?,?,?,?,?,?,?,?,?,?,?)`)
	if err != nil {
		return err
	}
	defer func() { _ = stmt.Close() }()
	for _, fi := range files {
		fi.Sequence = ix.allocSequence()
		ver, err := json.Marshal(fi.Version)
		if err != nil {
			return err
		}
		if _, err := stmt.Exec(fi.Name, fi.Size, fi.ModifiedS, fi.ModifiedNs, fi.Mode,
			int(fi.Type), boolInt(fi.Deleted), boolInt(fi.Invalid),
			string(ver), fi.Sequence, fi.BlockSize, blocksCol(fi.Blocks)); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	names := make([]string, len(files))
	for i, fi := range files {
		names[i] = fi.Name
	}
	ix.touched(names...)
	return nil
}

// Get returns the indexed entry for name, or (nil,false,nil) if absent.
func (ix *Index) Get(name string) (*FileInfo, bool, error) {
	st, err := ix.prepared(&ix.getStmt, selectFileCols)
	if err != nil {
		return nil, false, err
	}
	row := st.QueryRow(name)
	fi := &FileInfo{}
	var ver string
	var deleted, invalid int
	var blocks []byte
	if err := row.Scan(&fi.Name, &fi.Size, &fi.ModifiedS, &fi.ModifiedNs, &fi.Mode,
		&fi.Type, &deleted, &invalid, &ver, &fi.Sequence, &fi.BlockSize, &blocks); err != nil {
		if err == sql.ErrNoRows {
			return nil, false, nil
		}
		return nil, false, err
	}
	fi.Deleted = deleted != 0
	fi.Invalid = invalid != 0
	if err := json.Unmarshal([]byte(ver), &fi.Version); err != nil {
		return nil, false, err
	}
	if blocks != nil {
		fi.Blocks = append([]byte(nil), blocks...)
	}
	return fi, true, nil
}

// List iterates over all non-deleted entries in the index.
func (ix *Index) List(fn func(*FileInfo) error) error {
	rows, err := ix.db.Query(`SELECT name,size,modified_s,modified_ns,mode,type,deleted,invalid,version,sequence,block_size,blocks FROM files WHERE deleted=0`)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		fi := &FileInfo{}
		if err := scanRow(rows, fi); err != nil {
			return err
		}
		if err := fn(fi); err != nil {
			return err
		}
	}
	return rows.Err()
}

// GetMany returns the live entries for names, in one query. Callers that need a
// few hundred rows (the attention list) must not issue one query per row: on a
// folder that is being written to, every query queues behind the scanner's lock
// and the page ends up waiting tens of seconds for information it has in hand.
func (ix *Index) GetMany(names []string) (map[string]*FileInfo, error) {
	out := make(map[string]*FileInfo, len(names))
	const chunk = 400 // stay well under SQLite's bound-variable limit
	for start := 0; start < len(names); start += chunk {
		end := start + chunk
		if end > len(names) {
			end = len(names)
		}
		part := names[start:end]
		args := make([]any, len(part))
		holders := make([]string, len(part))
		for i, n := range part {
			args[i] = n
			holders[i] = "?"
		}
		q := `SELECT name,size,modified_s,modified_ns,mode,type,deleted,invalid,version,sequence,block_size,blocks FROM files WHERE deleted=0 AND name IN (` + strings.Join(holders, ",") + `)`
		rows, err := ix.db.Query(q, args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			fi := &FileInfo{}
			if err := scanRow(rows, fi); err != nil {
				_ = rows.Close()
				return nil, err
			}
			out[fi.Name] = fi
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return nil, err
		}
		_ = rows.Close()
	}
	return out, nil
}

// ListLike iterates the live entries whose name contains substr, with the
// filter applied in SQL so only matching rows are decoded. It exists for
// conflict discovery: walking every entry to find the handful of
// ".sync-conflict-*" copies cost ~48 s on an 84k-entry folder under load, which
// the attention list cannot afford on a page open.
func (ix *Index) ListLike(substr string, fn func(*FileInfo) error) error {
	if substr == "" {
		return fmt.Errorf("index: ListLike needs a substring")
	}
	rows, err := ix.db.Query(`SELECT name,size,modified_s,modified_ns,mode,type,deleted,invalid,version,sequence,block_size,blocks FROM files WHERE deleted=0 AND name LIKE ? ESCAPE '\'`, "%"+escapeLike(substr)+"%")
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		fi := &FileInfo{}
		if err := scanRow(rows, fi); err != nil {
			return err
		}
		if err := fn(fi); err != nil {
			return err
		}
	}
	return rows.Err()
}

// escapeLike neutralises LIKE wildcards in a literal substring.
func escapeLike(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, "%", `\%`)
	return strings.ReplaceAll(s, "_", `\_`)
}

// ListPrefix iterates the live entries strictly under a directory prefix
// ("dir/" form), deepest name first. It is a name RANGE scan — name is the
// primary key — so the cost is proportional to the subtree, not to the folder,
// which matters when a directory tombstone has to walk its children.
// ListByMeta iterates every entry (live or tombstoned) with this exact
// (size, mtime). It is the rename prefilter: a rename preserves both, so the
// candidate set for a newly added path is this query rather than a full scan.
// Uses files_meta (schema 2).
func (ix *Index) ListByMeta(size, modS int64, modNs int32, fn func(*FileInfo) error) error {
	rows, err := ix.db.Query(`SELECT name,size,modified_s,modified_ns,mode,type,deleted,invalid,version,sequence,block_size,blocks
		FROM files WHERE size=? AND modified_s=? AND modified_ns=?`, size, modS, modNs)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		fi := &FileInfo{}
		if err := scanRow(rows, fi); err != nil {
			return err
		}
		if err := fn(fi); err != nil {
			return err
		}
	}
	return rows.Err()
}

// ListDeleted iterates the TOMBSTONED entries only. A scoped pass needs exactly
// these (they are the rename sources for paths another pass observed vanish) and
// has no use for the live rows: it never walked them, so "not seen" says nothing
// about them. Listing the whole table instead cost a scoped pass 60-80 s on a
// 1.17M-row index — the tail that made an 84 s "instant" write.
func (ix *Index) ListDeleted(fn func(*FileInfo) error) error {
	rows, err := ix.db.Query(`SELECT name,size,modified_s,modified_ns,mode,type,deleted,invalid,version,sequence,block_size,blocks FROM files WHERE deleted=1`)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		fi := &FileInfo{}
		if err := scanRow(rows, fi); err != nil {
			return err
		}
		if err := fn(fi); err != nil {
			return err
		}
	}
	return rows.Err()
}

func (ix *Index) ListPrefix(prefix string, fn func(*FileInfo) error) error {
	if prefix == "" || !strings.HasSuffix(prefix, "/") {
		return fmt.Errorf("index: ListPrefix needs a trailing slash, got %q", prefix)
	}
	// "dir/" -> "dir0": every name under the prefix sorts in [prefix, upper).
	upper := prefix[:len(prefix)-1] + string(prefix[len(prefix)-1]+1)
	rows, err := ix.db.Query(`SELECT name,size,modified_s,modified_ns,mode,type,deleted,invalid,version,sequence,block_size,blocks FROM files WHERE deleted=0 AND name >= ? AND name < ? ORDER BY name DESC`, prefix, upper)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		fi := &FileInfo{}
		if err := scanRow(rows, fi); err != nil {
			return err
		}
		if err := fn(fi); err != nil {
			return err
		}
	}
	return rows.Err()
}

// FileMeta is the small slice of a live row a full-walk "unchanged" check
// needs: size, mtime and type. Deliberately NOT *FileInfo — the block list of
// a large file is kilobytes and the whole-row snapshot reached 22.8 GB RSS on
// the 1.06M-row Assets index (RowSnapshot below), which is why it was turned
// off; this is ~140 MB there.
type FileMeta struct {
	Size       int64
	ModifiedS  int64
	ModifiedNs int32
	Type       Type
}

// MetaSnapshot returns name → FileMeta for every LIVE row in one sequential
// scan (four small columns, no block lists, no version JSON). A full walk asks
// the index about every entry it meets; answered with one GetMany per
// directory those queries were ~50% of the walk's CPU in the 0.1.253 live
// profile (assets-walk-cpu-253). The walk's unchanged check needs only these
// fields; anything else (the forceHash prevKey) falls back to Get.
func (ix *Index) MetaSnapshot() (map[string]FileMeta, error) {
	rows, err := ix.db.Query(`SELECT name,size,modified_s,modified_ns,type FROM files WHERE deleted=0`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := make(map[string]FileMeta, 1<<16)
	for rows.Next() {
		var name string
		var m FileMeta
		if err := rows.Scan(&name, &m.Size, &m.ModifiedS, &m.ModifiedNs, &m.Type); err != nil {
			return nil, err
		}
		out[name] = m
	}
	return out, rows.Err()
}

// RowsSnapshot returns every LIVE entry keyed by name: one sequential scan, then
// map lookups for the rest of the pass.
//
// Superseded for the walk by MetaSnapshot: this carries every block list and
// hit 22.8 GB RSS on the live 1.06M-row index. Kept for callers that need the
// whole row.
func (ix *Index) RowsSnapshot() (map[string]*FileInfo, error) {
	rows, err := ix.db.Query(`SELECT name,size,modified_s,modified_ns,mode,type,deleted,invalid,version,sequence,block_size,blocks FROM files WHERE deleted=0`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := make(map[string]*FileInfo, 1<<20)
	for rows.Next() {
		fi := &FileInfo{}
		if err := scanRow(rows, fi); err != nil {
			return nil, err
		}
		out[fi.Name] = fi
	}
	return out, rows.Err()
}

// ChildrenSnapshot returns every LIVE name in the index grouped by its parent
// directory: map["3D/Vray"] = {"3D/Vray/a.max", "3D/Vray/b.max", ...}.
//
// This is what lets the walk stop statting entries it does not need. A readdir
// answers "what is in this directory" for one round trip (~26,500 entries/s through
// shfs, measured) while a stat per entry costs 3.6x that, and the scanner's own
// per-entry index lookup cost another 4x on top. With the whole name set in memory,
// a directory whose child names all match the index needs no stats at all, and a
// directory that changed stats only the names that differ.
//
// Cost: one sequential scan of the name column. It is the price of the pass, not a
// price per entry — measured on the live 1.17M-row index in the benchmark test.
func (ix *Index) ChildrenSnapshot() (map[string][]string, error) {
	rows, err := ix.db.Query(`SELECT name FROM files WHERE deleted=0`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := make(map[string][]string, 131072)
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		dir := ""
		if i := strings.LastIndexByte(name, '/'); i >= 0 {
			dir = name[:i]
		}
		out[dir] = append(out[dir], name)
	}
	return out, rows.Err()
}

// ListDir returns the LIVE entries directly inside dir, keyed by name, in one
// query. The walk looks up every entry it meets (1.17M point queries on the live
// folder); a directory's contents arrive in a single range scan instead, which is
// what turns the walk's cost from per-entry to per-directory.
func (ix *Index) ListDir(dir string) (map[string]*FileInfo, error) {
	prefix := ""
	if dir != "" {
		prefix = dir + "/"
	}
	q := `SELECT name,size,modified_s,modified_ns,mode,type,deleted,invalid,version,sequence,block_size,blocks FROM files WHERE deleted=0`
	args := []any{}
	if prefix != "" {
		// "dir/" -> "dir0": every name under the prefix sorts in [prefix, upper).
		upper := prefix[:len(prefix)-1] + string(prefix[len(prefix)-1]+1)
		q += ` AND name >= ? AND name < ?`
		args = append(args, prefix, upper)
	}
	rows, err := ix.db.Query(q, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := map[string]*FileInfo{}
	for rows.Next() {
		fi := &FileInfo{}
		if err := scanRow(rows, fi); err != nil {
			return nil, err
		}
		rest := fi.Name
		if prefix != "" {
			if !strings.HasPrefix(fi.Name, prefix) {
				continue
			}
			rest = fi.Name[len(prefix):]
		}
		if strings.IndexByte(rest, '/') >= 0 {
			continue // a deeper descendant: a different directory's row
		}
		out[fi.Name] = fi
	}
	return out, rows.Err()
}

// ListAll iterates over every entry in the index, including tombstones
// (deleted entries). Used for full index exchange and propagation of
// deletions.
func (ix *Index) ListAll(fn func(*FileInfo) error) error {
	rows, err := ix.db.Query(`SELECT name,size,modified_s,modified_ns,mode,type,deleted,invalid,version,sequence,block_size,blocks FROM files`)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		fi := &FileInfo{}
		if err := scanRow(rows, fi); err != nil {
			return err
		}
		if err := fn(fi); err != nil {
			return err
		}
	}
	return rows.Err()
}

// ListAfter iterates over every entry with sequence greater than seq,
// including tombstones. Used for delta index exchange: entries a peer has
// not seen since it last acknowledged maxSeq.
func (ix *Index) ListAfter(seq int64, fn func(*FileInfo) error) error {
	rows, err := ix.db.Query(`SELECT name,size,modified_s,modified_ns,mode,type,deleted,invalid,version,sequence,block_size,blocks FROM files WHERE sequence > ?`, seq)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		fi := &FileInfo{}
		if err := scanRow(rows, fi); err != nil {
			return err
		}
		if err := fn(fi); err != nil {
			return err
		}
	}
	return rows.Err()
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanRow(row rowScanner, fi *FileInfo) error {
	var ver string
	var deleted, invalid int
	var blocks []byte
	if err := row.Scan(&fi.Name, &fi.Size, &fi.ModifiedS, &fi.ModifiedNs, &fi.Mode,
		&fi.Type, &deleted, &invalid, &ver, &fi.Sequence, &fi.BlockSize, &blocks); err != nil {
		return err
	}
	fi.Deleted = deleted != 0
	fi.Invalid = invalid != 0
	if err := json.Unmarshal([]byte(ver), &fi.Version); err != nil {
		return err
	}
	if blocks != nil {
		fi.Blocks = append([]byte(nil), blocks...)
	}
	return nil
}

// SetMeta stores a metadata key/value in the index.
func (ix *Index) SetMeta(key, value string) error {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	_, err := ix.db.Exec(`
		INSERT INTO meta(key,value) VALUES(?,?)
		ON CONFLICT(key) DO UPDATE SET value=excluded.value`, key, value)
	return err
}

// GetMeta returns a metadata value, or (value,false,nil) if absent.
func (ix *Index) GetMeta(key string) (string, bool, error) {
	var value string
	err := ix.db.QueryRow(`SELECT value FROM meta WHERE key=?`, key).Scan(&value)
	if err == sql.ErrNoRows {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return value, true, nil
}

// peerIndexState is the persisted record of what a peer was last told
// about this folder's index. SessionID is the peer's session id at the
// time it was told: the peer's in-memory view of our index is only valid
// for the life of that peer process, so a changed peer session invalidates
// the marker and forces a full re-exchange (a delta would be an empty
// no-op merged into the peer's wiped view).
type peerIndexState struct {
	IndexID   string `json:"index_id"`
	MaxSeq    int64  `json:"max_seq"`
	SessionID string `json:"session_id,omitempty"`
}

// GetPeerIndex returns the index state last sent to peerID, or ok=false if
// the peer has never received this folder's index from us.
func (ix *Index) GetPeerIndex(peerID uint64) (indexID string, maxSeq int64, sessionID string, ok bool, err error) {
	raw, found, err := ix.GetMeta(peerIndexKey(peerID))
	if err != nil || !found {
		return "", 0, "", false, err
	}
	var st peerIndexState
	if err := json.Unmarshal([]byte(raw), &st); err != nil {
		return "", 0, "", false, err
	}
	return st.IndexID, st.MaxSeq, st.SessionID, true, nil
}

// SetPeerIndex records the index state sent to peerID. This must only be
// called after a session in which the peer actually received everything up
// to maxSeq; see node.sendIndexes/recordPeerIndex.
func (ix *Index) SetPeerIndex(peerID uint64, indexID string, maxSeq int64, sessionID string) error {
	raw, err := json.Marshal(peerIndexState{IndexID: indexID, MaxSeq: maxSeq, SessionID: sessionID})
	if err != nil {
		return err
	}
	return ix.SetMeta(peerIndexKey(peerID), string(raw))
}

// PeerIndexSeqs returns, per peer, the last sequence of this index recorded as
// SENT to that peer (the MaxSeq half of SetPeerIndex). One small metadata read
// at folder open, so the pending gate — which runs on every /api/status poll —
// can answer "has this peer been sent everything?" from memory instead of a
// SQL query under the engine lock.
func (ix *Index) PeerIndexSeqs() (map[uint64]int64, error) {
	rows, err := ix.db.Query(`SELECT key, value FROM meta WHERE key GLOB 'peer_index:*'`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := map[uint64]int64{}
	for rows.Next() {
		var key, value string
		if err := rows.Scan(&key, &value); err != nil {
			return nil, err
		}
		id, perr := strconv.ParseUint(strings.TrimPrefix(key, "peer_index:"), 10, 64)
		if perr != nil {
			continue
		}
		var st peerIndexState
		if json.Unmarshal([]byte(value), &st) != nil {
			continue
		}
		out[id] = st.MaxSeq
	}
	return out, rows.Err()
}

func peerIndexKey(peerID uint64) string {
	return "peer_index:" + strconv.FormatUint(peerID, 10)
}

// peerViewKey is the meta key that records when this folder's stored view of
// peerID's index was last COMPLETED (the final frame of a full exchange, or a
// delta merged into a complete view). It sits beside peerIndexKey, which
// records the other direction — what the peer was last told about OUR index.
//
// It exists because the pending counters are a statement about "my index vs my
// copy of yours", and the moment that copy was taken is part of the statement.
// That moment lived only in the engine's memory, so every daemon restart erased
// it and EVERY folder (an idle, perfectly-in-sync one included) read as
// "no completed index exchange with a peer yet" until its own exchange landed.
// Measured live: a long first index of one folder left the other folders showing
// "awaiting sync" for 50 minutes, including a 741-file folder that was in sync.
func peerViewKey(peerID uint64) string {
	return "peer_view_at:" + strconv.FormatUint(peerID, 10)
}

// SetPeerViewExchange records when a complete exchange of peerID's index for
// this folder finished. Called by the sync engine's EndPeerViewExchange, i.e.
// only when a view is actually complete — never for a partial (chunked) one.
func (ix *Index) SetPeerViewExchange(peerID uint64, at time.Time) error {
	return ix.SetMeta(peerViewKey(peerID), strconv.FormatInt(at.Unix(), 10))
}

// PeerViewExchanges returns every recorded exchange time for this folder, keyed
// by peer. One small metadata read at folder open — the pending gate itself
// stays in-memory (it runs on the /api/status path, which must not touch SQL).
// A malformed value is skipped, never an error: a corrupt timestamp must not
// stop a daemon from opening its index.
func (ix *Index) PeerViewExchanges() (map[uint64]time.Time, error) {
	rows, err := ix.db.Query(`SELECT key, value FROM meta WHERE key GLOB 'peer_view_at:*'`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := map[uint64]time.Time{}
	for rows.Next() {
		var key, value string
		if err := rows.Scan(&key, &value); err != nil {
			return nil, err
		}
		id, perr := strconv.ParseUint(strings.TrimPrefix(key, "peer_view_at:"), 10, 64)
		if perr != nil {
			continue
		}
		sec, perr := strconv.ParseInt(value, 10, 64)
		if perr != nil || sec <= 0 {
			continue
		}
		out[id] = time.Unix(sec, 0)
	}
	return out, rows.Err()
}

// RemovePeerViewExchange drops the recorded exchange time for peerID, used when
// a peer is removed from the configuration: the timestamp describes a view that
// is deliberately dropped, so keeping it would let a re-added peer inherit it.
func (ix *Index) RemovePeerViewExchange(peerID uint64) error {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	_, err := ix.db.Exec(`DELETE FROM meta WHERE key=?`, peerViewKey(peerID))
	return err
}

// RemovePeerIndex drops the persisted peer-index marker for peerID. Called
// when a peer is removed from the configuration: the marker is meaningless
// (the peer will re-exchange from scratch if it ever returns) and keeping it
// would force an unnecessary full re-exchange on re-add.
func (ix *Index) RemovePeerIndex(peerID uint64) error {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	if _, err := ix.db.Exec(`DELETE FROM meta WHERE key=?`, peerIndexKey(peerID)); err != nil {
		return err
	}
	// The exchange time describes the view this marker was paired with; a peer
	// that comes back re-exchanges from scratch, so there is nothing to date.
	_, err := ix.db.Exec(`DELETE FROM meta WHERE key=?`, peerViewKey(peerID))
	return err
}

// PruneTombstones hard-deletes tombstone rows whose sequence is at or below
// floorSeq, and VACUUMs the database if at least one row was deleted. A
// peer marker records the highest sequence the peer has acknowledged
// receiving, so a tombstone at or below floorSeq has already been delivered
// to that peer. floorSeq must be the MINIMUM marker across all still-
// configured peers (or 0) so every peer is guaranteed to have it — a
// tombstone at or below that floor cannot be re-propagated to anyone.
// Callers pass 0 when any peer has no marker yet.
func (ix *Index) PruneTombstones(floorSeq int64) (int, error) {
	defer ix.writes.Add(1)
	if floorSeq <= 0 {
		return 0, nil
	}
	ix.mu.Lock()
	defer ix.mu.Unlock()
	res, err := ix.db.Exec(`DELETE FROM files WHERE deleted=1 AND sequence<=?`, floorSeq)
	if err != nil {
		return 0, err
	}
	n, _ := res.RowsAffected()
	if n > 0 {
		// Reclaim the freed pages so the DB file actually shrinks.
		_, _ = ix.db.Exec(`VACUUM`)
	}
	return int(n), nil
}

// SettleState is one in-flight observation: the last stat a scan saw for a
// file whose content is still changing, plus how many consecutive scans saw
// exactly that (size, mtime). A row exists ONLY while a file is unsettled —
// no row means the file is settled (matching its index entry, or never
// seen), which is what makes the table a no-op migration for healthy
// folders.
type SettleState struct {
	Size  int64 // last observed size
	ModS  int64 // last observed mtime, unix seconds
	ModNs int32 // last observed mtime, nanosecond remainder
	Count int   // consecutive scans with exactly this (size, mtime)
	First int64 // unix seconds the current run started
}

// SettleList returns every unsettled file. The table only holds files that
// are currently being written, so this is a handful of rows even in a
// million-file folder.
func (ix *Index) SettleList() (map[string]SettleState, error) {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	rows, err := ix.db.Query(`SELECT name,obs_size,obs_s,obs_ns,obs_count,first_s FROM settling`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := map[string]SettleState{}
	for rows.Next() {
		var (
			name string
			st   SettleState
		)
		if err := rows.Scan(&name, &st.Size, &st.ModS, &st.ModNs, &st.Count, &st.First); err != nil {
			return nil, err
		}
		out[name] = st
	}
	return out, rows.Err()
}

// SettleReplace atomically replaces the whole settling table with states
// (one transaction: DELETE all, INSERT each). The transaction serialises the
// SQL, not the decision: two passes of one folder (a full walk and a scoped
// pass) may overlap, so callers merge against a fresh read under the scanner's
// per-scanner state lock (scanner.publishSettle) before calling this, and a
// full replace cannot leak rows for files that vanished or settled.
func (ix *Index) SettleReplace(states map[string]SettleState) error {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	tx, err := ix.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }() // no-op after Commit
	if _, err := tx.Exec(`DELETE FROM settling`); err != nil {
		return err
	}
	if len(states) > 0 {
		stmt, err := tx.Prepare(`INSERT INTO settling(name,obs_size,obs_s,obs_ns,obs_count,first_s) VALUES(?,?,?,?,?,?)`)
		if err != nil {
			return err
		}
		defer func() { _ = stmt.Close() }()
		for name, st := range states {
			if _, err := stmt.Exec(name, st.Size, st.ModS, st.ModNs, st.Count, st.First); err != nil {
				return err
			}
		}
	}
	return tx.Commit()
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// MissingState is the deletion gate's per-name state: how many consecutive
// scans have NOT seen the path, and when that run started.
type MissingState struct {
	Count int   // consecutive scans the name was absent
	First int64 // unix seconds the absence was first observed
}

// MissingList returns the names currently suspected deleted (absent on the last
// scan but not yet confirmed). Only paths that just vanished are in here, so it
// stays tiny.
func (ix *Index) MissingList() (map[string]MissingState, error) {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	rows, err := ix.db.Query(`SELECT name,first_s,count FROM missing`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := map[string]MissingState{}
	for rows.Next() {
		var (
			name string
			st   MissingState
		)
		if err := rows.Scan(&name, &st.First, &st.Count); err != nil {
			return nil, err
		}
		out[name] = st
	}
	return out, rows.Err()
}

// MissingReplace atomically replaces the whole missing table: a name that is
// absent from states is no longer suspected deleted (it came back, or the
// deletion was confirmed and propagated).
func (ix *Index) MissingReplace(states map[string]MissingState) error {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	tx, err := ix.db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }() // no-op after Commit
	if _, err := tx.Exec(`DELETE FROM missing`); err != nil {
		return err
	}
	if len(states) > 0 {
		stmt, err := tx.Prepare(`INSERT INTO missing(name,first_s,count) VALUES(?,?,?)`)
		if err != nil {
			return err
		}
		defer func() { _ = stmt.Close() }()
		for name, st := range states {
			if _, err := stmt.Exec(name, st.First, st.Count); err != nil {
				return err
			}
		}
	}
	return tx.Commit()
}
