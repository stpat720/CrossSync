// Package sync implements the per-folder sync engine: version vectors,
// global-model convergence, conflict handling, and versioning.
package sync

import (
	"bytes"
	"fmt"
	"os"
	"path"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"crosssync/internal/events"
	"crosssync/internal/hash"
	"crosssync/internal/ignore"
	"crosssync/internal/index"
	"crosssync/internal/lockorder"
	"crosssync/internal/scanner"
	"crosssync/internal/staging"
	"crosssync/internal/version"
)

// ConflictPolicy determines how concurrent edits are resolved.
type ConflictPolicy int

const (
	// ConflictCopy keeps the loser as name.sync-conflict-<ts>-<device>.ext
	// (and, per research, propagates it to all peers).
	ConflictCopy ConflictPolicy = iota
	// ConflictVersioning relies on the versioning area to preserve the
	// loser instead of creating an in-place conflict copy.
	ConflictVersioning
)

// ParseConflictPolicy maps a config string to a policy.
func ParseConflictPolicy(s string) ConflictPolicy {
	if s == "versioning" {
		return ConflictVersioning
	}
	return ConflictCopy
}

// ConflictSuffix is the marker appended to conflict copies.
const ConflictSuffix = ".sync-conflict"

// EngineStats holds live per-folder transfer statistics (atomic, safe for
// concurrent session goroutines).
type EngineStats struct {
	BytesUp   atomic.Int64 // data served to peers
	BytesDown atomic.Int64 // data received from peers
	FilesDown atomic.Int64 // files completed pulling
	Syncs     atomic.Int64 // completed sessions touching this folder
	LastSync  atomic.Int64 // unix nanos of the last completed session
	// PendingPullCount/Bytes and PendingUpCount/Bytes are the pending totals
	// CACHED for the control plane. Computing them costs two full index scans, and
	// every /api/status poll used to do exactly that — with the UI polling every
	// couple of seconds, and a round holding the engine lock while it applies
	// files, polls could block for minutes (measured: a 90s timeout on a node
	// hashing a 20 GiB corpus). The round and a background refresher update these;
	// the API reads atomics.
	PendingPullCount atomic.Int64
	// pendingPulls/pendingUps cache the NAME lists the counters were computed
	// from, so a UI list can be served without walking the index twice per
	// request (the same stall the cached counters were introduced for).
	pendingPulls     atomic.Pointer[[]string]
	pendingUps       atomic.Pointer[[]string]
	PendingPullBytes atomic.Int64
	PendingUpCount   atomic.Int64
	// PendingDeleteCount is how many local files a peer's tombstone says must
	// go. It is the third direction of outstanding work and it has to be shown:
	// during a mass deletion nothing is being transferred, so both transfer
	// counters sit at zero while the file count falls. Without this number the
	// folder looked simultaneously idle and busy.
	PendingDeleteCount atomic.Int64
	PendingUpBytes     atomic.Int64
	// PendingComputeMs is how long the last round spent in the O(index) part:
	// computing what to pull and which received deletions to apply. It is the
	// number that decides how far this design scales, so it is measured rather
	// than guessed at.
	PendingComputeMs atomic.Int64
	// Index write-latency instrumentation (docs/perf-plan.md Phase 1). The plan
	// targets a commit under 20 ms; the production pair measured 8-11 s, which
	// multiplies every batch, scan and delete. Published in the folder status so
	// the number is chased with data, not intuition.
	IndexWrites atomic.Int64
	IndexAvgUs  atomic.Int64
	IndexMaxUs  atomic.Int64
	// lastPendingRefresh is when RefreshPendingStats last did real work. It is
	// called after every round AND by the background refresher, so a busy drain
	// used to pay a full index walk per round between every couple of applied
	// deletions. Refreshes closer together than half a second are dropped: the
	// counters only have to be current to within the display's own cadence.
	lastPendingRefresh atomic.Int64
	// FilesLocalCopy/BytesLocalCopy count the pulls that were satisfied from a
	// byte-identical local copy instead of the network (see localCopyDonor):
	// the bytes are the transfer that did not have to happen. A rename whose
	// halves reached this device in an order PlanMoves could not pair shows up
	// here, with BytesDown unchanged.
	FilesLocalCopy atomic.Int64
	// BlocksReused/BytesReused count the pull blocks satisfied from a local
	// file instead of the wire (see block_reuse.go): network that did not
	// have to happen.
	BlocksReused   atomic.Int64
	BytesReused    atomic.Int64
	BytesLocalCopy atomic.Int64
	// Pull-stage totals (nanoseconds) and the number of COMMITTED pulls they
	// cover. They attribute the per-file cost — measured live at ~9-10 s fixed
	// plus size / ~8.6 MB/s per stream — to wait-for-first-block, transfer,
	// fsync and commit, so the next tuning decision is evidence. Written once
	// per file from the pull path (PullStageTiming), read by /metrics from its
	// cached body, never on a request path.
	PullWaitFirstNs atomic.Int64
	PullTransferNs  atomic.Int64
	PullFsyncNs     atomic.Int64
	PullCommitNs    atomic.Int64
	PullFiles       atomic.Int64
	// PullBatchNs/PullBatches are the wall time of whole pull batches (one per
	// folder per round that had anything to pull) and how many were run: the
	// denominator for "what fraction of the round is per-file cost".
	PullBatchNs atomic.Int64
	PullBatches atomic.Int64
	// PullIndexNs/PullIndexWrites/PullIndexEntries are the BATCHED index writes
	// of the pull path: the wall time of each transaction, how many there were
	// and how many entries they carried. Entries/writes is the batching factor
	// (it was 1 before), and PullIndexNs/writes is what one commit costs — the
	// per-file part of a pull's fixed cost this batching removes.
	PullIndexNs      atomic.Int64
	PullIndexWrites  atomic.Int64
	PullIndexEntries atomic.Int64
	// PullFsyncs counts the pulls that actually fsynced before their rename, so
	// `pull_fsync: false` (and a bug that silently disabled it) is visible
	// against PullFiles instead of being an invisible trade.
	PullFsyncs atomic.Int64
}

// Engine is the per-folder sync brain. It holds the local index plus the
// known views of every peer and computes the global model.
type Engine struct {
	NodeID     uint64
	ID         string
	Root       string
	Policy     ConflictPolicy
	Versioning *Versioning
	Ix         *index.Index
	Stager     *staging.Stager
	Ignore     *ignore.Matcher
	// Include is the include (whitelist) gate; nil = everything in scope.
	// Set by the node from the folder config so this device only acquires
	// names it has opted into (entries already owned locally stay followed).
	Include *ignore.Matcher
	// Direction is this device's sync direction for the folder:
	// "send-receive" (default/empty), "send-only", or "receive-only". Set
	// by the node from the folder config; it is per-device, like Include.
	Direction string
	// TransfersPaused, when set, reports whether this folder may move data.
	// Checked at the top of a pull phase: the index keeps tracking local changes
	// while transfers are paused, so nothing is missed — the round is simply not
	// run until the operator resumes.
	TransfersPaused func() bool
	// HoldLocal, when set, preserves a local copy that a soft (over-threshold)
	// deletion or an out-of-scope release would unlink: the file is moved into
	// the folder's hold area instead, giving the operator an undo window. nil
	// means "no hold area": deletions unlink as usual.
	HoldLocal func(name string) error
	// PullFsync, when set, reports whether a pulled file must be fsynced before
	// it is renamed into place (per-folder `pull_fsync`, default ON). It is a
	// FUNC and not a bool on purpose: the knob can be changed through
	// PUT /api/folders/{id} on a running daemon, so it is read at commit time,
	// per file, and never cached at folder creation. nil means ON — a missing
	// hook must never silently turn durability off.
	PullFsync func() bool
	Logf      func(format string, args ...any)
	// OnEvent, when set, receives durable events for transparency (conflicts,
	// versioned archives, applied changes, skips). NEVER called under mu: the
	// handler records into the event store, which has its own lock, so calling
	// it under the engine lock makes every engine operation wait on a SQLite
	// write AND closes a lock-order cycle with the event store (engine ->
	// events, events -> engine) that wedges the daemon — a live first index
	// pass deadlocked exactly there. emit queues the event when mu is held and
	// flushes the queue once mu is released: see emit and flushEventQueue.
	// On a node-wired engine OnEvents is set as well and TAKES PRECEDENCE, so a
	// test (or embedder) that wants to intercept delivery must set OnEvents.
	OnEvent func(*events.Event)
	// OnEvents, when set, receives the events emitted while mu was held as ONE
	// slice per flush instead of one call per event, so the handler can write
	// them in a single durable transaction (events.Store.RecordBatch). A commit
	// batch emits one event per applied file; writing each in its own
	// transaction made the commit path pace the whole hash pass at the
	// event-write rate. Same lock rule as OnEvent: never called under mu.
	// When both are set, this one is used and OnEvent is not called.
	OnEvents func([]*events.Event)
	// Stats holds live transfer statistics.
	Stats EngineStats

	// inflight is the stability gate's published set: names whose content is
	// still changing locally, so they must not be pulled over, deleted,
	// moved, or served as uploads. Lock-free reads (NeedPulls runs under
	// mu, serveBlock runs on session goroutines); one writer, scanFolder,
	// which holds the folder's lock.
	inflight atomic.Pointer[map[string]scanner.InFlight]

	// mu is the engine lock: the whole folder's model. Order rule (enforced by
	// lockorder): a goroutine holding it must never take the event store's
	// lock, and a goroutine holding the event store's lock must never take
	// this one. Events are therefore QUEUED while mu is held and delivered by
	// flushEventQueue, the after-unlock hook — see emit.
	mu    lockorder.Mutex
	peers map[uint64]map[string]*index.FileInfo
	// pendEvents holds the events emitted while mu was held, in emission
	// order. pendMu only ever nests INSIDE mu (emit appends under mu) and is
	// never held while calling out, so it never participates in the engine vs
	// event-store cycle. flushEventQueue swaps the queue out under pendMu and
	// delivers it with no engine lock held.
	pendMu     sync.Mutex
	pendEvents []*events.Event

	// basisSnapshot is the last PendingBasis computed with the lock held, so
	// PendingBasisState can answer WITHOUT blocking when a scan or a round owns
	// mu. See PendingBasisState: 21 of 24 goroutines in a live dump were queued
	// on that lock from the status handler.
	basisSnapshot atomic.Pointer[PendingBasis]

	// viewPending marks peers whose stored view is mid-exchange, or whose last
	// full exchange died before its FINAL frame. Such a view is a PREFIX of the
	// peer's index (see BeginPeerViewExchange), so it can still be used to
	// decide what to pull — a prefix only makes us pull less — but it must never
	// be read as "the peer lacks these files", which is what PendingUploads
	// would otherwise report: tens of thousands of phantom uploads.
	viewPending map[uint64]bool
	// viewAt is when each peer view was last completed. A pending counter is
	// only a fact about that moment, and a view with no recent exchange
	// behind it (peer offline, round failing) describes a peer that has
	// moved on -- see PendingBasisState.
	//
	// It outlives the process: EndPeerViewExchange persists each entry beside
	// the peer-index record in this folder's index DB and loadPeerViewExchanges
	// restores them at folder open. Without that, a restart blanked the hint for
	// EVERY folder at once and each read as "no completed index exchange" until
	// its own exchange landed (measured: 50 minutes, in-sync folders included).
	viewAt map[uint64]time.Time
	// peerSent is the last sequence of THIS index we recorded as sent to each
	// peer, in memory. It is the same number SetPeerIndex persists, kept here
	// because PendingBasisState runs on every /api/status poll and must not
	// touch SQL: the call used to read GetPeerIndex under the engine lock, and
	// on Tower that query waited behind the pending rebuild (20 s `/pending`
	// responses) while a sync round waited for the same lock. Loaded once at
	// folder open (index.PeerIndexSeqs) and advanced by NoteIndexSent after a
	// completed session records the marker.
	peerSent map[uint64]int64
	// rounds records, per peer, whether a sync round with that peer is running
	// for this folder right now (and when it started). A live round is the
	// freshness evidence the pending gate needs: while it runs, the peer view
	// describes the peer "as of round start", which is knowable, where a bare
	// 90-second age rule called a healthy mid-drain folder unknown. Measured:
	// a 74-minute sync round made EVERY folder on BOTH nodes report
	// "awaiting sync" (reason "peer view is 1h13m old"), including folders
	// that were idle and perfectly in sync.
	rounds map[uint64]*roundState

	// Round progress, published to /api/status. ATOMICS, not the engine lock:
	// the lock is held for minutes by rebuildPendingLocked, and a status poll
	// that waited for it measured p99 66 s on a 1.06M-file folder. These are
	// written by the pull path (BeginRoundWork/RoundFileDone) and read by every
	// status request, so neither side may block on the other.
	roundActive     atomic.Bool
	roundPeer       atomic.Uint64
	roundStartedAt  atomic.Int64
	roundFilesTotal atomic.Int64
	roundFilesDone  atomic.Int64
	roundBytesTotal atomic.Int64
	roundBytesDone  atomic.Int64

	// pendingCache holds the last computed pending lists together with the
	// (index sequence, view revision) they were computed from. Both counters
	// walk the whole index, and they are recomputed after EVERY round and by
	// the 5s refresher; on an idle folder nothing changed, so the walk was
	// pure waste. The key covers everything that can change the answer, so a
	// stale hit is not possible: any local write bumps the sequence, any peer
	// view change bumps the revision.
	pendingCache struct {
		pulls []string
		ups   []string
		// dels are the pull-list names whose work is a DELETION (our copy must
		// go), not a download. The download counter excludes them and so does
		// the cached name list the UI shows; they still belong in pulls because
		// the session's delete pass consults NeedPulls.
		dels []string
		// pullSet/upSet are the same lists as sets: names arrive and leave one
		// at a time (see ensurePendingLocked), and a set makes that an O(1) edit
		// rather than a rebuild.
		pullSet map[string]struct{}
		upSet   map[string]struct{}
		delSet  map[string]struct{}
		// indexed is the live entry count from the last full build: the size
		// the dirty set is measured against.
		indexed int
		builtAt time.Time
		valid   bool
	}
	// pend is the set of names whose pending classification may have changed.
	pend pendingDirty
	// incrementalPending is the load-bearing switch for the incremental
	// computation: off means every call walks the whole index.
	incrementalPending bool
	viewRev            int64
	// JoinIdentical is a pure function of (index, peer views): it re-walks the
	// WHOLE index (1.06M rows) on every round unless neither has moved since
	// the last scan. Measured live: a round lands every ~70 s and each one paid
	// that walk. joinSeq/joinRev are the inputs of the last scan; joinScans
	// counts real scans (tests).
	joinDone  bool
	joinSeq   int64
	joinRev   int64
	joinScans int64
	inflightRev        int64 // atomic; bumped by SetInFlight

	// keptDirs remembers directory tombstones that could NOT be applied because
	// files the peer did not delete survived inside them (see applyDeletion), so
	// the log says it once per directory instead of every sync round.
	keepMu   sync.Mutex
	keptDirs map[string]bool

	// pendIx names the files that are COMMITTED on disk (renamed into place)
	// but whose index entry has not been written yet: a pull batch writes the
	// entries of every file it committed in one transaction
	// (Node's pullBatch.flushIndex), so for a moment the file exists and the
	// index does not know it. A scan that reaches such a path must read it as
	// in flight rather than as a new local file — with no index entry it looks
	// brand-new, and adopting it would record a fresh locally-bumped vector
	// that supersedes the version we just pulled, sending identical content
	// around the cluster as a local edit. The window is one pull batch (a few
	// milliseconds, or the turn's flush interval); if the process dies inside
	// it the next scan adopts the file exactly as it does for any crash
	// between the rename and the index write.
	pendIxMu sync.Mutex
	pendIx   map[string]struct{}

	// releases holds the local renames that moved content OUT of this
	// device's include gate (see gate_release.go): the paths stay tracked
	// until every peer that owned the old path has confirmed the move, so no
	// deletion of an old name can ever reach a peer that still needs it.
	releases       []pendingRelease
	releasesLoaded bool

	// reuseByKey maps a content key to the local names that hold it, so a
	// pull can be satisfied from a byte-identical local copy instead of the
	// network (see localCopyDonor). Rebuilt lazily and dropped once per sync
	// round (ResetLocalReuse); a stale entry is harmless because every
	// candidate is re-checked against the index and re-verified block by
	// block against its hash before a byte is reused.
	reuseMu    sync.Mutex
	reuseByKey map[string][]string
	// donors is the per-block reuse map (block hash -> local location), built
	// once per round on first use; see block_reuse.go.
	donors *donorState
}

// New creates an Engine for one folder.
func New(nodeID uint64, folderID, root string, policy ConflictPolicy, v *Versioning, ix *index.Index, st *staging.Stager, ig *ignore.Matcher, logf func(format string, args ...any)) *Engine {
	if logf == nil {
		logf = func(string, ...any) {}
	}
	e := &Engine{
		NodeID:             nodeID,
		ID:                 folderID,
		Root:               root,
		Policy:             policy,
		Versioning:         v,
		Ix:                 ix,
		Stager:             st,
		Ignore:             ig,
		Logf:               logf,
		peers:              map[uint64]map[string]*index.FileInfo{},
		viewPending:        map[uint64]bool{},
		viewAt:             map[uint64]time.Time{},
		rounds:             map[uint64]*roundState{},
		donors:             &donorState{},
		incrementalPending: true,
	}
	// Every index write passes through Put/PutBatch/Delete/SeedBulk, so the
	// hook is a complete record of which names changed locally.
	if ix != nil {
		ix.SetWriteHook(e.markPendingDirty)
		e.loadPeerViewExchanges()
	}
	// Name the engine lock for the ordering detector and give it the
	// after-unlock hook that delivers the events queued under it. The node
	// pairs the guard with the event store's (see Node.wireLockOrder).
	e.mu.Init("engine lock", e.flushEventQueue)
	return e
}

// LockGuard exposes the engine lock's ordering guard so the node can declare
// it and the event store's mutually exclusive (lockorder.Pair) and enable
// checking on them.
func (e *Engine) LockGuard() *lockorder.Guard { return e.mu.Guard() }

// Locked reports whether the engine lock is held by any goroutine. It is the
// question a producer asks to decide whether a callback must be deferred, not
// a per-goroutine lock-order check.
func (e *Engine) Locked() bool { return e.mu.Locked() }

// SetInFlight publishes the stability gate's in-flight set. The node calls
// it after every successful scan (including with an empty list, so a file
// that just settled stops being gated immediately). Readers never take the
// engine lock, so this is safe against NeedPulls/serveBlock.
func (e *Engine) SetInFlight(list []scanner.InFlight) {
	m := make(map[string]scanner.InFlight, len(list))
	for _, f := range list {
		m[f.Name] = f
	}
	prev := e.inflight.Load()
	e.inflight.Store(&m)
	// The pending answers skip in-flight names, so a change here changes them
	// even when the index and the peer views are untouched. Only the names
	// that entered or left the gate can have changed.
	if prev != nil {
		for name := range *prev {
			if _, still := m[name]; !still {
				e.markPendingDirty(name)
			}
		}
	}
	for name := range m {
		if prev == nil {
			e.markPendingDirty(name)
			continue
		}
		if _, was := (*prev)[name]; !was {
			e.markPendingDirty(name)
		}
	}
	atomic.AddInt64(&e.inflightRev, 1)
}

// InFlight reports whether name is currently held back by the stability
// gate: its local content is still being written, so applying a remote
// version over it, deleting it, moving it, or serving it would be wrong.
func (e *Engine) InFlight(name string) bool {
	m := e.inflight.Load()
	if m == nil {
		return false
	}
	_, ok := (*m)[name]
	return ok
}

// markPendingIndex publishes name as committed-on-disk-but-not-yet-indexed (see
// pendIx). Called by the pull path the instant the rename lands.
func (e *Engine) markPendingIndex(name string) {
	e.pendIxMu.Lock()
	if e.pendIx == nil {
		e.pendIx = map[string]struct{}{}
	}
	e.pendIx[name] = struct{}{}
	e.pendIxMu.Unlock()
}

// ClearPendingIndex drops the mark once the entry is in the index (or once the
// write has been attempted and failed, so a broken index never wedges a path out
// of every future scan: the file is then adopted by the next pass exactly as a
// crash between the rename and the index write would leave it).
func (e *Engine) ClearPendingIndex(name string) {
	e.pendIxMu.Lock()
	delete(e.pendIx, name)
	e.pendIxMu.Unlock()
}

// PullFsyncOn reports whether this folder's pulls fsync before the rename.
// Absent hook means ON: durability is never disabled by omission.
func (e *Engine) PullFsyncOn() bool {
	if e.PullFsync == nil {
		return true
	}
	return e.PullFsync()
}

// PendingIndex reports whether name's file is committed on disk but its index
// entry is still to come. Scans consult it: such a path is not a local change.
func (e *Engine) PendingIndex(name string) bool {
	e.pendIxMu.Lock()
	_, ok := e.pendIx[name]
	e.pendIxMu.Unlock()
	return ok
}

// InFlightStats returns how many files are held back and how many bytes they
// account for (the control plane's "held back while copying" figures).
func (e *Engine) InFlightStats() (files int, bytes int64) {
	m := e.inflight.Load()
	if m == nil {
		return 0, 0
	}
	for _, f := range *m {
		files++
		bytes += f.Size
	}
	return files, bytes
}

// ApplyLocalChange applies one scanner change: bumps the version vector
// with our device counter and updates the index. Deletions become
// tombstones (kept in the index so they propagate). Skipped changes are
// reported to the log and never indexed.
func (e *Engine) ApplyLocalChange(kind scanner.ChangeKind, fi *index.FileInfo) (*index.FileInfo, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	// receive-only never indexes local files. This also covers the
	// corrupt-index rebuild path (rebuildFromFS), which calls this directly
	// rather than ApplyLocalChanges: returning nil lets the rebuild finish
	// with an empty index, which is correct for receive-only.
	if e.Direction == "receive-only" {
		return nil, nil
	}

	// A path whose file is committed on disk but whose index entry is still
	// being batched is NOT a local change: it is the file we just pulled (see
	// pendIx). Skipping it here leaves the entry the pull path writes to stand;
	// the next pass sees the file indexed and does nothing.
	if kind != scanner.Deleted && e.PendingIndex(fi.Name) {
		return nil, nil
	}

	if kind == scanner.Skipped {
		e.Logf("skip %s: ignored by rule", fi.Name)
		rule := ""
		if _, r := e.Ignore.Match(fi.Name, false); r != nil {
			rule = r.Raw
		}
		e.emit(events.CatSkipped, events.SevInfo, fi.Name, "ignored by rule", rule, 0)
		return nil, nil
	}
	if kind == scanner.Touched {
		// Verified scan found the content byte-identical: adopt the new stat so
		// the fast path stops re-hashing it, keep the version and blocks (no
		// re-transfer) and emit nothing.
		cur, ok, err := e.Ix.Get(fi.Name)
		if err != nil || !ok {
			return nil, err
		}
		cur.Size = fi.Size
		cur.ModifiedS = fi.ModifiedS
		cur.ModifiedNs = fi.ModifiedNs
		cur.Mode = fi.Mode
		if err := e.Ix.Put(cur); err != nil {
			return nil, err
		}
		return nil, nil
	}

	name := fi.Name
	cur, ok, err := e.Ix.Get(name)
	if err != nil {
		return nil, err
	}
	var newVer version.Vector
	if ok {
		newVer = cur.Version.Bump(e.NodeID)
	} else {
		newVer = version.New().Bump(e.NodeID)
	}

	var out *index.FileInfo
	switch kind {
	case scanner.Deleted:
		t := fi.Type
		if ok {
			t = cur.Type
		}
		out = &index.FileInfo{Name: name, Type: t, Deleted: true, Version: newVer}
	case scanner.Added, scanner.Modified:
		out = fi.Clone()
		out.Version = newVer
	default:
		return nil, fmt.Errorf("unhandled change kind %d", kind)
	}
	if err := e.Ix.Put(out); err != nil {
		return nil, err
	}
	reason := "local add"
	switch kind {
	case scanner.Deleted:
		reason = "local delete"
	case scanner.Modified:
		reason = "local modify"
	}
	e.emit(events.CatApplied, events.SevInfo, name, reason, "", 0)
	return out, nil
}

// ApplyLocalRename records a filesystem rename detected by the scanner:
// the content at From (removed from disk) now lives at to.Name (added on
// disk) and is byte-identical, so the index is updated without a
// delete+add pair — From is tombstoned (peers learn the old path is gone)
// and To is adopted live with a bumped vector. The file is already at To
// on disk, so nothing is transferred or re-hashed, and peers that already
// hold the content apply it as a move rather than re-downloading it.
//
// The plan is re-verified under the lock; if the source changed or the
// target appeared meanwhile, an error is returned and the caller falls
// back to the normal delete+add path.
func (e *Engine) ApplyLocalRename(from string, to *index.FileInfo) (*index.FileInfo, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	// Same receive-only gate as ApplyLocalChange: a rename is a local file
	// becoming indexed, and rebuildFromFS reaches this method directly, so
	// the batch gate alone would not stop it.
	if e.Direction == "receive-only" {
		return nil, nil
	}

	if from == to.Name {
		return nil, fmt.Errorf("rename: source and target are the same path")
	}
	old, ok, err := e.Ix.Get(from)
	if err != nil {
		return nil, err
	}
	if !ok || old.Deleted {
		return nil, fmt.Errorf("rename %s -> %s: source no longer live", from, to.Name)
	}
	if !sameContent(old, to) {
		return nil, fmt.Errorf("rename %s -> %s: content differs", from, to.Name)
	}
	if _, exists, err := e.Ix.Get(to.Name); err != nil {
		return nil, err
	} else if exists {
		return nil, fmt.Errorf("rename %s -> %s: target already indexed", from, to.Name)
	}

	// One bumped vector drives both halves, so the pair is coherent to
	// peers: From's tombstone and To's live entry carry the same version.
	ver := old.Version.Bump(e.NodeID)
	tomb := &index.FileInfo{Name: from, Type: old.Type, Deleted: true, Version: ver}
	if err := e.Ix.Put(tomb); err != nil {
		return nil, err
	}
	out := to.Clone()
	out.Version = ver
	// The renamed entry is new at its target path: it must get a fresh
	// sequence (a stale one could fall below a peer's acknowledged max and
	// be missed by a delta index exchange).
	out.Sequence = 0
	if err := e.Ix.Put(out); err != nil {
		return nil, err
	}
	e.emit(events.CatApplied, events.SevInfo, to.Name, "local rename", from, 0)
	return out, nil
}

// planChange verifies a non-rename change against the current index and
// builds the FileInfo to write, without writing. ok=false means the change
// cannot be applied as planned (I/O error, or an unhandled kind); the caller
// falls back to the per-change path, which surfaces the underlying error.
// It mirrors the verification in ApplyLocalChange and must stay in sync.
func (e *Engine) planChange(kind scanner.ChangeKind, fi *index.FileInfo) (*index.FileInfo, bool) {
	name := fi.Name
	cur, ok, err := e.Ix.Get(name)
	if err != nil {
		return nil, false
	}
	var newVer version.Vector
	if ok {
		newVer = cur.Version.Bump(e.NodeID)
	} else {
		newVer = version.New().Bump(e.NodeID)
	}
	var out *index.FileInfo
	switch kind {
	case scanner.Deleted:
		t := fi.Type
		if ok {
			t = cur.Type
		}
		out = &index.FileInfo{Name: name, Type: t, Deleted: true, Version: newVer}
	case scanner.Added, scanner.Modified:
		// Shallow copy: Block slices are immutable once hashed, so sharing
		// them avoids duplicating every file's hashes across the batch.
		cp := *fi
		cp.Version = newVer
		out = &cp
	default:
		return nil, false
	}
	return out, true
}

// planRename verifies a rename (source live and byte-identical, target
// absent) and builds the tombstone + live writes, without writing. It
// mirrors the verification in ApplyLocalRename and must stay in sync.
func (e *Engine) planRename(from string, to *index.FileInfo) ([]*index.FileInfo, bool) {
	if from == to.Name {
		return nil, false
	}
	old, ok, err := e.Ix.Get(from)
	if err != nil {
		return nil, false
	}
	if !ok || old.Deleted {
		return nil, false
	}
	if !sameContent(old, to) {
		return nil, false
	}
	if _, exists, err := e.Ix.Get(to.Name); err != nil {
		return nil, false
	} else if exists {
		return nil, false
	}
	ver := old.Version.Bump(e.NodeID)
	tomb := &index.FileInfo{Name: from, Type: old.Type, Deleted: true, Version: ver}
	// Shallow copy: Block slices are immutable once hashed, so sharing them
	// avoids duplicating every moved file's hashes across the batch.
	out := *to
	out.Version = ver
	// The renamed entry is new at its target path: it must get a fresh
	// sequence (a stale one could fall below a peer's acknowledged max and
	// be missed by a delta index exchange).
	out.Sequence = 0
	return []*index.FileInfo{tomb, &out}, true
}

// maxPerFileEvents caps per-file "local rename" events from one apply
// batch; above it a single summary event is emitted instead (mirrors
// node.emitMoves for remote moves).
const maxPerFileEvents = 50

// batchChunk bounds each index PutBatch transaction inside ApplyLocalChanges
// (a var so tests can exercise chunking cheaply).
var batchChunk = 5000

// ApplyLocalChanges applies a batch of scanner changes under one lock hold
// and one index transaction (a single WAL fsync instead of one per file —
// the difference that matters when a folder rename touches thousands of
// entries). Each change is verified exactly as the single-change methods do;
// a change that fails verification (source changed, target appeared, I/O
// error) is NOT applied and is returned in failed so the caller can fall
// back to the per-change path. Applied changes emit the same durable events
// as their single-change counterparts. Returns the number of changes applied
// (skipped included) and the rejected changes.
func (e *Engine) ApplyLocalChanges(changes []scanner.Change) (applied int, failed []scanner.Change, err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	// receive-only never records local changes (no index entries, no
	// tombstones), so it never propagates them either. The caller treats
	// failed==nil as "nothing to report"; the files stay on disk untouched.
	if e.Direction == "receive-only" {
		return 0, nil, nil
	}
	if len(changes) == 0 {
		return 0, nil, nil
	}
	type planned struct {
		writes []*index.FileInfo
		change scanner.Change
		reason string
	}
	var (
		plans []planned
		all   []*index.FileInfo
	)
	for _, c := range changes {
		// Same rule as ApplyLocalChange: a file the pull path has committed but
		// not yet indexed is not a local add (see pendIx). Deletions are exempt:
		// a tombstone for the same path cannot be in flight at the same time.
		if c.Kind != scanner.Deleted && e.PendingIndex(c.Info.Name) {
			continue
		}
		if c.Kind == scanner.Skipped {
			e.Logf("skip %s: ignored by rule", c.Info.Name)
			// Prefer the rule the scanner recorded (the include gate reports
			// "include", which the ignore matcher alone cannot derive).
			rule := c.Rule
			if rule == "" {
				if _, r := e.Ignore.Match(c.Info.Name, false); r != nil {
					rule = r.Raw
				}
			}
			e.emit(events.CatSkipped, events.SevInfo, c.Info.Name, "ignored by rule", rule, 0)
			applied++
			continue
		}
		if c.Kind == scanner.Touched {
			// Verified scan, content identical: adopt the stat, keep the
			// version/blocks, and do NOT count it as an applied change (nothing
			// changed and nothing will be sent to peers).
			cur, ok, err := e.Ix.Get(c.Info.Name)
			if err != nil {
				return applied, failed, err
			}
			if !ok {
				continue
			}
			cur.Size = c.Info.Size
			cur.ModifiedS = c.Info.ModifiedS
			cur.ModifiedNs = c.Info.ModifiedNs
			cur.Mode = c.Info.Mode
			if err := e.Ix.Put(cur); err != nil {
				return applied, failed, err
			}
			continue
		}
		p := planned{change: c}
		if c.Kind == scanner.Renamed {
			writes, ok := e.planRename(c.From, c.Info)
			if !ok {
				failed = append(failed, c)
				continue
			}
			p.writes = writes
			p.reason = "local rename"
		} else {
			out, ok := e.planChange(c.Kind, c.Info)
			if !ok {
				failed = append(failed, c)
				continue
			}
			p.writes = []*index.FileInfo{out}
			switch c.Kind {
			case scanner.Deleted:
				p.reason = "local delete"
			case scanner.Modified:
				p.reason = "local modify"
			default:
				p.reason = "local add"
			}
		}
		plans = append(plans, p)
		all = append(all, p.writes...)
		applied++
	}
	// Commit the planned writes in bounded transactions. A chunk keeps WAL
	// growth and per-transaction memory in check for very large renames; a
	// hard DB error mid-way leaves a partial apply that the next scan
	// reconciles (verification failures are handled before any commit).
	for i := 0; i < len(all); i += batchChunk {
		end := i + batchChunk
		if end > len(all) {
			end = len(all)
		}
		if err := e.Ix.PutBatch(all[i:end]); err != nil {
			return 0, nil, err
		}
	}
	// A rename that moved content OUT of this device's include gate cannot be
	// followed here: the destination is out of scope, so this device will not
	// keep tracking it. The move is still advertised to peers (old path
	// tombstoned, new path live) so they can apply it as a move, and the
	// paths stay tracked until every peer that owned the old one has
	// confirmed (ConfirmReleases) — no deletion may be broadcast before that.
	gateRenames := 0
	for _, p := range plans {
		if p.change.Kind != scanner.Renamed || !p.change.OutOfGate {
			continue
		}
		e.recordReleaseLocked(p.change.From, p.change.Info.Name, p.change.Info.Size, p.change.Info.BlockHashes())
		gateRenames++
	}
	if gateRenames > 0 {
		if err := e.saveReleasesLocked(); err != nil {
			return 0, nil, err
		}
	}
	// Emit one durable event per applied change, exactly as the single-change
	// path does: an operator must be able to see, filter and search EVERY file
	// this batch applied. What changed is not the history, it is the WRITE —
	// the events emitted under the engine lock are queued and delivered by
	// flushEventQueue as ONE slice, so the node records them in a single
	// transaction (events.Store.RecordBatch) instead of one per file. A
	// per-item durable write in the commit path is what paced the live first
	// pass at 0.5 files/s / 9.0 MB/s with all 8 hash workers parked on it.
	//
	// A large local rename (a folder move) is the one exception, unchanged from
	// before: above maxPerFileEvents it collapses to a single summary so a
	// 10k-file move does not write 10k rows.
	renamed := 0
	for _, p := range plans {
		if p.change.Kind == scanner.Renamed {
			renamed++
		}
	}
	if renamed > maxPerFileEvents {
		e.emit(events.CatApplied, events.SevInfo, "",
			fmt.Sprintf("moved %d file(s) locally (same-content rename, no transfer)", renamed), "", 0)
	} else {
		for _, p := range plans {
			linked := ""
			if p.change.Kind == scanner.Renamed {
				linked = p.change.From
			}
			e.emit(events.CatApplied, events.SevInfo, p.change.Info.Name, p.reason, linked, 0)
		}
	}
	return applied, failed, nil
}

// SetPeerIndex records a peer's view of the folder. If update is false the
// view is replaced wholesale; otherwise only the named entries change.
// PeerCount returns how many entries the engine currently holds in its view
// of peerID for this folder. Exposed for tests verifying index exchange.
func (e *Engine) PeerCount(peerID uint64) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.peers[peerID])
}

// SetPeerIndex replaces (update=false) or merges (update=true) the engine's
// in-memory view of a peer's index for one folder.
func (e *Engine) SetPeerIndex(peerID uint64, files []*index.FileInfo, update bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.viewRev++
	view, ok := e.peers[peerID]
	if !ok {
		view = map[string]*index.FileInfo{}
		e.peers[peerID] = view
		// A view that did not exist changes the answer for every local name
		// the peer does not hold - and those are exactly the names that are
		// not in files, so they cannot be marked individually.
		e.markPendingAll()
	}
	dirty := make([]string, 0, len(files))
	if !update {
		seen := make(map[string]bool, len(files))
		for _, f := range files {
			seen[f.Name] = true
		}
		for name := range view {
			if !seen[name] {
				dirty = append(dirty, name) // the peer stopped having it
				delete(view, name)
			}
		}
	}
	for _, f := range files {
		dirty = append(dirty, f.Name)
		view[f.Name] = f.Clone()
	}
	// A replaced view changes the answer for every name it touched, so the
	// incremental path must reconsider all of them and nothing else.
	e.markPendingNames(dirty...)
}

// CleanupPeerIndex drops the engine's in-memory view of a peer's index for
// this folder. Called when a peer is removed from the configuration so the
// view cannot leak (one full-folder view per removed peer, forever). The peer
// is also forgotten by any pending out-of-gate release: a device that is no
// longer configured must never block a release forever.
func (e *Engine) CleanupPeerIndex(peerID uint64) {
	e.mu.Lock()
	delete(e.peers, peerID)
	// The remembered exchange time describes the view that has just been
	// dropped: keeping it would let a removed peer keep dating this folder's
	// pending row, and a re-added peer inherit a claim about a view we no longer
	// hold.
	// A peer whose view is gone is also gone from the sent map: a re-added peer
	// must not inherit a claim about an index it was told before.
	delete(e.peerSent, peerID)
	delete(e.viewAt, peerID)
	delete(e.viewPending, peerID)
	// Same reasoning as a view going mid-exchange: removing a peer from
	// the authoritative set can change names that were never in its view.
	e.markPendingAll()
	e.dropPeerFromReleasesLocked(peerID)
	ix := e.Ix
	e.mu.Unlock()
	if ix != nil {
		if err := ix.RemovePeerViewExchange(peerID); err != nil {
			e.Logf("folder %s: forget the peer view exchange time: %v", e.ID, err)
		}
	}
}

// SetPeerIndexAppend merges files into the peer's view without deleting
// entries absent from files: used by chunked index exchanges, where only
// the final frame of a full send sweeps stale entries (a full send's final
// frame carries the folder's complete entry set, and an append-only delta
// never deletes).
func (e *Engine) SetPeerIndexAppend(peerID uint64, files []*index.FileInfo) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.viewRev++
	view, ok := e.peers[peerID]
	if !ok {
		view = map[string]*index.FileInfo{}
		e.peers[peerID] = view
		e.markPendingAll()
	}
	for _, f := range files {
		e.markPendingDirty(f.Name)
		view[f.Name] = f.Clone()
	}
}

// GlobalFor returns the winning version of name across the local index and
// all peer views, plus whether the winner is our local entry.
func (e *Engine) GlobalFor(name string) (*index.FileInfo, bool, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.globalForLocked(name)
}

func (e *Engine) globalForLocked(name string) (*index.FileInfo, bool, error) {
	local, ok, err := e.Ix.Get(name)
	if err != nil {
		return nil, false, err
	}
	best, bestLocal := e.globalFrom(local, ok, name)
	return best, bestLocal, nil
}

// globalFrom combines a (possibly nil) local entry with the peer views for
// name and returns the winning version. It is the same selection logic as
// globalForLocked but accepts a preloaded local entry, so bulk paths can
// load the whole local index once instead of issuing one query per name.
func (e *Engine) globalFrom(local *index.FileInfo, ok bool, name string) (*index.FileInfo, bool) {
	var best *index.FileInfo
	bestLocal := false
	if ok {
		best, bestLocal = local, true
	}
	for _, view := range e.peers {
		p, pok := view[name]
		if !pok {
			continue
		}
		if best == nil {
			best, bestLocal = p, false
			continue
		}
		switch p.Version.Compare(best.Version) {
		case 0:
			// Equal vectors. A tombstone and a live entry cannot really claim
			// the same version, but when they do (a peer that has not applied a
			// deletion yet, a hand-written index) the choice must not depend on
			// map iteration order: the two nodes have to reach the same answer,
			// and so must two runs on the same node. Deletion wins, because a
			// resurrected file is the worse failure.
			if p.Deleted != best.Deleted {
				if p.Deleted {
					best, bestLocal = p, false
				}
			} else if p.Size != best.Size && p.Size > best.Size {
				// Same vector, different content: contradictory, but the choice
				// still has to be the same on every node and every run.
				best, bestLocal = p, false
			}
		case 1:
			best, bestLocal = p, false
		case 2:
			// Concurrent versions (a real conflict): the file with the newer
			// modification time is the default winner — the most recent edit
			// wins, and the older one is preserved as a conflict copy / an
			// archived version on the losing side. Ties fall back to the
			// deterministic tie-breaker so every peer still converges to the
			// same choice.
			if newerOrGreater(p, best) {
				best, bestLocal = p, false
			}
		}
	}
	if best == nil {
		return nil, false
	}
	return best, bestLocal
}

// NeedPulls returns the names this device must fetch or apply to converge
// to the global model (files, deletions, and conflicts).
func (e *Engine) NeedPulls() ([]string, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.ensurePendingLocked(); err != nil {
		return nil, err
	}
	return cloneNames(e.pendingCache.pulls), nil
}

// cloneNames keeps the cache independent of the slice handed to the caller: a
// caller that sorts or edits its list must not be able to poison it.
func cloneNames(in []string) []string {
	out := make([]string, len(in))
	copy(out, in)
	return out
}

// JoinIdentical folds the version vectors of byte-identical copies into ONE
// dominating vector, so that identical content is a single value rather than
// two concurrent branches.
//
// This is the standard join of a version-vector CRDT, and it is what makes
// "seed two devices with the same corpus, then edit on one of them" an ordinary
// fast-forward. Two devices that each independently ADD the same file (same
// bytes, same mtime, generated from the same spec) hold CONCURRENT vectors by
// construction: {A:1} and {B:1}. Nothing is wrong with that per se — the
// content is equal, so no conflict copy is made — but the concurrency never
// terminates. A later edit on A bumps A's branch ({A:1} -> {A:2}) while B's
// {B:1} is still concurrent with it, so PlanOverwrite classifies a one-sided
// edit as a concurrent edit with different content and manufactures a conflict
// copy on B. Measured on the deployed pair: a 500-file identical seed plus a
// 20-file rewrite on one side produced 20 conflict copies on the other, 15 of
// them for files only the first device had ever touched.
//
// Merging here is safe precisely because it is limited to entries whose BLOCK
// HASHES prove the same content (see identicalContent: matching type, size and
// block list — an entry with no block list has no evidence either way and is
// never joined): the value being merged is the same value, so no edit can be
// hidden. The merged vector (element-wise max, Vector.Merge) dominates both
// inputs, so every later edit — which bumps its own device's counter above the
// merged one — is a strict descendant, never a second branch. A genuine
// concurrent edit is untouched: its content differs, the content check fails,
// and the pair keeps its concurrent vectors and takes the conflict path.
//
// Each device computes the merge from its own local entry plus its peer views,
// so the result is symmetric and needs no extra protocol message: both sides
// land on exactly the same vector whether or not the other side managed to join
// in the same round. It also repairs an index that already carries the
// concurrent-but-identical vectors (any state written by an older build): the
// next round's join converges it without touching a byte of content. When only
// one side has joined, the other sees its vector DOMINATED and identical, and
// NeedPulls skips it (no re-download) — this method then adopts the merged
// vector, which is again pure bookkeeping.
//
// It never writes content, never emits an event (a converged pair adds zero
// events), and never touches a name any peer has tombstoned (deletion has its
// own rules, and bookkeeping must not be able to influence them), a file whose
// scan is still in flight, or an entry whose on-disk stat no longer matches the
// index.
func (e *Engine) JoinIdentical() (int, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(e.peers) == 0 {
		return 0, nil
	}
	// Same inputs as the last scan -> same answer (0). Skipping is not a
	// heuristic: neither our index nor any peer view has moved since, and the
	// join only rewrites vectors of entries that are byte-identical to a view
	// entry, so a rescan would find nothing new.
	if e.joinDone && e.joinSeq == e.Ix.MaxSeq() && e.joinRev == e.viewRev {
		return 0, nil
	}
	e.joinScans++

	// ONE streaming pass: the decision is made INSIDE the callback and only the
	// entries that will be rewritten are kept. The old shape collected every
	// live entry into a candidates slice first (1.06M FileInfos with their
	// block hashes — another peer-view-sized heap on the Assets folder). With
	// the peer view already in memory the live heap doubled, Go could not get
	// under its soft limit and the planner spent minutes in GC: measured on
	// Tower 2026-12-22 — RSS pinned at the 6 GiB soft limit, /api/status
	// unresponsive ~2 min, and the round's session stalled and aborted, so
	// JoinIdentical never finished. Statting inside the callback is the same
	// work as before (it only happens for a MATCHED entry) and runs no index
	// query — the single-connection rule the old collect-first note was about.
	var joined []*index.FileInfo
	if err := e.Ix.ListAll(func(local *index.FileInfo) error {
		if local.Deleted || local.Invalid || e.InFlight(local.Name) {
			return nil
		}
		merged := local.Version.Clone()
		matched, blocked := false, false
		for _, view := range e.peers {
			p, ok := view[local.Name]
			if !ok {
				continue
			}
			if p.Deleted || p.Invalid {
				// A peer disagrees about whether this path exists at all. That
				// is a deletion question with its own rules — the global model,
				// the guard's subtree weighting, applyDeletion, the two halves
				// of a rename — and a bookkeeping rewrite of vectors must never
				// be able to influence any of them. Fall back to leaving the
				// name exactly as it is: the deletion path decides, and a join
				// still happens later once every peer agrees the path is live.
				blocked = true
				break
			}
			if !identicalContent(local, p) {
				continue
			}
			matched = true
			merged = merged.Merge(p.Version)
		}
		if blocked || !matched || merged.Compare(local.Version) == 0 {
			return nil
		}
		// A FILE entry is only trusted while it still describes the bytes on
		// disk. If the scanner has not caught up, the change belongs to the
		// normal path (it will bump the vector itself), and joining now would
		// claim the peer's history for content we may not have.
		if local.Type != index.TypeDirectory {
			st, err := os.Stat(e.abs(local.Name))
			if err != nil || st.IsDir() || st.Size() != local.Size ||
				st.ModTime().Unix() != local.ModifiedS ||
				int32(st.ModTime().Nanosecond()) != local.ModifiedNs {
				return nil
			}
		}
		out := local.Clone()
		out.Version = merged
		// A fresh sequence number puts the joined entry in the next DELTA index
		// exchange (deltas are sequence-based), so peers learn the merged vector
		// in the same round instead of waiting for a full index send.
		out.Sequence = 0
		joined = append(joined, out)
		return nil
	}); err != nil {
		return 0, err
	}
	if len(joined) == 0 {
		e.joinDone, e.joinSeq, e.joinRev = true, e.Ix.MaxSeq(), e.viewRev
		return 0, nil
	}
	if err := e.Ix.PutBatch(joined); err != nil {
		return 0, err
	}
	// PutBatch moved the sequences: record the state AFTER the rewrite, so the
	// next round's unchanged check sees the post-join index.
	e.joinDone, e.joinSeq, e.joinRev = true, e.Ix.MaxSeq(), e.viewRev
	return len(joined), nil
}

// pendingRefreshFloor is the minimum gap between real recomputations of the
// cached pending counters (see Stats.lastPendingRefresh).
const pendingRefreshFloor = 500 * time.Millisecond

// sizesFor sums the sizes of the named entries with ONE batched index read.
// The obvious per-name Ix.Get loop cost one SQL round trip per pending file:
// with 12k pending that is 12k queries, and this runs after EVERY sync round as
// well as every five seconds. Measured effect of the old shape: a bulk delete
// applied 2-4 files, the round ended, the refresh walked every pending name, so
// the drain ran in bursts with 2-4s gaps and a 14k backlog crawled at 2.4
// files/s while the counters showed work that was not progressing.
func (e *Engine) sizesFor(names []string) int64 {
	if len(names) == 0 {
		return 0
	}
	fis, err := e.Ix.GetMany(names)
	if err != nil {
		return 0
	}
	var total int64
	for _, fi := range fis {
		if fi != nil {
			total += fi.Size
		}
	}
	return total
}

// RefreshPendingStats publishes the cached pending counters. It is called by the
// node's background refresher (a few seconds apart) and after a manual sync,
// never on an HTTP request path.
//
// It must never become a contender for the engine lock:
//   - TryLock: if a scan or a round holds the lock, this tick is skipped. The
//     counters are display data; a status refresh must never delay a sync.
//   - no work while a round is in flight: the round computes what it needs
//     (NeedPulls) when it plans, and a rebuild here would hold the very lock it
//     needs. Measured live on Tower (1.06M files): the 5 s refresher rebuilt the
//     pending lists from the whole index on every tick, the round's plan never
//     got the lock, the peer's stall watchdog closed the connection ("broken
//     pipe"), and — because the sent marker only advances at the end — every
//     retry re-sent the entire 2.1M-entry index. That loop never converged.
//   - a full rebuild only when the cache is invalid (startup, a failed round
//     that never planned, a large dirty set), and it is ONE index pass now
//     (rebuildPendingLocked), not three.
// PendingRefreshedAt reports when the pending lists were last (re)built, unix
// nanoseconds (0 = never). The node's 5 s refresher stamps it; a paused folder
// is skipped there, so its stamp does not move.
func (e *Engine) PendingRefreshedAt() int64 { return e.Stats.lastPendingRefresh.Load() }

// RefreshPendingStats recomputes the cached pending counters. Cheap when the
// dirty set is small (a few index lookups); a full ListAll when the cache is
// invalid — e.g. right after a restart.
func (e *Engine) RefreshPendingStats() {
	if last := e.Stats.lastPendingRefresh.Load(); last != 0 &&
		time.Since(time.Unix(0, last)) < pendingRefreshFloor {
		return
	}
	if !e.mu.TryLock() {
		return
	}
	defer e.mu.Unlock()
	if e.roundBusyAnyLocked() {
		return
	}
	e.Stats.lastPendingRefresh.Store(time.Now().UnixNano())
	// Bring the lists up to date: the incremental path applies the names written
	// since the last computation (a couple of index lookups) and only walks the
	// whole index when the cache is invalid or the dirty set is large.
	if err := e.ensurePendingLocked(); err != nil {
		return
	}
	// The pull list carries the paths that are only waiting to be DELETED (the
	// session's delete pass consults it). Those are not work to download, and
	// counting them made the same file appear as pending in both directions at
	// once — the shape the operator saw as "Pending 29729/29894" on a folder
	// that was being emptied. The deletion classification comes from the same
	// pass that built the list, so excluding them costs no index walk.
	pull := e.pendingCache.pulls
	up := e.pendingCache.ups
	dels := e.pendingCache.delSet
	if len(dels) > 0 {
		kept := make([]string, 0, len(pull))
		for _, name := range pull {
			if _, del := dels[name]; !del {
				kept = append(kept, name)
			}
		}
		pull = kept
	}
	e.Stats.PendingPullCount.Store(int64(len(pull)))
	e.Stats.pendingPulls.Store(&pull)
	e.Stats.PendingPullBytes.Store(e.sizesFor(pull))
	e.Stats.PendingUpCount.Store(int64(len(up)))
	e.Stats.pendingUps.Store(&up)
	e.Stats.PendingUpBytes.Store(e.sizesFor(up))
	e.Stats.PendingDeleteCount.Store(int64(len(dels)))
}

// CachedPendingPulls returns the last computed pull list without touching the
// index. ok is false before the first refresh, when the caller must compute.
func (e *Engine) CachedPendingPulls() ([]string, bool) {
	p := e.Stats.pendingPulls.Load()
	if p == nil {
		return nil, false
	}
	return *p, true
}

// CachedPendingUploads returns the last computed upload list without touching
// the index.
func (e *Engine) CachedPendingUploads() ([]string, bool) {
	p := e.Stats.pendingUps.Load()
	if p == nil {
		return nil, false
	}
	return *p, true
}

// PendingDeletions returns the names this device must delete to converge:
// files that are live locally but globally tombstoned (a peer deleted them
// and the deletion is authoritative). Used by the deletion guard so the
// session can count/block them before applying anything destructive.
//
// NOTE: the index pool is capped at one connection, so no nested query may
// run inside a List/ListAll callback — names are collected first and the
// global model is consulted afterwards.
// RefreshIndexStats copies the index's write-latency figures into the cached
// stats the status page reads. Cheap and lock-free (the index keeps atomics).
func (e *Engine) RefreshIndexStats() {
	if e.Ix == nil {
		return
	}
	n, avgMs, maxMs := e.Ix.WriteStats()
	e.Stats.IndexWrites.Store(n)
	e.Stats.IndexAvgUs.Store(int64(avgMs * 1000))
	e.Stats.IndexMaxUs.Store(int64(maxMs * 1000))
}

func (e *Engine) PendingDeletions() ([]string, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	// send-only never applies remote deletions, so it never has any pending:
	// this guards both the session delete pass and the operator's "apply
	// pending deletions" override.
	if e.Direction == "send-only" {
		return nil, nil
	}
	// The pending cache already classifies every name, deletions included, and
	// is maintained incrementally; a fresh Ix.List here is a full 1.06M-row
	// scan on EVERY round. Guarded by TestPendingDeletionsFromCache, which
	// pins that both implementations agree.
	if err := e.ensurePendingLocked(); err != nil {
		return nil, err
	}
	var names []string
	localMap := map[string]*index.FileInfo{}
	for _, name := range e.pendingCache.dels {
		fi, ok, err := e.Ix.Get(name)
		if err != nil || !ok || fi.Deleted {
			continue
		}
		names = append(names, name)
		localMap[name] = fi
	}
	var out []string
	for _, name := range names {
		// Never delete a file mid-write: the deletion is re-evaluated on the
		// scan after it settles.
		if e.InFlight(name) {
			continue
		}
		global, _ := e.globalFrom(localMap[name], true, name)
		if global != nil && global.Deleted {
			out = append(out, name)
		}
	}
	sort.Strings(out)
	// Keep the cached deletion figure current too: this is the authoritative
	// computation and the background refresher no longer runs one of its own
	// (that third full index walk per tick was part of the starvation).
	e.Stats.PendingDeleteCount.Store(int64(len(out)))
	return out, nil
}

// Move is a same-content relocation detected between a path a peer deleted
// and a path a peer added in the same session: the receiver satisfies the
// new path with a local rename instead of re-downloading the content.
type Move struct {
	From   string
	To     string
	Global *index.FileInfo // the peer's entry for To (adopted on apply)
	PeerID uint64          // the peer whose index proposed the move
}

// PlanMoves detects same-content moves in peerID's index view: paths the
// peer deleted (live locally, tombstoned in that view) that pair one-to-one
// with paths the peer added (absent locally, live in that view) of identical
// content (same type, size, and block hashes). Detected moves are applied as
// local renames on the receiver: no transfer, and they are excluded from the
// deletion guard and mass-change signal (a move is not a deletion).
//
// Only files are paired — directories and symlinks carry no content and are
// cheap to create/adopt anyway. Content groups that are not exactly 1:1 (one
// source matching several targets, a target matching several sources, or
// leftovers) are skipped and fall back to the normal pull+delete path.
func (e *Engine) PlanMoves(peerID uint64) ([]Move, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	// send-only never relocates local files on a peer's behalf: a move is
	// an applied remote change (ApplyMove renames the local copy), so it is
	// gated exactly like NeedPulls. pullAll plans moves BEFORE it asks for
	// pulls, so the NeedPulls early-out alone would not stop them.
	if e.Direction == "send-only" {
		return nil, nil
	}
	view, ok := e.peers[peerID]
	if !ok || len(view) == 0 {
		return nil, nil
	}

	// A move needs a path this peer DELETED. Without one there is nothing to
	// pair, and the ListAll below is a full 1.06M-row scan on every round. The
	// check is a scan of the in-memory views, not of the index.
	anyDeleted := false
	for _, view := range e.peers {
		for _, fi := range view {
			if fi.Deleted {
				anyDeleted = true
				break
			}
		}
		if anyDeleted {
			break
		}
	}
	if !anyDeleted {
		return nil, nil
	}
	// Load the live local index once (no nested queries inside callbacks).
	localMap := map[string]*index.FileInfo{}
	if err := e.Ix.ListAll(func(fi *index.FileInfo) error {
		if !fi.Deleted && fi.Type == index.TypeFile {
			localMap[fi.Name] = fi
		}
		return nil
	}); err != nil {
		return nil, err
	}

	type group struct {
		sources []string // local live files this peer tombstoned
		targets []string // peer-added files absent locally
	}
	groups := map[string]*group{}
	for name, local := range localMap {
		// A move renames the local file (os.Rename / copy+rename): never
		// relocate a file that is still being written.
		if e.InFlight(name) {
			continue
		}
		g, ok := view[name]
		if !ok || !g.Deleted {
			continue // this peer did not delete the path
		}
		k := contentKey(local)
		grp := groups[k]
		if grp == nil {
			grp = &group{}
			groups[k] = grp
		}
		grp.sources = append(grp.sources, name)
	}
	for name, g := range view {
		if g.Deleted || g.Type != index.TypeFile {
			continue
		}
		if _, exists := localMap[name]; exists {
			continue // already present locally (concurrent local change)
		}
		k := contentKey(g)
		grp := groups[k]
		if grp == nil {
			grp = &group{}
			groups[k] = grp
		}
		grp.targets = append(grp.targets, name)
	}

	var moves []Move
	for _, grp := range groups {
		if len(grp.sources) != 1 || len(grp.targets) != 1 {
			continue // ambiguous (a copy/duplicate) — fall back to normal path
		}
		g, ok := view[grp.targets[0]]
		if !ok || g.Deleted {
			continue
		}
		moves = append(moves, Move{From: grp.sources[0], To: grp.targets[0], Global: g, PeerID: peerID})
	}
	sort.Slice(moves, func(i, j int) bool { return moves[i].From < moves[j].From })
	return moves, nil
}

// contentKey is a compact identity for a file's content: size plus every
// block hash. Two files with equal keys have identical content (and, for
// indexed files, vice versa). Used to group move sources and targets.
func contentKey(fi *index.FileInfo) string {
	var b bytes.Buffer
	b.Grow(16 + len(fi.Blocks))
	b.WriteString(strconv.FormatInt(fi.Size, 10))
	b.WriteByte(0)
	b.Write(fi.Blocks)
	return b.String()
}

// ApplyMove performs a detected move as a local rename: content already
// present at From is relocated to To, with the peer's mtime applied (like a
// pull commit) so metadata matches exactly. On a cross-device (EXDEV) rename
// it falls back to a same-directory copy + rename via the stager — still
// local I/O, never a network transfer. The index is updated to mirror the
// peer's view: From is tombstoned (no versioning archive — the data lives on
// at To) and To is adopted as live with the peer's version.
//
// The source and target are re-verified under the lock, so a stale plan
// (source changed, or target appeared locally) is rejected and the caller
// falls back to the normal pull+delete path.
func (e *Engine) ApplyMove(m Move) error {
	return e.applyMove(m, false)
}

// ApplyMovePreserving performs the same move, but a local copy it must RELEASE
// (the destination is outside this device's gate) is moved into the folder's
// hold area instead of being unlinked. The caller uses it when the whole
// destructive pass is over the mass-deletion threshold, so the same undo window
// covers a folder renamed out of a gated device as covers a plain mass
// deletion.
func (e *Engine) ApplyMovePreserving(m Move) error {
	return e.applyMove(m, true)
}

func (e *Engine) applyMove(m Move, preserve bool) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if m.From == m.To {
		return fmt.Errorf("move: source and target are the same path")
	}
	local, ok, err := e.Ix.Get(m.From)
	if err != nil {
		return err
	}
	if !ok || local.Deleted {
		return fmt.Errorf("move %s -> %s: source no longer live", m.From, m.To)
	}
	if !sameContent(local, m.Global) {
		return fmt.Errorf("move %s -> %s: source content changed since planning", m.From, m.To)
	}
	if _, exists, err := e.Ix.Get(m.To); err != nil {
		return err
	} else if exists {
		return fmt.Errorf("move %s -> %s: target already exists locally", m.From, m.To)
	}

	// Receiver-side release: the move's destination is outside THIS device's
	// include gate, so this device never opted into the new name. Release the
	// local copy instead of adopting it (the peer that holds the content
	// keeps it) — the deletion is not re-broadcast for the new path, so
	// nobody else loses data.
	if e.Include != nil {
		if matched, _ := e.Include.Match(m.To, false); !matched {
			return e.releaseMoveLocked(m, local, preserve)
		}
	}

	mt := time.Unix(m.Global.ModifiedS, int64(m.Global.ModifiedNs))
	if err := e.Stager.MoveRelocates(e.abs(m.From), m.To, mt); err != nil {
		return fmt.Errorf("move %s -> %s: %w", m.From, m.To, err)
	}

	// Index mirrors the peer's view: From tombstoned with our bumped vector
	// (same as ApplyDeletion, so the tombstone dominates), To adopted live
	// with the peer's version (a subsequent local edit supersedes it).
	tomb := &index.FileInfo{Name: m.From, Type: local.Type, Deleted: true,
		Version: local.Version.Bump(e.NodeID)}
	if err := e.Ix.Put(tomb); err != nil {
		return err
	}
	out := m.Global.Clone()
	e.adoptObservedStat(out)
	if err := e.Ix.Put(out); err != nil {
		return err
	}
	return nil
}

// DiffForPeer returns the local entries that differ from a peer's view
// (used for index updates pushed to that peer).
func (e *Engine) DiffForPeer(peerID uint64) ([]*index.FileInfo, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	view := e.peers[peerID]
	var out []*index.FileInfo
	err := e.Ix.ListAll(func(fi *index.FileInfo) error {
		if pf, ok := view[fi.Name]; ok && pf.Version.Equal(fi.Version) {
			return nil
		}
		out = append(out, fi.Clone())
		return nil
	})
	return out, err
}

// PendingUploads returns the files that at least one peer does not yet have
// (or has at an older version) and would therefore pull from us — i.e. the
// files waiting to be uploaded. Deletions are excluded.
func (e *Engine) PendingUploads() ([]string, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.ensurePendingLocked(); err != nil {
		return nil, err
	}
	return cloneNames(e.pendingCache.ups), nil
}

// PlanOverwrite determines what to do with the local copy of name before a
// remote change is applied: archive it (versioning), and/or preserve it as
// a conflict copy. It returns a plan to execute and the global target.
func (e *Engine) PlanOverwrite(name string) (*OverwritePlan, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	global, _, err := e.globalForLocked(name)
	if err != nil {
		return nil, err
	}
	if global == nil {
		return nil, fmt.Errorf("no global for %q", name)
	}
	local, ok, err := e.Ix.Get(name)
	if err != nil {
		return nil, err
	}

	plan := &OverwritePlan{Name: name, Global: global.Clone(), Delete: global.Deleted}
	if !ok || local.Deleted {
		return plan, nil
	}

	conflict := global.Version.Compare(local.Version) == 2 && !sameContent(local, global)
	versioningEnabled := e.Versioning != nil && e.Versioning.Type != "" && e.Versioning.Type != "none"
	if versioningEnabled {
		plan.ArchiveLocal = true
	}
	// A conflict copy is only created when the versioning area is NOT the
	// preservation mechanism (they both would try to move the same file).
	if conflict && e.Policy == ConflictCopy && !versioningEnabled {
		plan.MakeConflictCopy = true
		plan.ConflictName = conflictName(local.Name, local.ModifiedS, local.ModifiedNs, e.NodeID)
	}
	return plan, nil
}

// OverwritePlan describes how to preserve the local copy before applying a
// remote change. The session executes it, then pulls the global version.
type OverwritePlan struct {
	Name             string
	Global           *index.FileInfo
	Delete           bool // applying a deletion
	ArchiveLocal     bool
	MakeConflictCopy bool
	ConflictName     string
	PeerID           uint64 // device that caused this change (0 = this device)
}

// Execute runs the plan's local-preservation steps (versioning archive and
// conflict copy) and returns the new local FileInfo that should be indexed
// for the conflict copy (nil if none).
func (e *Engine) Execute(plan *OverwritePlan) (*index.FileInfo, error) {
	// The bytes about to be preserved as a conflict copy are hashed BEFORE the
	// engine lock is taken: this is the only chance to give the copy a real
	// block list without reading a potentially huge file while every other
	// engine operation waits. A conflict copy that is indexed with no blocks is
	// a file whose content peers cannot request — a puller computes its block
	// geometry from the entry and, with no blocks to ask for, commits a
	// zero-filled temp of the right size. The copy then travels as zeros and
	// the original edit is silently replaced by them on every peer.
	var (
		copyBlocks [][]byte
		copyBSize  int
	)
	if plan.MakeConflictCopy {
		if bs, blocks, err := hash.FileHashes(e.abs(plan.Name), 0); err == nil {
			copyBSize, copyBlocks = bs, blocks
		} else {
			e.Logf("conflict copy: hashing %s: %v", plan.Name, err)
		}
	}

	e.mu.Lock()
	defer e.mu.Unlock()

	abs := e.abs(plan.Name)
	var conflictFI *index.FileInfo

	if plan.ArchiveLocal {
		st, err := os.Stat(abs)
		if err == nil && !st.IsDir() {
			if err := e.Versioning.Archive(e.Root, plan.Name, st.ModTime()); err != nil {
				e.Logf("versioning: archive %s: %v", plan.Name, err)
			}
			e.emit(events.CatVersioned, events.SevInfo, plan.Name, "versioning: archived before remote replace", e.Versioning.Type, plan.PeerID)
		}
	}

	if plan.MakeConflictCopy {
		conflictAbs := e.abs(plan.ConflictName)
		if err := os.Rename(abs, conflictAbs); err != nil {
			return nil, fmt.Errorf("creating conflict copy for %s: %w", plan.Name, err)
		}
		e.emit(events.CatConflict, events.SevWarn, plan.Name, "concurrent edit: conflict copy created", plan.ConflictName, plan.PeerID) // Index the conflict copy as a new local change so it propagates.
		cur, ok, _ := e.Ix.Get(plan.ConflictName)
		var nv version.Vector
		if ok {
			nv = cur.Version.Bump(e.NodeID)
		} else {
			nv = version.New().Bump(e.NodeID)
		}
		st, serr := os.Stat(conflictAbs)
		if serr != nil {
			return nil, fmt.Errorf("stat conflict copy for %s: %w", plan.Name, serr)
		}
		conflictFI = &index.FileInfo{
			Name: plan.ConflictName, Size: st.Size(),
			ModifiedS: st.ModTime().Unix(), ModifiedNs: int32(st.ModTime().Nanosecond()),
			Mode: uint32(st.Mode().Perm()), Type: index.TypeFile,
			Version: nv,
			// The hashes taken above describe exactly these bytes: the rename
			// does not change content, so the copy carries a usable block list
			// and a peer pulling it verifies and writes real bytes.
			BlockSize: int32(copyBSize), Blocks: hash.Flatten(copyBlocks),
		}
		if err := e.Ix.Put(conflictFI); err != nil {
			return nil, err
		}
	}
	return conflictFI, nil
}

// Pull represents an in-progress download of one file.
type Pull struct {
	engine  *Engine
	name    string
	info    *index.FileInfo
	tmp     string
	f       *os.File
	written []bool
	peerID  uint64
	// donor is set when every block of this pull was filled from a
	// byte-identical local copy instead of the peer (see localCopyDonor).
	// Finish then records a local-copy commit rather than a transfer.
	donor string
	// reused is how many bytes came from the donor, whether or not the
	// pull also needed the network for the rest.
	reused int64
	// fsyncAt is when Finish's fsync returned: the boundary between the
	// transfer, the fsync and the commit+index-write stages the pull metrics
	// split a file's cost into (see PullStageTiming). Zero until Finish has
	// fsynced.
	fsyncAt time.Time
}

// FsyncAt reports when Finish's fsync completed (zero before that). It exists so
// the pull path can attribute the post-transfer half of a file's cost to the
// fsync versus the commit without Finish having to grow a return value.
func (p *Pull) FsyncAt() time.Time { return p.fsyncAt }

// Size is the file's size, as the peer advertised it: what this pull costs on
// the wire when nothing is reused locally.
func (p *Pull) Size() int64 {
	if p.info == nil {
		return 0
	}
	return p.info.Size
}

// BlockNeed describes one block still required to complete a file.
type BlockNeed struct {
	Index  int
	Offset int64
	Size   int
	Hash   []byte
}

// StartPull begins downloading name (the global winner) into a staged temp.
// peerID is the device providing the data (0 for local-only uses).
//
// If a staged temp left by a previous (aborted) pull of this same file is
// already on disk, it is resumed: the temp is re-opened and every block is
// re-verified against its recorded hash, so the pull continues from the
// first block that is not yet valid. Re-verification makes resume safe
// against corruption and version drift — a temp of the wrong size is
// discarded and started fresh, and a temp of the right size but different
// content simply fails the hash check on the first stale block and is
// re-fetched from there. A pull therefore costs at most the blocks it has
// not already written, instead of always the whole file.
func (e *Engine) StartPull(name string, peerID uint64) (*Pull, error) {
	global, _, err := e.GlobalFor(name)
	if err != nil {
		return nil, err
	}
	if global == nil {
		return nil, fmt.Errorf("no global for %q", name)
	}
	if global.Deleted {
		return nil, fmt.Errorf("%s is a deletion; use ApplyDeletion", name)
	}
	tmp, err := e.Stager.TempPathFor(name)
	if err != nil {
		return nil, err
	}
	bs := int64(global.BlockSize)
	if bs <= 0 {
		bs = int64(hash.MinBlockSize)
	}
	written := make([]bool, global.NumBlocks())
	// Resume path: reuse a valid partial temp if one exists. Only a temp of
	// the exact expected size is trusted; the per-block re-verify below
	// establishes which prefix of blocks is actually valid.
	if fi, serr := os.Stat(tmp); serr == nil && fi.Size() == global.Size {
		if f, oerr := os.OpenFile(tmp, os.O_RDWR, 0); oerr == nil {
			for i := 0; i < global.NumBlocks(); i++ {
				sz := blockSizeAt(global, i)
				buf := make([]byte, sz)
				if _, rerr := f.ReadAt(buf, int64(i)*bs); rerr != nil || !bytes.Equal(hash.HashBytes(buf), global.Block(i)) {
					break // this block (and everything after) is not yet valid
				}
				written[i] = true
			}
			return e.preparePull(&Pull{engine: e, name: name, info: global.Clone(), tmp: tmp, f: f, written: written, peerID: peerID}), nil
		}
		// Could not re-open the existing temp: fall through to a fresh open.
	}
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	if err := f.Truncate(global.Size); err != nil {
		_ = f.Close()
		return nil, err
	}
	return e.preparePull(&Pull{engine: e, name: name, info: global.Clone(), tmp: tmp, f: f, written: written, peerID: peerID}), nil
}

// preparePull is the tail of StartPull: before the pull is handed to the
// session (which would request the missing blocks from the peer), it tries to
// satisfy them from a byte-identical LOCAL copy. Both halves of a rename carry
// the same content, so a peer that is told about the new path first — while its
// own index still holds the old one, because the origin advertised the halves
// from two different scans (or two different scopes) — must not pull every byte
// back down: the data is already on its disk.
func (e *Engine) preparePull(p *Pull) *Pull {
	p.fillFromLocalCopy()
	return p
}

// ResetLocalReuse drops the cached content-key map so the next pull in the
// round sees the index as it is now (after the round applied its moves and
// deletions). Not calling it only costs an opportunity, never correctness.
func (e *Engine) ResetLocalReuse() {
	e.reuseMu.Lock()
	e.reuseByKey = nil
	e.reuseMu.Unlock()
	e.resetDonorIndex()
}

// fillFromLocalCopy writes every block this pull still needs from a LOCAL file
// whose content is byte-identical, verifying each block against the peer's
// recorded hash before it is written — the same check ReceiveBlock applies to
// a block that came over the wire. Nothing is trusted from the index alone: a
// donor whose disk content drifted from its entry simply stops being used at
// the first block that does not match, and the rest is fetched from the peer
// exactly as before.
//
// This is what keeps a rename free even when its two halves do not arrive
// together. PlanMoves can only pair a move when the peer's tombstone for the
// old path and its live entry for the new one are in the same view; but the
// halves are advertised by different scans (and different scopes), so the add
// often lands first. The receiver then knows the old path as LIVE, cannot prove
// it is going away, and must not rename its copy away. Copying the bytes
// locally costs disk I/O instead of a network transfer, and leaves the old path
// live and untouched: if the old path really is being deleted, the origin's
// deletion half reaches this device later and takes the normal deletion path
// (archive / hold included), so no byte is lost and nothing is silently
// duplicated in the end state.
func (p *Pull) fillFromLocalCopy() {
	if p.info.Type != index.TypeFile || p.info.Size <= 0 || len(p.info.Blocks) == 0 {
		return
	}
	needs := p.NeedBlocks()
	if len(needs) == 0 {
		return
	}
	donor := p.engine.localCopyDonor(p.info)
	if donor == "" {
		return
	}
	src, err := os.Open(p.engine.abs(donor))
	if err != nil {
		return
	}
	defer func() { _ = src.Close() }()
	filled := 0
	for _, need := range needs {
		buf := make([]byte, need.Size)
		if _, rerr := src.ReadAt(buf, need.Offset); rerr != nil {
			break // donor is shorter than its entry claims: fetch the rest
		}
		if !bytes.Equal(hash.HashBytes(buf), need.Hash) {
			break // donor content drifted from its index entry: fetch the rest
		}
		if _, werr := p.f.WriteAt(buf, need.Offset); werr != nil {
			break
		}
		p.written[need.Index] = true
		p.reused += int64(len(buf))
		filled++
	}
	if filled == 0 {
		return
	}
	p.engine.Stats.BytesLocalCopy.Add(p.reused)
	if filled == len(needs) {
		p.donor = donor
	}
}

// localCopyDonor returns a live local file whose content is byte-identical to
// want (same size, same block hashes, same block boundaries), or "" when there
// is none. Only files are considered: a directory or symlink carries no content
// to reuse.
//
// The candidate has to be unambiguous in the only sense that matters here — its
// bytes must hash to exactly what the peer recorded for want — so every
// candidate is re-checked against the index (still live, still the same
// content) and then block-verified when it is read. A file the stability gate
// is still holding is never used: it may be half written.
func (e *Engine) localCopyDonor(want *index.FileInfo) string {
	if want == nil || want.Type != index.TypeFile || want.Size <= 0 || len(want.Blocks) == 0 {
		return ""
	}
	wantBS := want.BlockSize
	if wantBS <= 0 {
		wantBS = int32(hash.BlockSizeForSize(want.Size))
	}
	for _, name := range e.reuseCandidates(contentKey(want)) {
		if name == want.Name {
			continue
		}
		if e.InFlight(name) {
			continue
		}
		fi, ok, err := e.Ix.Get(name)
		if err != nil || !ok || fi.Deleted || fi.Type != index.TypeFile {
			continue
		}
		if fi.Size != want.Size || len(fi.Blocks) != len(want.Blocks) {
			continue
		}
		bs := fi.BlockSize
		if bs <= 0 {
			bs = int32(hash.BlockSizeForSize(fi.Size))
		}
		if bs != wantBS {
			continue // different block boundaries: the hashes are not comparable
		}
		if st, serr := os.Stat(e.abs(name)); serr != nil || st.IsDir() || st.Size() != want.Size {
			continue
		}
		return name
	}
	return ""
}

// reuseCandidates returns the local names holding key, building the content-key
// map on first use. One index pass per round (ResetLocalReuse drops it): the
// alternative is a full index scan per pulled file, which on a rename of a
// large tree would be quadratic.
func (e *Engine) reuseCandidates(key string) []string {
	e.reuseMu.Lock()
	defer e.reuseMu.Unlock()
	if e.reuseByKey == nil {
		m := map[string][]string{}
		if err := e.Ix.ListAll(func(fi *index.FileInfo) error {
			if fi.Deleted || fi.Type != index.TypeFile || fi.Size <= 0 || len(fi.Blocks) == 0 {
				return nil
			}
			k := contentKey(fi)
			m[k] = append(m[k], fi.Name)
			return nil
		}); err != nil {
			m = map[string][]string{} // no reuse this round; never an error
		}
		for _, names := range m {
			sort.Strings(names) // deterministic donor choice
		}
		e.reuseByKey = m
	}
	return e.reuseByKey[key]
}

// NeedBlocks returns the blocks still missing.
func (p *Pull) NeedBlocks() []BlockNeed {
	var out []BlockNeed
	for i := 0; i < p.info.NumBlocks(); i++ {
		if p.written[i] {
			continue
		}
		out = append(out, BlockNeed{
			Index:  i,
			Offset: int64(i) * int64(p.info.BlockSize),
			Size:   blockSizeAt(p.info, i),
			Hash:   p.info.Block(i),
		})
	}
	return out
}

// ReceiveBlock verifies and writes one block. Hash mismatches are rejected.
func (p *Pull) ReceiveBlock(idx int, data []byte) error {
	if idx < 0 || idx >= p.info.NumBlocks() {
		return fmt.Errorf("block index %d out of range", idx)
	}
	if !bytes.Equal(hash.HashBytes(data), p.info.Block(idx)) {
		return fmt.Errorf("block %d hash mismatch (bad transfer)", idx)
	}
	if _, err := p.f.WriteAt(data, int64(idx)*int64(p.info.BlockSize)); err != nil {
		return err
	}
	p.written[idx] = true
	p.engine.Stats.BytesDown.Add(int64(len(data)))
	return nil
}

// Commit validates completeness, fsyncs, commits (mtime set on the temp
// BEFORE the atomic rename) and returns the entry the index must record for
// the file — without writing it.
//
// Splitting the index write out of the commit is what lets a pull batch write
// the entries of every file it committed in ONE transaction (one WAL fsync
// instead of one per file, see Node's pullBatch.flushIndex). A caller with a
// single file to commit uses Finish.
//
// From the instant the rename lands the file exists at its final path while the
// index does not know it, so the name is published as pending-index for the
// window in between: a concurrent scan must not adopt it as a new local file
// (see pendIx). Whoever writes the entry clears the mark — Finish here, the pull
// batch after its transaction.
func (p *Pull) Commit() (*index.FileInfo, error) {
	for i, w := range p.written {
		if !w {
			return nil, fmt.Errorf("missing block %d", i)
		}
	}
	if p.engine.PullFsyncOn() {
		if err := p.f.Sync(); err != nil {
			_ = p.f.Close()
			return nil, err
		}
		p.engine.Stats.PullFsyncs.Add(1)
	}
	// Stage boundary for the pull metrics: everything before this point is
	// transfer plus fsync, everything after it is the atomic rename and the
	// index write.
	p.fsyncAt = time.Now()
	if err := p.f.Close(); err != nil {
		return nil, err
	}
	mt := time.Unix(p.info.ModifiedS, int64(p.info.ModifiedNs))
	p.engine.markPendingIndex(p.name)
	if err := p.engine.Stager.Commit(p.tmp, p.name, mt, os.FileMode(p.info.Mode)); err != nil {
		p.engine.ClearPendingIndex(p.name)
		return nil, err
	}
	// Adopt the global version (bump on our next local edit supersedes it),
	// recording the stat the filesystem actually reports for the committed
	// file rather than the peer's claim — otherwise a coarse-mtime
	// filesystem manufactures a concurrent version on the next scan (§7.4).
	out := p.info.Clone()
	p.engine.adoptObservedStat(out)
	return out, nil
}

// Finish commits the file and records it in the index: the one-file path. The
// pull batch uses Commit and writes every entry of the batch in a single
// transaction instead.
func (p *Pull) Finish() (*index.FileInfo, error) {
	out, err := p.Commit()
	if err != nil {
		return nil, err
	}
	defer p.engine.ClearPendingIndex(p.name)
	if err := p.engine.Ix.Put(out); err != nil {
		return nil, err
	}
	p.Committed()
	return out, nil
}

// Committed records the post-index bookkeeping of a committed pull: its counters
// and its durable event. It must only run once the entry is IN the index, so
// files_down can never count a file the index does not know.
func (p *Pull) Committed() {
	if p.donor != "" {
		// Every block came from a byte-identical local copy: nothing was
		// transferred, so this is not a download. Reported as its own event
		// (with the path the bytes came from) rather than as a pull, and it
		// counts in FilesLocalCopy, not FilesDown — /api/status's bytes_down
		// stays the honest measure of network traffic.
		p.engine.Stats.FilesLocalCopy.Add(1)
		p.engine.emit(events.CatApplied, events.SevInfo, p.name, "copied from local copy", p.donor, p.peerID)
		return
	}
	p.engine.Stats.FilesDown.Add(1)
	p.engine.emit(events.CatApplied, events.SevInfo, p.name, "pulled from peer", "", p.peerID)
}

// Abort ends the pull WITHOUT removing the staged temp: a later StartPull of
// the same file reuses and re-verifies it, so an interrupted download resumes
// from where it stopped instead of restarting. The temp is left on disk only
// while the daemon runs; the startup orphan sweep (Stager.CleanupOrphans)
// clears it on restart, so aborted pulls never accumulate across runs.
func (p *Pull) Abort() {
	_ = p.f.Close()
}

// ApplyDeletion applies a global tombstone: archives the local file if
// versioning is enabled, then records the deletion in the index. peerID is
// the device that deleted the file (0 = local-only).
func (e *Engine) ApplyDeletion(name string, peerID uint64) error {
	_, err := e.applyDeletion(name, peerID, false)
	return err
}

// ApplyDeletions applies many peer tombstones as ONE index transaction.
//
// Measured cost of the per-file path: each tombstone is its own SQLite WAL
// commit, ~8-11 s on the live 1.06M-row index, so a 500-file delete took 90
// minutes (one "deleted (remote)" event every 11 s) and a 100k-file cleanup
// would take days. The pull path batches its entries for exactly this reason;
// deletions did not.
func (e *Engine) ApplyDeletions(names []string, peerID uint64) (int, error) {
	var tombs []*index.FileInfo
	for _, name := range names {
		plan, err := e.PlanOverwrite(name)
		if err != nil {
			e.Logf("delete %s: plan: %v", name, err)
			continue
		}
		plan.PeerID = peerID
		if cur, ok, gerr := e.Ix.Get(name); gerr == nil && ok && cur.Deleted && plan.Delete {
			continue // already tombstoned (a directory delete already took it)
		}
		if _, err := e.Execute(plan); err != nil {
			e.Logf("delete %s: %v", name, err)
			continue
		}
		abs := e.abs(name)
		if plan.Global.Type == index.TypeDirectory {
			kept, kerr := e.deleteDeletedChildren(name, peerID, false)
			if kerr != nil {
				e.Logf("delete %s: children: %v", name, kerr)
				continue
			}
			if kept > 0 {
				e.noteKeptDir(name, fmt.Errorf("%d local entr(y/ies) the peer did not delete", kept))
				continue
			}
			if rerr := os.Remove(abs); rerr != nil && !os.IsNotExist(rerr) {
				e.noteKeptDir(name, rerr)
				continue
			}
			e.clearKeptDir(name)
		} else {
			_ = os.Remove(abs)
		}
		cur, ok, _ := e.Ix.Get(name)
		var nv version.Vector
		if ok {
			nv = cur.Version.Bump(e.NodeID)
		} else {
			nv = version.New().Bump(e.NodeID)
		}
		tombs = append(tombs, &index.FileInfo{Name: name, Deleted: true, Version: nv})
	}
	if len(tombs) == 0 {
		return 0, nil
	}
	if err := e.Ix.PutBatch(tombs); err != nil {
		return 0, err
	}
	tombNames := make([]string, 0, len(tombs))
	for _, t := range tombs {
		tombNames = append(tombNames, t.Name)
	}
	e.emitBatch(events.CatApplied, events.SevInfo, tombNames, "deleted (remote)", "", peerID)
	return len(tombs), nil
}

// ApplyDeletionHeld applies a global tombstone exactly like ApplyDeletion —
// the deletion still propagates as a normal deletion — but the local copy is
// moved into the folder's hold area instead of being unlinked, so the operator
// can restore it for a while. It reports whether the copy was actually held
// (false means it was deleted outright: no hold area, a directory, or the move
// into the hold area failed).
func (e *Engine) ApplyDeletionHeld(name string, peerID uint64) (bool, error) {
	return e.applyDeletion(name, peerID, true)
}

// noteKeptDir reports a directory tombstone that was NOT applied because files
// the peer did not delete survived inside it. Logged once per directory: the
// tombstone is retried every round and repeating the line would bury the log.
func (e *Engine) noteKeptDir(name string, cause error) {
	e.keepMu.Lock()
	if e.keptDirs == nil {
		e.keptDirs = map[string]bool{}
	}
	first := !e.keptDirs[name]
	e.keptDirs[name] = true
	e.keepMu.Unlock()
	if first && e.Logf != nil {
		e.Logf("deletion %s: directory kept — it still holds files this peer did not delete (%v)", name, cause)
	}
}

// clearKeptDir forgets the "kept" note once the directory is actually removed,
// so a later re-creation of the same path logs again.
func (e *Engine) clearKeptDir(name string) {
	e.keepMu.Lock()
	delete(e.keptDirs, name)
	e.keepMu.Unlock()
}

// deleteDeletedChildren removes the live children of a directory tombstone that
// the global model ALREADY has as deleted (same rule as PendingDeletions),
// deepest first so every directory is empty by the time it is removed. Each
// child goes through applyDeletion, so it is version-checked, archived/held and
// evented exactly like a normal remote deletion; directories recurse into their
// own children.
//
// Returns how many live entries were KEPT: children that are in flight (never
// delete a file that is being written), children whose local version wins, or
// children whose deletion failed. A non-zero count means the directory must
// survive, because it still holds content this device owns.
func (e *Engine) deleteDeletedChildren(name string, peerID uint64, hold bool) (int, error) {
	// Decide what to delete under the lock, then apply WITHOUT it:
	// applyDeletion -> PlanOverwrite takes e.mu again.
	var deletable []string
	kept := 0
	e.mu.Lock()
	err := e.Ix.ListPrefix(name+"/", func(fi *index.FileInfo) error {
		if e.InFlight(fi.Name) {
			kept++
			return nil
		}
		global, _ := e.globalFrom(fi, true, fi.Name)
		if global == nil || !global.Deleted {
			// The peer tombstoned the directory but not this entry: it either
			// still has it or our version wins. Never destroy it here.
			kept++
			return nil
		}
		deletable = append(deletable, fi.Name)
		return nil
	})
	e.mu.Unlock()
	if err != nil {
		return kept, err
	}
	for _, child := range deletable { // already deepest-first
		if _, err := e.applyDeletion(child, peerID, hold); err != nil {
			kept++
			if e.Logf != nil {
				e.Logf("deletion %s: child %s kept: %v", name, child, err)
			}
		}
	}
	return kept, nil
}

func (e *Engine) applyDeletion(name string, peerID uint64, hold bool) (bool, error) {
	plan, err := e.PlanOverwrite(name)
	if err != nil {
		return false, err
	}
	plan.PeerID = peerID
	// Already tombstoned here: nothing to unlink, nothing to record. This is the
	// normal second half of a directory delete — the parent's tombstone removes
	// the children itself, and the children carry their own tombstones, so the
	// same path would otherwise be "deleted (remote)" twice, with two index
	// writes and two hold attempts.
	if cur, ok, err := e.Ix.Get(name); err == nil && ok && cur.Deleted && plan.Delete {
		return false, nil
	}
	// The hold area IS the preservation mechanism for a soft deletion: skip
	// the versioning archive / conflict copy so the file is not moved twice.
	if !hold {
		if _, err := e.Execute(plan); err != nil {
			return false, err
		}
	}
	abs := e.abs(name)
	held := false
	if hold && e.HoldLocal != nil && plan.Global.Type != index.TypeDirectory {
		if err := e.HoldLocal(name); err != nil {
			e.Logf("hold %s: %v (deleting instead)", name, err)
		} else {
			held = true
		}
	}
	// A directory tombstone must NEVER be applied blindly. It says the PEER's
	// directory is gone; it does not say this device's children are gone — they
	// may be files the peer never had, or files whose local version wins. The
	// original code ran os.RemoveAll here, which destroyed them with no version
	// check, no versioning archive and no hold, while the deletion guard (which
	// counts NAMES) saw a single deletion: one directory tombstone from a peer
	// silently took 100 local files.
	//
	// Instead the children are deleted ONE BY ONE through this same function,
	// deepest first, and only those the global model already has as deleted.
	// Anything the peer did not delete keeps the directory alive (and is pushed
	// back to the peer), which is the safe direction: we never destroy local
	// content because a peer's directory vanished.
	if !held {
		if plan.Global.Type == index.TypeDirectory {
			kept, kerr := e.deleteDeletedChildren(name, peerID, hold)
			if kerr != nil {
				return false, kerr
			}
			if kept > 0 {
				e.noteKeptDir(name, fmt.Errorf("%d local entr(y/ies) the peer did not delete", kept))
				return false, nil // keep the directory live
			}
			if rerr := os.Remove(abs); rerr != nil && !os.IsNotExist(rerr) {
				e.noteKeptDir(name, rerr)
				return false, nil
			}
			e.clearKeptDir(name)
		} else {
			_ = os.Remove(abs)
		}
	}
	cur, ok, _ := e.Ix.Get(name)
	var nv version.Vector
	if ok {
		nv = cur.Version.Bump(e.NodeID)
	} else {
		nv = version.New().Bump(e.NodeID)
	}
	fi := &index.FileInfo{Name: name, Deleted: true, Version: nv}
	if err := e.Ix.Put(fi); err != nil {
		return held, err
	}
	reason := "deleted (remote)"
	if held {
		reason = "deleted (remote), local copy held for undo"
	}
	e.emit(events.CatApplied, events.SevInfo, name, reason, "", peerID)
	return held, nil
}

// emit delivers an event to the optional handler.
//
// It is safe to call with e.mu held, and that is the point: the handler
// records into the durable event store, whose own lock must never be taken
// under the engine lock (the inversion that wedged a live first index pass:
// the engine lock was held across Store.Record while a query held the event
// store's lock, so 8 hash workers sat on the scan commit and every control and
// connection-manager goroutine queued behind them). When the engine lock is
// held the event is QUEUED and delivered by flushEventQueue, which runs on the
// unlocking goroutine right after the lock is released. An event is therefore
// never dropped, never duplicated, and never recorded while the engine lock is
// held. peerID attributes the event to the device that caused it (0 = this
// device).
func (e *Engine) emit(cat events.Category, sev events.Severity, path, reason, linked string, peerID uint64) {
	if e.OnEvent == nil && e.OnEvents == nil {
		return
	}
	ev := &events.Event{
		TS: time.Now(), Folder: e.ID, Path: path,
		Category: cat, Severity: sev, Reason: reason, Linked: linked, PeerID: peerID,
	}
	e.pendMu.Lock()
	if e.mu.Locked() {
		e.pendEvents = append(e.pendEvents, ev)
		e.pendMu.Unlock()
		return
	}
	e.pendMu.Unlock()
	e.deliver([]*events.Event{ev})
}

// emitBatch delivers many same-reason events as ONE durable write. Each event is
// still its own row, so history and search are unchanged; what changes is that
// the store commits once instead of once per path. On this hardware a commit is
// ~10 s (measured: 527 deletions emitted one "deleted (remote)" row every 11 s),
// so a per-path emit paces a delete pass at 0.1 files/s no matter how the index
// write is batched.
func (e *Engine) emitBatch(cat events.Category, sev events.Severity, names []string, reason, linked string, peerID uint64) {
	if len(names) == 0 || (e.OnEvent == nil && e.OnEvents == nil) {
		return
	}
	now := time.Now()
	batch := make([]*events.Event, 0, len(names))
	for _, name := range names {
		batch = append(batch, &events.Event{
			TS: now, Folder: e.ID, Path: name, Category: cat, Severity: sev,
			Reason: reason, Linked: linked, PeerID: peerID,
		})
	}
	e.deliver(batch)
}

// deliver hands one slice of events to the configured handler: OnEvents as a
// batch when set (one durable transaction per flush), else OnEvent per event.
// The caller has already released every engine lock.
func (e *Engine) deliver(batch []*events.Event) {
	if e.OnEvents != nil {
		e.OnEvents(batch)
		return
	}
	if e.OnEvent == nil {
		return
	}
	for _, ev := range batch {
		e.OnEvent(ev)
	}
}

// flushEventQueue delivers the events queued by emit while the engine lock was
// held. It is the after-unlock hook of e.mu, so it runs with the lock free (and
// a handler is free to call back into the engine).
//
// Racing producers are safe: emit appends under pendMu and asks Locked(). The
// unlocking goroutine drops the depth BEFORE releasing mu and only then runs
// this hook, so a producer that appends and sees the lock as still held is
// guaranteed to have its event picked up by that same hook; one that sees it
// free delivers its own event. The queue is swapped out under pendMu, so each
// event is delivered exactly once.
func (e *Engine) flushEventQueue() {
	e.pendMu.Lock()
	if len(e.pendEvents) == 0 {
		e.pendMu.Unlock()
		return
	}
	batch := e.pendEvents
	e.pendEvents = nil
	e.pendMu.Unlock()
	// No lock is held here: the handler may take the event store's lock, the
	// engine lock, or both in sequence.
	e.deliver(batch)
}

// EnsureDir creates a directory that the global model expects and adopts
// its version into the index. Directories have no content; they are created
// with MkdirAll rather than committed as files.
func (e *Engine) EnsureDir(fi *index.FileInfo) error {
	if err := staging.EnsureDir(e.abs(fi.Name)); err != nil {
		return err
	}
	out := fi.Clone()
	return e.Ix.Put(out)
}

// AdoptMetadata records a non-file entry (currently symlinks) in the index
// without transferring content. Symlink targets are not followed in v1;
// the entry is indexed so it does not keep being reported as needed.
func (e *Engine) AdoptMetadata(fi *index.FileInfo) error {
	out := fi.Clone()
	return e.Ix.Put(out)
}

func (e *Engine) abs(name string) string {
	return path.Join(e.Root, filepathToSlash(name))
}

// adoptObservedStat overwrites a received entry's stat fields with the stat
// the filesystem ACTUALLY reports for the file we just placed, instead of
// the stat the peer claimed. mtime is a per-node observation, not part of a
// file's identity (identity is size + block hashes; ordering is the version
// vector): on a coarse-granularity filesystem (exFAT/FAT32 2s, many SMB
// mounts 1s) the value we can represent is truncated, and recording the
// peer's value would make the next local scan see a "change", bump the
// vector, and manufacture a version concurrent with the source's — the
// mechanism behind a receiver sending a pulled file straight back. On a stat
// error the peer's values are kept (the next scan reconciles).
func (e *Engine) adoptObservedStat(fi *index.FileInfo) {
	st, err := os.Stat(e.abs(fi.Name))
	if err != nil {
		return
	}
	fi.Size = st.Size()
	fi.ModifiedS = st.ModTime().Unix()
	fi.ModifiedNs = int32(st.ModTime().Nanosecond())
	fi.Mode = uint32(st.Mode().Perm())
}

func filepathToSlash(name string) string {
	return strings.ReplaceAll(name, "\\", "/")
}

// sameContent compares two file entries by block hashes.
func sameContent(a, b *index.FileInfo) bool {
	if a.Type != b.Type || a.Size != b.Size {
		return false
	}
	return bytes.Equal(a.Blocks, b.Blocks)
}

// identicalContent reports whether a and b are PROVABLY the same bytes: same
// type and size, and either a zero-byte file (which has no blocks) or a
// matching, non-empty block list. An entry with no block list carries no
// evidence about its content at all — two such entries are not "identical",
// they are simply unhashed — so anything that would DRAW A CONCLUSION from
// equality (joining version vectors, skipping a pull) must use this and not
// sameContent.
func identicalContent(a, b *index.FileInfo) bool {
	if !sameContent(a, b) {
		return false
	}
	if a.Size == 0 {
		return true
	}
	return len(a.Blocks) > 0
}

// totalGreater is a deterministic, symmetric tie-breaker for concurrent
// versions: the file with the lexicographically larger canonical version
// representation wins, so every peer converges on the same choice.
func totalGreater(a, b *index.FileInfo) bool {
	return canonicalVersion(a.Version) > canonicalVersion(b.Version)
}

// newerOrGreater is the conflict winner rule: prefer the file with the newer
// modification time (the most recent edit becomes the default winner), and
// fall back to the deterministic totalGreater tie-breaker when the times are
// equal so all peers still converge on the same winner. It is only consulted
// for CONCURRENT versions (a real conflict), never for causally-newer ones.
func newerOrGreater(a, b *index.FileInfo) bool {
	at := a.ModifiedS*1_000_000_000 + int64(a.ModifiedNs)
	bt := b.ModifiedS*1_000_000_000 + int64(b.ModifiedNs)
	if at != bt {
		return at > bt
	}
	return totalGreater(a, b)
}

func canonicalVersion(v version.Vector) string {
	keys := make([]uint64, 0, len(v))
	for k := range v {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	var sb strings.Builder
	for _, k := range keys {
		sb.WriteString(strconv.FormatUint(k, 16))
		sb.WriteByte(':')
		sb.WriteString(strconv.FormatUint(v[k], 16))
		sb.WriteByte('|')
	}
	return sb.String()
}

func blockSizeAt(fi *index.FileInfo, idx int) int {
	bs := int64(fi.BlockSize)
	if bs <= 0 {
		bs = int64(hash.MinBlockSize)
	}
	off := int64(idx) * bs
	remain := fi.Size - off
	if remain <= 0 {
		return 0
	}
	if remain < bs {
		return int(remain)
	}
	return int(bs)
}

// conflictName builds name.sync-conflict-<ts>-<device>.ext.
func conflictName(name string, modS int64, modNs int32, device uint64) string {
	ext := path.Ext(name)
	base := strings.TrimSuffix(name, ext)
	ts := time.Unix(modS, int64(modNs)).UTC().Format("20060102-150405")
	return base + ConflictSuffix + "-" + ts + "-" + strconv.FormatUint(device, 10) + ext
}

// ConflictOrigin returns the live file a conflict copy came from, undoing
// conflictName: "dir/a.sync-conflict-20261026-101500-123.dng" -> "dir/a.dng".
//
// Cutting at the suffix is NOT enough — conflictName moves the extension past
// the timestamp and device id, so the naive prefix loses it ("dir/a"), and every
// consumer (the attention row, compare, resolve) then points at a path that does
// not exist.
func ConflictOrigin(copy string) (string, bool) {
	idx := strings.LastIndex(copy, ConflictSuffix)
	if idx <= 0 {
		return "", false
	}
	rest := copy[idx+len(ConflictSuffix):]
	return copy[:idx] + path.Ext(rest), true
}
