package node

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"crosssync/internal/events"
	"crosssync/internal/hash"
	"crosssync/internal/hold"
	"crosssync/internal/index"
	"crosssync/internal/protocol"
	syncpkg "crosssync/internal/sync"
	"crosssync/internal/transfer"
)

// minGuardDeletes is the absolute floor before the deletion guard engages:
// tiny folders may legitimately be cleaned out wholesale, so the guard only
// trips for a genuinely large delete pass. A variable so tests can exercise
// the guard with small folders.
var minGuardDeletes = 100

// guardBlocksDeletes reports whether a delete pass should be blocked: at
// least minGuardDeletes deletions AND either the percentage threshold or the
// absolute file cap is exceeded.
func guardBlocksDeletes(live, dels, pct, files int) bool {
	if live <= 0 || dels < minGuardDeletes {
		return false
	}
	return dels*100 >= live*pct || (files > 0 && dels >= files)
}

// deletionWeight returns the folder's live entry count and the number of
// deletions the guard should see: every pending name, PLUS every live entry
// beneath a pending DIRECTORY tombstone. A directory costs one name but can take
// hundreds of files with it, so counting names alone let a peer delete a whole
// subtree without the hold ever engaging.
func deletionWeight(f *Folder, dels []string) (live, delCount int) {
	if len(dels) == 0 {
		_ = f.Ix.List(func(fi *index.FileInfo) error {
			if !fi.Deleted {
				live++
			}
			return nil
		})
		return live, 0
	}
	prefixes := make([]string, 0, len(dels))
	for _, d := range dels {
		prefixes = append(prefixes, d+"/")
	}
	_ = f.Ix.List(func(fi *index.FileInfo) error {
		if fi.Deleted {
			return nil
		}
		live++
		for _, p := range prefixes {
			if strings.HasPrefix(fi.Name, p) {
				delCount++
				break
			}
		}
		return nil
	})
	return live, len(dels) + delCount
}

// sharedFolders returns the intersection of our folder ids with the peer's,
// honoring each folder's peer scoping (empty folder.Peers = all peers), minus
// this device's PAUSED folders: a paused folder takes no part in a round, so
// it must never reach pullAll or the serve phase.
//
// A folder whose first index pass since start is still outstanding is skipped
// too: its index is a prefix of the share then, and the round would exchange
// that prefix as if it were the whole truth. The skip is PER FOLDER, so the
// folders that have finished their first pass sync normally while a slow one is
// still hashing; a node with none ready gets the clean "no shared folders"
// no-op, never "I have nothing" about a folder we have not indexed yet.
func (n *Node) sharedFolders(peerFolders map[string]bool, peerID uint64) []string {
	var out []string
	for id := range n.Folders {
		f := n.Folders[id]
		if peerFolders[id] && f.Cfg.AllowsPeer(peerID) && !f.Paused() && !f.firstPassPending.Load() {
			out = append(out, id)
		}
	}
	return out
}

// intersectFolders keeps the ids in ids that also appear in only, preserving the
// order of ids. only == nil means "no restriction" (the whole-cluster form).
func intersectFolders(ids, only []string) []string {
	if only == nil {
		return ids
	}
	keep := make(map[string]bool, len(only))
	for _, id := range only {
		keep[id] = true
	}
	out := make([]string, 0, len(ids))
	for _, id := range ids {
		if keep[id] {
			out = append(out, id)
		}
	}
	return out
}

// recordPeerFolderSession remembers which folders the peer advertised in this
// session. A folder-scoped session speaks only for its own folder: the peer's
// advertised set is the UNION of what its per-folder sessions said, because one
// session no longer carries the peer's whole list. Replacing the set instead
// would make every other folder read "not shared with this peer" (the orphaned
// folder warning, and known_folders in /api/status) as soon as any one folder
// finished a round. A session that exchanged the peer's whole cluster config
// (only == nil — an old peer, or the SyncOnce primitive) replaces it as before.
func (n *Node) recordPeerFolderSession(peerID uint64, folders map[string]bool, scoped bool) {
	if !scoped {
		n.RecordPeerFolders(peerID, folders)
		return
	}
	n.peerFoldersMu.Lock()
	defer n.peerFoldersMu.Unlock()
	cur := n.peerFolders[peerID]
	if cur == nil {
		cur = make(map[string]bool, len(folders))
		n.peerFolders[peerID] = cur
	}
	for id := range folders {
		cur[id] = true
	}
}

// handshake exchanges Hello messages. The connection is strictly
// alternating (one writer at a time) to avoid deadlocks on any transport:
// the initiator sends first, the responder receives first.
func (n *Node) handshake(conn *transfer.Conn, expectedPeer uint64, sendFirst bool) (uint64, string, error) {
	send := func() error {
		return conn.Send(&protocol.Message{Type: protocol.MsgHello, Hello: &protocol.Hello{
			DeviceID: n.ID, DeviceName: n.Name, SessionID: n.SessionID, Protocol: protocol.Current,
		}})
	}
	var m *protocol.Message
	var err error
	if sendFirst {
		if err = send(); err != nil {
			return 0, "", err
		}
		m, err = conn.Recv()
	} else {
		m, err = conn.Recv()
		if err != nil {
			return 0, "", err
		}
		if err = send(); err != nil {
			return 0, "", err
		}
	}
	if err != nil {
		return 0, "", err
	}
	if m.Type != protocol.MsgHello || m.Hello == nil {
		return 0, "", fmt.Errorf("expected hello, got %v", m.Type)
	}
	if expectedPeer != 0 && m.Hello.DeviceID != expectedPeer {
		return 0, "", fmt.Errorf("peer identity mismatch: got %d, want %d", m.Hello.DeviceID, expectedPeer)
	}
	conn.PeerID = m.Hello.DeviceID
	conn.PeerName = m.Hello.DeviceName
	conn.PeerSession = m.Hello.SessionID
	conn.PeerProtocol = m.Hello.Protocol
	return conn.PeerID, conn.PeerName, nil
}

// sessionSlot identifies one sync session: a (peer, folder) pair. A session
// carries exactly ONE folder, so two folders of one peer are two independent
// sessions — separate connection, separate pull pipeline — and neither waits
// for the other to start or to finish ("separate folders are separate syncs").
// What the slot keeps exclusive is the folder itself: no two rounds on the same
// folder with the same peer, inbound or outbound, which is what stopped two
// writers staging the same paths to the same deterministic .part temp.
type sessionSlot struct {
	peer   uint64
	folder string
}

// peerSessions is one peer's live session count plus the broadcast a waiting
// inbound session uses to learn that capacity was freed (freed is closed and
// replaced under sessionMu on every release, so a waiter never polls).
type peerSessions struct {
	live  int
	freed chan struct{}
}

// acquireFolderSession claims the session slot for ONE (peer, folder) pair. It
// enforces two things, in this order:
//
//  1. the folder's own slot — one round on this folder with this peer at a
//     time, whatever the direction;
//  2. the peer's cap — at most Node.FolderSessions() concurrent folder
//     sessions with this peer, sampled HERE so a runtime change applies to the
//     next decision and never disturbs a session already in flight.
//
// wait > 0 lets a caller queue behind a running round for a bounded time instead
// of bouncing (tests and any future bound use it); wait == 0 reports busy
// immediately, which is what both production paths use — the session that holds
// a folder already exchanges BOTH directions for it, so waiting adds nothing but
// latency. ok=false means the caller must NOT sync, and is never a peer failure:
// the caller either skips this tick (outbound) or answers Close{busy} (inbound).
func (n *Node) acquireFolderSession(peerID uint64, folder string, wait time.Duration) (release func(), ok bool) {
	deadline := time.Now().Add(wait)
	key := sessionSlot{peer: peerID, folder: folder}

	n.sessionMu.Lock()
	if n.sessionSems == nil {
		n.sessionSems = map[sessionSlot]chan struct{}{}
	}
	if n.sessionLive == nil {
		n.sessionLive = map[uint64]*peerSessions{}
	}
	sem, found := n.sessionSems[key]
	if !found {
		sem = make(chan struct{}, 1)
		n.sessionSems[key] = sem
	}
	n.sessionMu.Unlock()

	if wait <= 0 {
		select {
		case sem <- struct{}{}:
		default:
			return nil, false
		}
	} else {
		t := time.NewTimer(wait)
		select {
		case sem <- struct{}{}:
			t.Stop()
		case <-t.C:
			return nil, false
		}
	}

	// The per-peer cap. A live count (not a fixed-size channel) is what lets the
	// value change at runtime: lowering it below the live count simply refuses
	// new sessions until the running ones drain.
	for {
		n.sessionMu.Lock()
		ps := n.sessionLive[peerID]
		if ps == nil {
			ps = &peerSessions{freed: make(chan struct{})}
			n.sessionLive[peerID] = ps
		}
		if ps.live < n.FolderSessions() {
			ps.live++
			n.sessionMu.Unlock()
			break
		}
		freed := ps.freed
		n.sessionMu.Unlock()

		remaining := time.Until(deadline)
		if wait <= 0 || remaining <= 0 {
			<-sem
			return nil, false
		}
		t := time.NewTimer(remaining)
		select {
		case <-freed:
			t.Stop()
		case <-t.C:
			<-sem
			return nil, false
		}
	}

	var once sync.Once
	return func() {
		once.Do(func() {
			<-sem
			n.sessionMu.Lock()
			if ps := n.sessionLive[peerID]; ps != nil && ps.live > 0 {
				ps.live--
				close(ps.freed)
				ps.freed = make(chan struct{})
			}
			n.sessionMu.Unlock()
		})
	}, true
}

// claimSessionFolders claims the slots for every folder a session will cover and
// returns the subset it actually got plus the release for all of them. A folder
// whose slot is already held (an outbound round on it, or the peer's cap is
// reached) is left OUT rather than waited for: the session that holds it syncs
// both directions for that folder anyway, and holding the others back for it is
// exactly the coupling this change removes. Sorted input keeps the choice
// deterministic.
func (n *Node) claimSessionFolders(peerID uint64, folders []string) (kept []string, releases []func()) {
	for _, id := range folders {
		release, ok := n.acquireFolderSession(peerID, id, 0)
		if !ok {
			continue
		}
		kept = append(kept, id)
		releases = append(releases, release)
	}
	return kept, releases
}

// releaseAll runs every release (deferred by the caller).
func releaseAll(releases []func()) {
	for _, r := range releases {
		r()
	}
}

// advertisedFolders returns the folder ids this node offers to a given peer,
// honoring per-folder peer scoping: a folder restricted to other peers is
// never advertised to (or visible from) this peer. Paused folders are not
// advertised at all — that is what makes "pause" mean the same thing on both
// sides of the wire: the peer simply does not see the folder until resume.
//
// A folder whose first index pass since start is still outstanding is not
// advertised either: its index is a prefix of the share, and a cluster config
// listing it would tell the peer "I have nothing" about a folder we simply have
// not indexed yet. The gate is PER FOLDER — each folder becomes visible the
// moment ITS first pass ends, so a small folder syncs while a 57.8 GB one is
// still hashing. A node with nothing ready advertises nothing, and the round is
// the clean "no shared folders" no-op on both sides. Lock-free: one atomic read
// per folder, on every session.
func (n *Node) advertisedFolders(peerID uint64) []string {
	var out []string
	for id, f := range n.Folders {
		if f.Cfg.AllowsPeer(peerID) && !f.Paused() && !f.firstPassPending.Load() {
			out = append(out, id)
		}
	}
	return out
}

// clusterFolders is the folder list a session advertises to the peer. A session
// normally carries exactly ONE folder (only != nil), and that is the whole point
// of the per-folder slot: the cluster config lists it, the peer's
// sharedFolders intersection yields exactly it, and both directions cover one
// folder over one connection — no protocol change, and no folder waiting on
// another. only == nil is the "every folder this peer may use" form, taken by
// SyncOnce (the raw primitive tests drive) and used on the wire by an old peer
// for which a cluster config is just a folder list.
//
// A folder that became paused (or lost its peer scoping) between scheduling and
// the exchange drops out here rather than failing: the session then goes the
// clean "no shared folders" way, exactly as a paused folder always has.
func (n *Node) clusterFolders(peerID uint64, only []string) []string {
	if only == nil {
		return n.advertisedFolders(peerID)
	}
	out := make([]string, 0, len(only))
	for _, id := range only {
		if f, ok := n.lookupFolder(id); ok && f.Cfg.AllowsPeer(peerID) && !f.Paused() && !f.firstPassPending.Load() {
			out = append(out, id)
		}
	}
	return out
}

func (n *Node) sendCluster(conn *transfer.Conn, folders []string) error {
	cc := &protocol.ClusterConfig{}
	for _, id := range folders {
		cc.Folders = append(cc.Folders, protocol.ClusterFolder{ID: id})
	}
	return conn.Send(&protocol.Message{Type: protocol.MsgClusterConfig, Cluster: cc})
}

func (n *Node) recvCluster(conn *transfer.Conn) (map[string]bool, error) {
	var m *protocol.Message
	for {
		var err error
		m, err = conn.Recv()
		if err != nil {
			return nil, err
		}
		// A keepalive frame can be in flight while the peer finishes its own
		// cluster exchange; it carries no state, so skip it rather than
		// failing the session on an unexpected type.
		if m.Type == protocol.MsgPing {
			continue
		}
		break
	}
	if m.Type == protocol.MsgClose {
		// A responder only closes at this point to decline the round
		// (see Serve's acquirePeerSession branch), which means it is UP and
		// already syncing with us. That is liveness, not a failure.
		reason := ""
		if m.Close != nil {
			reason = m.Close.Reason
		}
		if strings.Contains(reason, "another sync round") {
			return nil, ErrPeerBusy
		}
		return nil, fmt.Errorf("peer closed before the cluster exchange: %s", reason)
	}
	if m.Type != protocol.MsgClusterConfig || m.Cluster == nil {
		return nil, fmt.Errorf("expected cluster config, got %v", m.Type)
	}
	out := map[string]bool{}
	for _, f := range m.Cluster.Folders {
		out[f.ID] = true
	}
	return out, nil
}

// indexSnapshot remembers the index state sent for one folder during an
// session, so it can be persisted once the session completes successfully.
type indexSnapshot struct {
	folder  string
	indexID string
	maxSeq  int64
}

// sessionValid reports whether a persisted "peer already has this index up
// to maxSeq" marker may be trusted for a delta. The marker lives in OUR
// index DB and records the state of the PEER's in-memory view of our
// files. That view is wiped whenever the PEER's process restarts — our own
// restart does not touch it. The marker therefore stores the peer's
// session id (the random per-process id the peer advertised in Hello); a
// delta is only correct while the peer is still in that session. A
// mismatch (peer restarted, or a legacy marker with no session id) forces
// a full re-exchange instead of an empty delta that would merge into the
// peer's now-empty view and leave every local file flagged as "pending
// upload" (the phantom 0/3).
func (n *Node) sessionValid(storedPeerSession, livePeerSession string) bool {
	return livePeerSession != "" && storedPeerSession == livePeerSession
}

// sendIndexes sends this node's view of each folder to the peer, using a
// delta when safe: if we have already told this peer about this exact index
// generation up to some max sequence, only entries newer than that are
// sent; otherwise the full index is sent. The returned snapshots record the
// state actually transmitted and must be persisted only if the whole
// session succeeds (see recordPeerIndex).
// indexChunkSize caps the entries per IndexMsg frame so no single frame
// approaches the protocol's maxMessageSize, even for folders with millions
// of files. It is a variable so tests can force chunking with small folders.
var indexChunkSize = 4096

func (n *Node) sendIndexes(conn *transfer.Conn, folders []string, peerID uint64) ([]indexSnapshot, error) {
	// The peer's live session id, advertised in its Hello. A stored marker
	// is only a valid delta basis if the peer is still in the session the
	// marker was recorded under (its in-memory view survives only for the
	// life of that process).
	livePeerSession := conn.PeerSession
	snaps := make([]indexSnapshot, 0, len(folders))
	for _, id := range folders {
		f := n.Folders[id]
		indexID, err := f.Ix.IndexID()
		if err != nil {
			return nil, err
		}
		maxSeq := f.Ix.MaxSeq()
		// Same generation we already told this peer about, and the peer is
		// still in the session it was told in: delta only.
		var (
			delta      bool
			deltaAfter int64
		)
		if peerIndexID, peerMaxSeq, storedPeerSession, ok, err := f.Ix.GetPeerIndex(peerID); err != nil {
			return nil, err
		} else if ok && peerIndexID == indexID && n.sessionValid(storedPeerSession, livePeerSession) {
			delta, deltaAfter = true, peerMaxSeq
		}

		if conn.PeerProtocol >= 1 {
			// Stream the index in frames AS IT IS READ. The old code collected
			// every entry of the folder into one []FileMessage first and then
			// chunked it — for Assets (1.06M entries, each with its block
			// hashes) that is the whole index resident at once. Measured
			// 2026-12-22 14:39:46Z: the 8 GiB daemon (cgroup OOM-killed,
			// 8.27 GB anon-rss) died ~12 s into its first index exchange with
			// NAS-02 after Assets was unpaused. One frame (indexChunkSize
			// entries) is live at a time; the final frame is ALWAYS sent
			// (possibly empty — the receiver treats it as "whole index in
			// hand" and the empty-folder case relies on it).
			chunk := make([]protocol.FileMessage, 0, indexChunkSize)
			sent := 0
			flush := func(final bool) error {
				fm := &protocol.IndexMsg{
					Folder: id, Files: chunk, Update: delta,
					IndexID: indexID, MaxSeq: maxSeq, Final: final,
				}
				if err := conn.Send(&protocol.Message{Type: protocol.MsgIndex, Index: fm}); err != nil {
					return err
				}
				sent += len(chunk)
				chunk = make([]protocol.FileMessage, 0, indexChunkSize)
				return nil
			}
			visit := func(fi *index.FileInfo) error {
				chunk = append(chunk, toFileMessage(fi))
				if len(chunk) >= indexChunkSize {
					return flush(false)
				}
				return nil
			}
			var lerr error
			if delta {
				lerr = f.Ix.ListAfter(deltaAfter, visit)
			} else {
				lerr = f.Ix.ListAll(visit)
			}
			if lerr != nil {
				return nil, lerr
			}
			if err := flush(true); err != nil {
				return nil, err
			}
			n.SentEntries.Add(int64(sent))
			snaps = append(snaps, indexSnapshot{folder: id, indexID: indexID, maxSeq: maxSeq})
			continue
		}

		// A revision-0 peer sweeps its view on EVERY full frame, so it must
		// receive the whole folder in one frame (the legacy behaviour, capped
		// by maxMessageSize).
		var files []protocol.FileMessage
		visit := func(fi *index.FileInfo) error {
			files = append(files, toFileMessage(fi))
			return nil
		}
		var lerr error
		if delta {
			lerr = f.Ix.ListAfter(deltaAfter, visit)
		} else {
			lerr = f.Ix.ListAll(visit)
		}
		if lerr != nil {
			return nil, lerr
		}
		n.SentEntries.Add(int64(len(files)))
		if err := conn.Send(&protocol.Message{Type: protocol.MsgIndex, Index: &protocol.IndexMsg{
			Folder: id, Files: files, Update: delta, IndexID: indexID, MaxSeq: maxSeq, Final: true,
		}}); err != nil {
			return nil, err
		}
		snaps = append(snaps, indexSnapshot{folder: id, indexID: indexID, maxSeq: maxSeq})
	}
	return snaps, nil
}

// recordPeerIndex persists the index state transmitted to peerID for each
// folder. It is called only after a session completed end-to-end, so a
// dropped session never advances the marker past what the peer received.
// The marker stores the PEER's live session id (conn.PeerSession): that is
// the lifetime of the peer's in-memory view this marker describes.
func (n *Node) recordPeerIndex(peerID uint64, conn *transfer.Conn, snaps []indexSnapshot) error {
	for _, s := range snaps {
		f, ok := n.Folders[s.folder]
		if !ok {
			continue
		}
		if err := f.Ix.SetPeerIndex(peerID, s.indexID, s.maxSeq, conn.PeerSession); err != nil {
			return err
		}
		// Mirror the marker in memory: PendingBasisState runs on every
		// /api/status poll and must not query SQL (nor hold the engine lock
		// across a query) to answer "has this peer been sent everything?".
		if f.Engine != nil {
			f.Engine.NoteIndexSent(peerID, s.maxSeq)
		}
	}
	return nil
}

// recvFullIndexes reads full Index messages for every shared folder. A
// folder's index may arrive in several frames (chunked index exchange):
// the first frame replaces the peer view, the final frame completes it, and
// frames in between append without sweeping.
func (n *Node) recvFullIndexes(conn *transfer.Conn, folders []string) error {
	remaining := map[string]bool{}
	for _, id := range folders {
		remaining[id] = true
	}
	streaming := map[string]bool{}
	for len(remaining) > 0 {
		m, err := conn.Recv()
		if err != nil {
			return err
		}
		switch m.Type {
		case protocol.MsgIndex:
			if m.Index == nil || !remaining[m.Index.Folder] {
				continue
			}
			if err := n.mergeIndex(conn, m.Index, streaming); err != nil {
				return err
			}
			if m.Index.Final {
				// Confirm receipt so the sender can record its delta marker
				// now instead of at session end: a round that dies during the
				// transfer was forcing the next one to re-send a million
				// entries (measured: 2.1M change records per retry).
				if err := n.ackIndex(conn, m.Index); err != nil {
					return err
				}
				delete(remaining, m.Index.Folder)
				delete(streaming, m.Index.Folder)
			} else {
				streaming[m.Index.Folder] = true
			}
		case protocol.MsgClose:
			return fmt.Errorf("peer closed during index exchange")
		case protocol.MsgIndexAck:
			// The peer confirmed our index while we are still receiving
			// theirs: record it now (it can arrive before this loop ends,
			// because both sides send before they receive).
			n.noteIndexAck(conn, m.IndexAck)
		case protocol.MsgPing:
			// Keepalive liveness frame: ignored, never an error (see the
			// keepalive note above SyncOnce).
		default:
			// tolerate progress/ping interleaved
		}
	}
	return nil
}

// mergeIndex merges one Index frame into the local peer view. streaming is
// the set of folders currently mid-exchange (chunked index); it is nil
// outside the full-index exchange, where every index frame is complete on
// its own.
func (n *Node) mergeIndex(conn *transfer.Conn, msg *protocol.IndexMsg, streaming map[string]bool) error {
	f, ok := n.Folders[msg.Folder]
	if !ok {
		return nil
	}
	files := make([]*index.FileInfo, 0, len(msg.Files))
	for i := range msg.Files {
		files = append(files, fromFileMessage(&msg.Files[i]))
	}
	if streaming != nil {
		if streaming[msg.Folder] {
			// A non-final frame of a chunked exchange: append to the view
			// established by the folder's first frame.
			f.Engine.SetPeerIndexAppend(conn.PeerID, files)
		} else if msg.Update {
			// First frame of a DELTA send: the named entries only, and the
			// view stays authoritative (it was not rebuilt).
			f.Engine.SetPeerIndex(conn.PeerID, files, true)
		} else {
			// First frame of a FULL send: the view is replaced as the chunks
			// arrive, so from here until the FINAL frame it is a PREFIX of the
			// peer's index. Mark it, or an exchange that dies mid-stream
			// leaves a truncated view whose every missing entry reads as
			// "the peer still needs this from me" (pending ↑ 30,000 on the
			// live pair, with both trees identical).
			f.Engine.BeginPeerViewExchange(conn.PeerID)
			f.Engine.SetPeerIndex(conn.PeerID, files, false)
		}
		if msg.Final {
			// The peer's whole index is now in hand: the view is truth again.
			f.Engine.EndPeerViewExchange(conn.PeerID)
		}
		return nil
	}
	// Self-contained frame (index updates during the pull/serve phase, or a
	// legacy single-frame exchange).
	f.Engine.SetPeerIndex(conn.PeerID, files, msg.Update)
	return nil
}

// protocolIndexAck is the protocol revision that introduced MsgIndexAck.
const protocolIndexAck = 3

// ackIndex confirms that a folder's index has been merged, up to the given
// generation and sequence. Sent only to a peer that advertised the revision;
// an older peer keeps the end-of-session marker it already relies on.
func (n *Node) ackIndex(conn *transfer.Conn, msg *protocol.IndexMsg) error {
	if conn.PeerProtocol < protocolIndexAck {
		return nil
	}
	return conn.Send(&protocol.Message{Type: protocol.MsgIndexAck, IndexAck: &protocol.IndexAckMsg{
		Folder:  msg.Folder,
		IndexID: msg.IndexID,
		MaxSeq:  msg.MaxSeq,
	}})
}

// noteIndexAck records the peer's confirmation that it holds our index. It only
// moves the marker for the generation we are actually on: a stale ack (the
// index was rebuilt since) must not claim the peer has entries it never saw.
// The marker is what stops every retry from re-streaming the whole folder, so
// it is recorded as soon as the peer has the data rather than at session end.
func (n *Node) noteIndexAck(conn *transfer.Conn, ack *protocol.IndexAckMsg) {
	if ack == nil {
		return
	}
	f, ok := n.lookupFolder(ack.Folder)
	if !ok || f.Ix == nil {
		return
	}
	id, err := f.Ix.IndexID()
	if err != nil || id != ack.IndexID {
		return
	}
	if err := f.Ix.SetPeerIndex(conn.PeerID, ack.IndexID, ack.MaxSeq, conn.PeerSession); err != nil {
		return
	}
	if f.Engine != nil {
		f.Engine.NoteIndexSent(conn.PeerID, ack.MaxSeq)
	}
}

// markRound tells every folder a session covers that a round with peerID has
// started (begin=true) or finished. It is the freshness evidence the pending
// gate needs (see sync.Engine.PendingBasisState): while a round is in flight,
// what we know about the peer is "as of round start", not unknown. Measured
// failure it prevents: a 74-minute sync round made EVERY folder on both nodes
// report "awaiting sync" for its whole duration, idle in-sync folders included,
// because the only freshness rule was a flat 90-second view age.
func (n *Node) markRound(peerID uint64, folders []string, begin bool) {
	for _, id := range folders {
		f, ok := n.lookupFolder(id)
		if !ok || f.Engine == nil {
			continue
		}
		if begin {
			// Read the delta marker BEFORE the exchange: its presence means a
			// previous session completed, which checkMassChange needs to tell
			// a first sync from a change after a prior one.
			prior := false
			if _, _, _, ok, err := f.Ix.GetPeerIndex(peerID); err == nil && ok {
				prior = true
			}
			f.Engine.BeginRoundWithPrior(peerID, prior)
		} else {
			f.Engine.EndRound(peerID)
		}
	}
}

// folderTurn is one folder's remaining pull work inside a peer's round: the
// names still to pull, and how far down that list the folder has got. The round
// visits every entry that still has work, one bounded turn at a time (see the
// turn note in pull_batch.go).
type folderTurn struct {
	id    string
	f     *Folder
	names []string
	next  int
}

// pullAll pulls everything this device is missing, from the peer on the other
// end of conn.
//
// It plans every folder first (deletions, moves, joins, and its pending list),
// then pulls in ROUND-ROBIN turns: one bounded turn per folder per pass, instead
// of running each folder's batch to completion before the next folder is
// touched. The session slot, the one-round-per-peer rule and everything inside a
// turn are unchanged — this is fairness INSIDE the round, because separate
// folders are separate syncs and one folder must never be waiting for another to
// finish before it starts or gives information. Measured before this: on a
// peer-wide round the biggest folder held the only session for its whole
// transfer, so a three-file folder's files moved only when the big one drained.
func (n *Node) pullAll(conn *transfer.Conn, folders []string) error {
	// A stable visit order. The folders arrive in map order (sharedFolders), and
	// an order that changes every round would make the fairness — and any
	// diagnosis of it — depend on chance.
	order := append([]string(nil), folders...)
	sort.Strings(order)
	turns := make([]*folderTurn, 0, len(order))
	for _, id := range order {
		t, err := n.planFolderPull(conn, id)
		if err != nil {
			return err
		}
		if t != nil {
			turns = append(turns, t)
		}
	}
	for {
		progressed := false
		for _, t := range turns {
			if t.next >= len(t.names) {
				continue
			}
			progressed = true
			consumed, err := n.pullFolderTurn(conn, t.f, t.names[t.next:])
			if err != nil {
				return err
			}
			if consumed <= 0 {
				// Structurally impossible (a turn always starts at least one
				// name), and a silent no-op here would be a round that never
				// ends: surface it as a retried round instead.
				return fmt.Errorf("folder %s: a pull turn started no work with %d file(s) left; this is a bug, the round is retried",
					t.id, len(t.names)-t.next)
			}
			t.next += consumed
		}
		if !progressed {
			return nil
		}
	}
}

// planFolderPull runs one folder's pre-transfer phase and returns the work left
// for its turns, or nil when the folder has nothing to pull (paused, or already
// converged). Everything here is index work on THIS folder: nothing it does
// depends on, or waits for, another folder.
func (n *Node) planFolderPull(conn *transfer.Conn, id string) (*folderTurn, error) {
	f := n.Folders[id]

	// Live file count and the peer's pending deletions are read BEFORE
	// any move is applied: a peer move whose source this device owns is
	// itself a pending deletion (the peer tombstoned it), so one number
	// covers both the plain deletions and the moves this device will
	// release — exactly the "folder renamed out of my gate" case.
	// Time ONLY the two O(index) calls below: between them we plan and apply
	// moves, which is real work, not the setup cost this metric is about.
	computeStart := time.Now()
	dels, err := f.Engine.PendingDeletions()
	if err != nil {
		return nil, err
	}
	computeNs := time.Since(computeStart)
	// One pass over the index yields both numbers the guard needs: the live
	// count and the deletion count WEIGHTED by subtrees. A directory
	// tombstone is one name but it takes its whole subtree with it, so an
	// unweighted count would wave through "the peer deleted one directory"
	// even when a thousand local files go with it.
	live, delCount := deletionWeight(f, dels)

	// Deletion guard, soft: an over-threshold delete pass GOES THROUGH
	// (peers delete their copies exactly as before), but this device keeps
	// its own copies in the hold area instead of unlinking them, so the
	// operator has an undo window. Below the threshold nothing changes: a
	// plain delete.
	pct, files := f.Cfg.DeleteGuard()
	softHold := guardBlocksDeletes(live, delCount, pct, files)
	if softHold && n.DeleteGuardTripped(id) {
		// The blocked-until-applied flow is gone; clear any leftover.
		n.clearDeletionGuard(id)
	}

	// Same-content move/rename detection: paths this peer deleted that
	// pair one-to-one with paths it added of identical content are
	// applied as local renames — no transfer, and (because the moved
	// paths are no longer pending after the index update) they are
	// naturally excluded from the deletion guard and mass-change signal
	// below. A move that fails to apply (source changed, target
	// appeared, I/O error) stays in the normal pull+delete path.
	moves, err := f.Engine.PlanMoves(conn.PeerID)
	if err != nil {
		return nil, err
	}
	var applied, released []syncpkg.Move
	held := 0
	for _, m := range moves {
		var err error
		if softHold {
			// A released move is a local deletion; preserve the copy.
			err = f.Engine.ApplyMovePreserving(m)
		} else {
			err = f.Engine.ApplyMove(m)
		}
		switch {
		case err == nil:
			applied = append(applied, m)
		case errors.Is(err, syncpkg.ErrMoveReleased):
			// The move's destination is outside THIS device's include
			// gate: the local copy was released instead of adopted. Not
			// a failure — the peer that holds the content keeps it.
			released = append(released, m)
			if softHold {
				held++
			}
		default:
			n.Logf("folder %s: move %s -> %s skipped (%v); falling back to pull+delete", id, m.From, m.To, err)
		}
	}
	if len(applied) > 0 {
		n.emitMoves(id, applied, conn.PeerID)
	}
	if len(released) > 0 {
		n.emitReleases(id, released)
	}

	// Identical content is ONE value, not two concurrent branches. Two
	// devices that each independently added the same file (the normal way a
	// user seeds a pair) hold concurrent vectors forever unless they are
	// joined, and the first one-sided edit then looks concurrent with
	// different content — a conflict copy for a file only one device ever
	// touched. Join here, before anything is planned, so the exchange below
	// sees one vector that dominates both seeds. Metadata only: no content
	// is read, written or emitted as an event, and a genuine concurrent
	// edit (different bytes) is left alone.
	if joined, jerr := f.Engine.JoinIdentical(); jerr != nil {
		// Never abort the round over bookkeeping: the pair still converges
		// the old way (a conflict copy is always acceptable, a lost update
		// never is).
		n.Logf("folder %s: join identical versions: %v", id, jerr)
	} else if joined > 0 {
		n.Logf("folder %s: joined the version vector of %d byte-identical file(s) with %s",
			id, joined, conn.PeerName)
	}

	if f.TransfersPaused() {
		// Transfers paused for this folder: scanning continues (so the index
		// stays current and resuming needs no re-walk), but no blocks are
		// requested, sent, or applied. Skipping is not a failure — the peer is
		// not pushed into backoff.
		return nil, nil
	}
	needsStart := time.Now()
	needs, err := f.Engine.NeedPulls()
	if err != nil {
		return nil, err
	}
	computeNs += time.Since(needsStart)
	// A big pending-upload count beside two trees that look identical means
	// the PEER's stored view is stale or partial, not that files are owed
	// (see peerview_exchange.go). Log the shape once per round so the next
	// occurrence is identifiable instead of mysterious.
	if up := int(f.Engine.Stats.PendingUpCount.Load()); up >= 1000 && live > 0 && up*10 > live {
		n.Logf("folder %s: peer %s is believed to need %d of %d local file(s) while its stored view holds %d entries - a stale or partial view, not transfer work",
			id, conn.PeerName, up, live, f.Engine.PeerCount(conn.PeerID))
	}
	f.Engine.Stats.PendingComputeMs.Store(computeNs.Milliseconds())

	if softHold {
		// Apply the deletions as soft deletions (copy held), then keep
		// them out of the normal pull path: they are already applied.
		appliedHeld, err := n.applyHeldDeletions(f, dels, conn.PeerID)
		if err != nil {
			return nil, err
		}
		held += appliedHeld
		delSet := make(map[string]bool, len(dels))
		for _, d := range dels {
			delSet[d] = true
		}
		filtered := needs[:0]
		for _, name := range needs {
			if !delSet[name] {
				filtered = append(filtered, name)
			}
		}
		needs = filtered
		if held > 0 {
			n.recordHeldDeletions(id, held)
		}
	} else if len(dels) == 0 && n.DeleteGuardTripped(id) {
		// The peer's deletions are no longer pending: the guard can
		// stand down and its error event clears.
		n.clearDeletionGuard(id)
	}
	// Apply the plain deletions HERE, as one index transaction, instead of
	// letting the pull batch apply them one name at a time: each per-file apply
	// is its own WAL commit (~8-11 s on this index), which made a 500-file
	// delete take 90 minutes. Names already tombstoned are skipped, so the
	// batch's own delete branch stays a cheap no-op if it ever sees one again.
	if !softHold && len(dels) > 0 {
		if applied, derr := f.Engine.ApplyDeletions(dels, conn.PeerID); derr != nil {
			n.Logf("folder %s: applying %d deletion(s): %v", id, len(dels), derr)
		} else if applied > 0 {
			n.Logf("folder %s: applied %d deletion(s) in one transaction", id, applied)
		}
	}

	// Mass-change signal (non-blocking): a session that rewrites most
	// of the folder after a prior completed sync is a heads-up (rename /
	// format shift / migration), never a silent surprise.
	if !softHold {
		n.checkMassChange(id, len(needs), live, conn.PeerID)
	}

	// Nothing left to pull and no pending deletions: the folder is converged
	// with this peer, so a mass-change heads-up has served its purpose.
	if len(needs) == 0 && len(dels) == 0 {
		n.settleMassChange(id)
		return nil, nil
	}
	if len(needs) == 0 {
		// Deletion work only: it has just been applied above (plain or held),
		// and there is nothing to transfer, so this folder needs no turn.
		return nil, nil
	}

	// A pull whose content this device already holds byte-identically (the
	// other half of a rename that arrived first, as an ADD, before its
	// deletion was advertised) is committed from the local copy instead of
	// the network. The round has just applied its moves/deletions, so the
	// content-key map is (re)built from the index as it stands now.
	f.Engine.ResetLocalReuse()
	// Pull order (config pull_order, default "smallest"): small files finish
	// first, so a large backlog feels responsive and a failed round loses
	// less work. Sizes come from the peer's in-memory view (one map lookup
	// per name), never from a second index walk. Turns consume this list from
	// the front, so the ordering also decides which files a folder's FIRST
	// turn gets.
	needs = n.orderPulls(f, conn.PeerID, needs)
	// Publish the round's denominator for status: files and bytes this round
	// set out to move. Without it, a round that runs for hours (a million-file
	// folder) shows the round-start pending snapshot — 0 on both nodes while
	// files move — because the refresher deliberately stays out of a live round.
	roundBytes := int64(0)
	sizes := f.Engine.PeerSizes(conn.PeerID, needs)
	for _, name := range needs {
		roundBytes += sizes[name]
	}
	f.Engine.BeginRoundWork(conn.PeerID, len(needs), roundBytes)
	return &folderTurn{id: id, f: f, names: needs}, nil
}

// applyHeldDeletions applies an over-threshold deletion pass received from a
// peer WITHOUT unlinking: each local copy is moved into the folder's hold area
// (.sfx-hold/<relative path>, original structure preserved) so the operator can
// undo it. The deletions themselves still apply — the index gets its tombstones
// and peers deleted their own copies already — the hold only preserves THIS
// device's bytes for the undo window. Returns how many copies were held.
// deleteApplyWorkers bounds how many held deletions run at once. The work is
// one filesystem move per file; four in flight keeps the array busy without
// flooding it, and the index still serialises its own writes.
const deleteApplyWorkers = 4

func (n *Node) applyHeldDeletions(f *Folder, names []string, peerID uint64) (int, error) {
	// One manifest write for the whole pass: the hold store used to rewrite and
	// fsync its entire manifest per held copy, which is quadratic in held files
	// and cost ~2 s per file on the array (a 14k backlog crawled for hours).
	if f.Hold != nil {
		f.Hold.BeginBatch()
		defer func() {
			if err := f.Hold.EndBatch(); err != nil {
				n.Logf("folder %s: hold manifest: %v", f.Cfg.ID, err)
			}
		}()
	}
	// Directory tombstones stay serial: they recurse into their own children, and
	// two goroutines walking one subtree would race on the same paths. Files are
	// independent, so they go through a small pool. The hold move is
	// filesystem-bound and the store no longer serialises it behind one mutex,
	// which is what capped a mass deletion at a couple of files a second.
	dirs := make([]string, 0, len(names))
	files := make([]string, 0, len(names))
	if infos, err := f.Ix.GetMany(names); err == nil {
		for _, name := range names {
			if fi := infos[name]; fi != nil && fi.Type == index.TypeDirectory {
				dirs = append(dirs, name)
				continue
			}
			files = append(files, name)
		}
	} else {
		files = append(files, names...)
	}
	var heldCount int64
	apply := func(name string) {
		ok, err := f.Engine.ApplyDeletionHeld(name, peerID)
		if err != nil {
			n.reportProblem(f.Cfg.ID, name, err)
			n.Logf("folder %s: held deletion %s: %v", f.Cfg.ID, name, err)
			return
		}
		n.clearProblem(f.Cfg.ID, name)
		if ok {
			atomic.AddInt64(&heldCount, 1)
		}
	}
	for _, name := range dirs {
		apply(name)
	}
	var wg sync.WaitGroup
	sem := make(chan struct{}, deleteApplyWorkers)
	for _, name := range files {
		wg.Add(1)
		sem <- struct{}{}
		go func(name string) {
			defer wg.Done()
			defer func() { <-sem }()
			apply(name)
		}(name)
	}
	wg.Wait()
	return int(heldCount), nil
}

// recordHeldDeletions logs a soft deletion pass to the event history: copies
// were parked in the hold area rather than removed, and the operator must be
// able to see that (and where to restore them from).
func (n *Node) recordHeldDeletions(id string, held int) {
	if n.Events == nil || held == 0 {
		return
	}
	n.recordEvent(&events.Event{
		TS: time.Now(), Folder: id, Category: events.CatSystem, Severity: events.SevInfo,
		Reason: fmt.Sprintf("held %d deleted file(s) instead of unlinking them (%s undo window; restore or delete them in the folder panel)",
			held, hold.MaxAge),
	})
}

// pullWindowSize is how many block requests ONE file keeps in flight. Each
// outstanding request costs one block of memory on both sides (256 KB for a
// large file), so 8 is a couple of megabytes — enough to hide a 20-40 ms round
// trip without turning a slow peer into a memory problem. With up to
// pull_concurrency files in flight at once (see pull_batch.go) the per-peer
// budget is pull_concurrency x pullWindowSize blocks: 32 by default, 64 at the
// hard cap.
const pullWindowSize = 8

// serveWorkers is how many block requests the responder answers at once. The
// disk read dominates a request (~47 ms per 128 KiB block on shfs), so serving
// one at a time bounded a peer at blockSize/serviceTime regardless of how deep
// its pipeline was. Four keeps the array busy without turning one peer into an
// unbounded read queue; memory is at most serveWorkers blocks in flight (4 x
// 16 MiB at the ceiling, 4 x 1 MiB for ordinary large files).
var serveWorkers = 4

// serveAdmissionTimeout bounds how long the serve READ LOOP waits for a free
// worker before it refuses that one request. Refusing is cheap and retryable
// (RespGeneric); blocking in admission is not — with every worker parked in a
// slow read the loop would neither read nor answer anything, which is the
// wedged-session half of the live deadlock. Short on purpose: an operator would
// rather see one file retried than the whole peer frozen.
var serveAdmissionTimeout = 5 * time.Second

// reqName names the file of a block request for a log line (requests that
// arrived malformed carry no name and must not deref).
func reqName(req *protocol.Request) string {
	if req == nil {
		return "a malformed request"
	}
	return req.Name
}

// serveWorkerHook observes pool occupancy in tests (+1 entering a serve, -1
// leaving). Nil in production.
var serveWorkerHook func(delta int)

// sendIndexUpdate pushes the current local entry for name to the peer.
func (n *Node) sendIndexUpdate(conn *transfer.Conn, folderID, name string) error {
	f, ok := n.Folders[folderID]
	if !ok {
		return nil
	}
	fi, ok, err := f.Ix.Get(name)
	if err != nil {
		return err
	}
	if !ok {
		return nil
	}
	msg := &protocol.IndexMsg{Folder: folderID, Update: true, Files: []protocol.FileMessage{toFileMessage(fi)}}
	return conn.Send(&protocol.Message{Type: protocol.MsgIndexUpdate, Index: msg})
}

// serveUntil answers block requests and merges index updates until it
// receives the terminal message type (MsgPhaseDone or MsgClose).
//
// Block requests are served by a small worker pool. The expensive part of a
// request is the disk read — measured ~47 ms for one 128 KiB block on shfs —
// so answering them one at a time capped a peer at blockSize/serviceTime
// (~2.7 MB/s with 128 KiB blocks, ~20 MB/s with 1 MiB blocks) no matter how
// deep its request pipeline was. Workers write through Conn.Send, which
// serializes frames, and responses carry request IDs, so out-of-order
// completion is exactly what the puller expects. The pool also throttles the
// read loop (backpressure), so a peer cannot make us hold unbounded buffers.
func (n *Node) serveUntil(conn *transfer.Conn, terminal protocol.MsgType) error {
	// A write that cannot complete means the peer is gone: the frame sits in a
	// send buffer nobody ACKs, and a serve worker blocked there makes the round
	// wait forever (the live 20-minute stall). Bound every send on this conn.
	conn.SetWriteTimeout(peerStallTimeout)
	defer conn.SetWriteTimeout(0)
	// This loop's budget is PROGRESS, not frames. The session stall
	// (transfer.Conn.SetStall) is re-armed by every frame that arrives, and the
	// keepalive goroutine keeps pinging every 20 s on its own, so a per-frame
	// budget can never run out while the peer is merely QUIET rather than dead:
	// a live round sat running:true for 74 minutes with bytes frozen and no
	// error on either side. Drive the read deadline from the last response we
	// actually finished instead, and give the session its budget back on exit.
	prevStall := conn.Stall()
	conn.SetStall(0)
	defer conn.SetStall(prevStall)

	slots := make(chan struct{}, serveWorkers)
	var wg sync.WaitGroup
	var sendMu sync.Mutex
	var sendErr error
	recordSendErr := func(err error) {
		sendMu.Lock()
		if sendErr == nil {
			sendErr = err
		}
		sendMu.Unlock()
	}
	inflightErr := func() error {
		sendMu.Lock()
		defer sendMu.Unlock()
		return sendErr
	}
	// lastProgress is when this side last finished real work for the peer: a
	// block response written, an index merged. Keepalive pings never move it.
	var lastProgress atomic.Int64
	lastProgress.Store(time.Now().UnixNano())
	markProgress := func() { lastProgress.Store(time.Now().UnixNano()) }
	// serving flips on the peer's first block request. Until then the peer may
	// be applying our index and planning its pulls, so silence gets the longer
	// indexExchangeGrace instead of the transfer progress budget.
	serving := false
	// pending names the files behind the requests still being answered, so a
	// stall can say WHICH file the peer is waiting on. Bounded by the pool
	// (serveWorkers entries), and cleaned by the worker that answers.
	var pendingMu sync.Mutex
	pending := make(map[uint64]string, serveWorkers)
	pendingNames := func() (names []string, total int) {
		pendingMu.Lock()
		seen := make(map[string]struct{}, len(pending))
		for _, name := range pending {
			if _, ok := seen[name]; ok {
				continue
			}
			seen[name] = struct{}{}
			names = append(names, name)
		}
		pendingMu.Unlock()
		sort.Strings(names)
		if len(names) > stallNameLimit {
			return names[:stallNameLimit], len(names)
		}
		return names, len(names)
	}
	// finish waits for the served blocks to be written before the caller closes
	// the connection underneath them.
	finish := func() error {
		wg.Wait()
		return inflightErr()
	}

	for {
		// A session that is serving a round must not wait forever on a peer that
		// vanished: a restart leaves a half-open socket, so no EOF arrives and
		// Recv blocks with the round marked running and nothing moving (measured
		// live: a folder stalled at 2 files left with sync_running=1 for 20+
		// minutes). Idle sessions keep waiting — only an active round is armed.
		// The deadline is lastProgress+window, never "now"+window: a ping that
		// returns from Recv must not buy the peer another full window.
		if n.SyncRunning() {
			budget := peerStallTimeout
			if !serving {
				budget = indexExchangeGrace
			}
			d := time.Unix(0, lastProgress.Load()).Add(budget)
			if !d.After(time.Now()) {
				d = time.Now()
			}
			_ = conn.SetReadDeadline(d)
		} else {
			_ = conn.SetReadDeadline(time.Time{})
		}
		m, err := conn.Recv()
		_ = conn.SetReadDeadline(time.Time{})
		if err != nil {
			if isTimeout(err) {
				// Deliberately NOT finish(): a worker parked in a slow disk read
				// is what stopped the progress in the first place, and waiting
				// for it would hold this session (and the peer's single slot)
				// for as long as that read takes. The caller closes the conn, so
				// a worker that wakes later just fails its Send.
				budget := peerStallTimeout
				if !serving {
					budget = indexExchangeGrace
				}
				names, total := pendingNames()
				where := "the peer asked for no file"
				if len(names) > 0 {
					where = strings.Join(names, ", ")
					if total > len(names) {
						where += fmt.Sprintf(" …and %d more", total-len(names))
					}
				}
				return fmt.Errorf("peer sent nothing for %s while serving %d request(s) (%s): %w",
					budget, total, where, err)
			}
			_ = finish()
			return err
		}
		if err := inflightErr(); err != nil {
			_ = finish()
			return err
		}
		switch m.Type {
		case protocol.MsgRequest:
			serving = true
			// Admission must never block the read loop. `slots <- struct{}{}`
			// with a full pool waits for a worker to finish, and when every
			// worker is stuck in a slow read that wait is unbounded: the loop
			// then answers nothing, reads nothing, and the peer's round wedges
			// with no error anywhere. Degrade to a retryable per-request
			// refusal instead (RespGeneric: the puller skips the file and
			// retries next round, and does NOT mark the peer offline).
			select {
			case slots <- struct{}{}:
			case <-time.After(serveAdmissionTimeout):
				resp := &protocol.Response{Code: protocol.RespGeneric}
				if m.Request != nil {
					resp.ID = m.Request.ID
				}
				if err := conn.Send(&protocol.Message{Type: protocol.MsgResponse, Response: resp}); err != nil {
					recordSendErr(err)
					_ = finish()
					return err
				}
				n.Logf("serve pool busy for %s: refused the request (retryable); the peer will retry next round",
					reqName(m.Request))
				continue
			}
			if m.Request != nil {
				pendingMu.Lock()
				pending[m.Request.ID] = m.Request.Name
				pendingMu.Unlock()
			}
			wg.Add(1)
			go func(req *protocol.Request) {
				defer wg.Done()
				defer func() { <-slots }()
				if serveWorkerHook != nil {
					// Read the hook ONCE: a test that clears it while this
					// worker is still parked must not turn the deferred -1 into
					// a nil call.
					hook := serveWorkerHook
					hook(1)
					defer hook(-1)
				}
				resp := n.serveBlock(req)
				if err := conn.Send(&protocol.Message{Type: protocol.MsgResponse, Response: resp}); err != nil {
					recordSendErr(err)
				} else {
					markProgress()
				}
				if req != nil {
					pendingMu.Lock()
					delete(pending, req.ID)
					pendingMu.Unlock()
				}
			}(m.Request)
		case protocol.MsgIndex, protocol.MsgIndexUpdate:
			if m.Index != nil {
				if err := n.mergeIndex(conn, m.Index, nil); err != nil {
					_ = finish()
					return err
				}
				markProgress()
			}
		case terminal:
			// The phase is over: every response already in flight must reach
			// the peer before the caller closes the connection.
			return finish()
		case protocol.MsgPing:
			// Keepalive liveness frame: ignored, never an error (see the
			// keepalive note above SyncOnce).
		case protocol.MsgEvent:
			// The peer's open unsynced set for one folder (protocol rev
			// >= 2). It arrives just before its terminal Close and is
			// stored, never answered.
			n.storeEventMsg(conn.PeerID, m)
		case protocol.MsgIndexAck:
			// The peer merged our index (protocol rev >= 3): record the
			// delta marker now, so a session that dies later does not
			// force a full re-send next round.
			n.noteIndexAck(conn, m.IndexAck)
		default:
			// ignore pings/progress
		}
	}
}

// serveBlock reads one block from the local file for a peer request.
func (n *Node) serveBlock(req *protocol.Request) *protocol.Response {
	resp := &protocol.Response{ID: req.ID, Code: protocol.RespNoSuchFile}
	if req == nil {
		resp.Code = protocol.RespGeneric
		return resp
	}
	// Unknown folder still answers RespNoSuchFile (the puller reads that as
	// "already gone, converging delete"), so the lookup comes first.
	f, ok := n.Folders[req.Folder]
	if !ok {
		return resp
	}
	if f.TransfersPaused() {
		// Transfers paused here: serve nothing, so a peer cannot pull this
		// folder while the operator has stopped data movement. The peer treats
		// this as a retryable failure and does not mark us offline.
		n.Logf("block request for %s refused: transfers paused on this device", req.Name)
		resp.Code = protocol.RespGeneric
		return resp
	}
	// Bounds before allocation: Size and Offset arrive from the peer, and a
	// request for a multi-gigabyte "block" would be a one-frame OOM kill of
	// the daemon (make([]byte, req.Size) further down). A legal block is never
	// larger than the largest block size and never starts before offset 0.
	if req.Size <= 0 || req.Size > hash.MaxBlockSize || req.Offset < 0 {
		resp.Code = protocol.RespGeneric
		return resp
	}
	// Stability gate: the source is still writing this file, so any block we
	// handed out would be a snapshot of a partial. Refuse it (reusing the
	// existing, previously unused code — no protocol change); the puller
	// treats that as "skip this file, retry next round".
	if f.Engine.InFlight(req.Name) {
		return &protocol.Response{ID: req.ID, Code: protocol.RespInvalidFile}
	}
	abs := filepath.Join(f.Root, filepath.FromSlash(req.Name))
	// One open per FILE, not per block: the cache revalidates the handle it
	// reuses (same file, same size/mtime), so a 512-block pull costs one open
	// instead of 512 FUSE round trips. See serve_cache.go.
	buf := make([]byte, req.Size)
	nn, err := n.serveCache.readBlock(abs, buf, req.Offset)
	if err != nil && os.IsNotExist(err) {
		return resp
	}
	if err != nil && err != io.EOF {
		resp.Code = protocol.RespGeneric
		return resp
	}
	if int64(nn) != int64(req.Size) {
		// The file changed/truncated under us: report unavailable so the
		// puller retries (graceful handling of busy files).
		resp.Code = protocol.RespNoSuchFile
		return resp
	}
	f.Engine.Stats.BytesUp.Add(int64(nn))
	resp.Code = protocol.RespNoError
	resp.Data = buf
	return resp
}

// keepaliveInterval is how often an active session writes a MsgPing (see
// startKeepalive). A variable so tests can shorten it; production value is
// transfer.KeepaliveInterval (20s) and it is deliberately not configurable.
var keepaliveInterval = transfer.KeepaliveInterval

// keepaliveStopGrace bounds how long stopping the keepalive waits for the ping
// goroutine. It is only ever inside a tiny frame write, so it stops at once;
// the bound exists so a goroutine stuck writing to a black-holed link can
// never block session teardown (the write fails and it exits on its own).
const keepaliveStopGrace = time.Second

// startKeepalive starts the session's ping sender and returns the function
// that stops it. Callers defer the returned stop, so the goroutine lives
// exactly as long as the session.
//
// A round reuses ONE connection for the whole folder exchange and its data
// phases (hashing, reading a big block) can be silent for minutes; that is
// long enough for a NAT middlebox on a CGNAT/Tailscale path to drop the idle
// flow, after which the next read returns a clean EOF and the round is
// abandoned. Pinging on both sides means whichever direction goes silent
// still refreshes the mapping. Ping frames go through transfer.Conn.Send, so
// they share the session's write mutex and can never interleave with a frame.
func startKeepalive(conn *transfer.Conn) (stop func()) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		conn.PingLoop(ctx, keepaliveInterval)
	}()
	return func() {
		cancel()
		select {
		case <-done:
		case <-time.After(keepaliveStopGrace):
		}
	}
}

// Note on incoming MsgPing: it is IGNORED, never answered. The wire envelope
// has no ping/pong discriminator (no Ping field on Message), so a reply would
// be indistinguishable from a ping and each side answering the other's answer
// would ping-pong forever. Receiving a ping is itself proof the link is alive,
// which is all the sender needs, so every read path tolerates it explicitly:
// recvCluster skips it, and the data-phase loops (recvFullIndexes, pullOne,
// serveUntil) ignore it instead of failing the session.

// indexExchangeGrace bounds how long a serve phase waits for the peer's FIRST
// block request before the normal progress budget applies. The initiator may
// legitimately spend minutes between receiving our index and asking for a block:
// it has to apply a million rows, then plan its pull list against them, and only
// then does the first request arrive. That silence is not a stalled transfer.
//
// Measured live (Tower, 1.06M files, 0.1.150): the 2-minute progress budget
// killed the session while Tower was still applying NAS's index and planning its
// 1,629 pulls — "peer sent nothing for 2m0s while serving 0 request(s)" — so the
// round never reached the transfer, and (because the sent marker only advances
// when a session completes) the next round re-sent the whole index. A variable
// so tests can shorten it.
var indexExchangeGrace = 10 * time.Minute

// sessionStall bounds every read of a session, from the handshake on. A peer
// that accepts TCP and then goes silent never delivers a FIN: the caller sits
// in the handshake holding the per-peer session slot, so no further round can
// start and the link reports "connected: false" with nothing moving. Measured
// live as nine minutes of exactly that. Five minutes is far longer than any
// legitimate quiet stretch inside a session, and short enough that a dead peer
// is noticed while the operator is still looking at the screen.
const sessionStall = 5 * time.Minute

// SyncOnce performs a full exchange as the INITIATOR over one connection,
// carrying every folder this peer and we share.
//
// It is the raw session primitive, so it does NOT take a session slot: the
// caller owns the (peer, folder) slots for the folders the exchange covers.
// SyncWithPeer takes one slot per folder session; Serve takes its own on the
// responder side; the tests drive SyncOnce directly as "one round". Production
// outbound rounds use SyncOnceFolder (via SyncWithPeer) so that a session
// carries exactly one folder.
func (n *Node) SyncOnce(conn *transfer.Conn, expectedPeer uint64) (int, error) {
	return n.syncSession(conn, expectedPeer, nil)
}

// SyncOnceFolder performs one exchange carrying EXACTLY one folder: the cluster
// config advertises that folder only, so the peer's sharedFolders intersection
// is that folder and both directions cover it over this connection. The caller
// must already hold that folder's session slot (acquireFolderSession).
func (n *Node) SyncOnceFolder(conn *transfer.Conn, expectedPeer uint64, folder string) (int, error) {
	return n.syncSession(conn, expectedPeer, []string{folder})
}

// syncSession is the exchange itself. only == nil advertises every folder this
// peer may use (SyncOnce); otherwise the session is restricted to exactly the
// folders named, which is how a folder gets a session — and a transfer pipeline
// — of its own.
func (n *Node) syncSession(conn *transfer.Conn, expectedPeer uint64, only []string) (int, error) {
	conn.SetStall(sessionStall)
	defer conn.SetStall(0)
	peerFolders, stop, err := n.openSession(conn, expectedPeer, only)
	if err != nil {
		return 0, err
	}
	defer stop()
	return n.runSession(conn, peerFolders, only)
}

// openSession is the front half of a session: the Hello exchange, this side's
// cluster config, and the peer's. It is separated from runSession because that is
// where a dial becomes a VERDICT — the peer answered and told us what the session
// is about — which the outbound scheduler needs before the transfers start: a
// folder's long transfer must not hold the next scheduling decision.
//
// The caller owns conn.SetStall around both halves.
func (n *Node) openSession(conn *transfer.Conn, expectedPeer uint64, only []string) (map[string]bool, func(), error) {
	if _, _, err := n.handshake(conn, expectedPeer, true); err != nil {
		return nil, nil, err
	}
	if err := n.sendCluster(conn, n.clusterFolders(conn.PeerID, only)); err != nil {
		return nil, nil, err
	}
	peerFolders, err := n.recvCluster(conn)
	if err != nil {
		return nil, nil, err
	}
	// The cluster exchange is over, so the peer may now interleave pings and
	// the long data phases start: keep this connection warm.
	stop := startKeepalive(conn)
	n.recordPeerFolderSession(conn.PeerID, peerFolders, only != nil)
	return peerFolders, stop, nil
}

// runSession is the data half: indexes, our pull phase, and serving the peer's
// pull phase. peerFolders is what openSession received.
func (n *Node) runSession(conn *transfer.Conn, peerFolders map[string]bool, only []string) (int, error) {
	shared := intersectFolders(n.sharedFolders(peerFolders, conn.PeerID), only)
	// Slots are NOT taken here: the caller owns them. SyncWithPeer claims one
	// slot per folder session before it dials, and Serve claims the slots for the
	// folders the initiator advertised. SyncOnce is the raw primitive, used by
	// tests that deliberately run two directions at once, so it must not add a
	// second layer of exclusion on its own.
	// The round is in flight for these folders from here until this function
	// returns (see markRound): that is what makes a multi-minute drain
	// publishable instead of "awaiting sync".
	n.markRound(conn.PeerID, shared, true)
	defer n.markRound(conn.PeerID, shared, false)
	if len(shared) == 0 {
		// Nothing to exchange (a paused folder, or no overlap). Say goodbye and
		// return cleanly: the peer hangs up at the same moment, so a Send that
		// loses that race is NOT a peer failure — treating it as one would push
		// a perfectly healthy peer into backoff on every round with a paused
		// folder.
		if err := conn.Send(&protocol.Message{Type: protocol.MsgClose, Close: &protocol.Close{Reason: "no shared folders"}}); err != nil {
			n.Logf("session with %s: peer closed before the goodbye (no shared folders)", conn.PeerName)
		}
		return 0, nil
	}
	// We write our indexes, then read theirs.
	snaps, err := n.sendIndexes(conn, shared, conn.PeerID)
	if err != nil {
		return 0, err
	}
	if err := n.recvFullIndexes(conn, shared); err != nil {
		return 0, err
	}
	// Phase 1: we pull; the peer serves.
	if err := n.pullAll(conn, shared); err != nil {
		return 0, err
	}
	if err := conn.Send(&protocol.Message{Type: protocol.MsgPhaseDone}); err != nil {
		return 0, err
	}
	// Phase 2: we serve while the peer pulls. serveUntil also stores the
	// peer's unsynced-state announcements (MsgEvent), which it sends just
	// before its terminal Close.
	if err := n.serveUntil(conn, protocol.MsgClose); err != nil {
		return 0, err
	}
	// The exchange succeeded end-to-end: record what the peer now holds.
	if err := n.recordPeerIndex(conn.PeerID, conn, snaps); err != nil {
		return 0, err
	}
	n.markFoldersSynced(shared)
	// Tell the peer what we still have not synced (rev-2 peers only). The
	// reconciliation in markFoldersSynced has just run, so this is our
	// post-round state, and it goes after the serve phase because that is
	// where the peer's last pulls of our files land: only then is our own
	// upload backlog settled.
	if err := n.sendUnsyncedStates(conn, shared); err != nil {
		return 0, err
	}
	// Send our final Close; the responder acknowledges it before closing.
	if err := conn.Send(&protocol.Message{Type: protocol.MsgClose, Close: &protocol.Close{Reason: "done"}}); err != nil {
		return 0, err
	}
	return len(shared), nil
}

// markPeerReachable reports to the connection manager that an INBOUND session
// just proved the peer is up (see ConnManager.MarkReachable). synced says the
// round actually exchanged folder data, so the peer's last-sync display is not
// advanced by a peer that only dialled in with nothing shared.
func (n *Node) markPeerReachable(peerID uint64, synced bool) {
	if n.ConnMgr == nil || peerID == 0 {
		return
	}
	n.ConnMgr.MarkReachable(peerID, synced)
}

// Serve handles an inbound connection as the RESPONDER.
//
// The initiator's cluster config says which folders the session is about, so it
// is read BEFORE any slot is taken: a session carries one folder (several only
// from an old peer, whose cluster config is its whole list), the slots belong to
// exactly the folders it covers, and this side then advertises exactly those — so
// the intersection both ends compute is the same one-folder-per-session set.
//
// A folder whose slot is held (our own outbound round on it) is left out; if
// NOTHING is free the peer is answered with the existing Close{busy}, which it
// classifies as reachable-and-busy (ErrPeerBusy) rather than a failure. That
// decline happens on this goroutine, never on the accept loop.
func (n *Node) Serve(conn *transfer.Conn) error {
	conn.SetStall(sessionStall)
	defer conn.SetStall(0)
	if _, _, err := n.handshake(conn, 0, false); err != nil {
		return err
	}
	peerFolders, err := n.recvCluster(conn)
	if err != nil {
		return err
	}
	n.recordPeerFolderSession(conn.PeerID, peerFolders, true)
	candidates := n.sharedFolders(peerFolders, conn.PeerID)
	sort.Strings(candidates)
	covered, releases := n.claimSessionFolders(conn.PeerID, candidates)
	if len(covered) == 0 && len(candidates) > 0 {
		// Every folder it wants is already syncing with us (our own outbound
		// round on it, which exchanges BOTH directions). There is nothing to
		// queue for, so answer the busy Close at once instead of parking an idle
		// connection: the peer classifies it as reachable-and-busy and retries on
		// its next tick, and the accept loop never waits.
		n.Logf("inbound session from %s: a sync round on every folder it wants is still running; declining", conn.PeerName)
		return conn.Send(&protocol.Message{Type: protocol.MsgClose,
			Close: &protocol.Close{Reason: "another sync round with this peer is in progress"}})
	}
	defer releaseAll(releases)
	// Advertise exactly the folders this session covers: the peer's intersection
	// then yields exactly them, so both directions stay on this session's folder
	// and no other folder's work is dragged in.
	if err := n.sendCluster(conn, covered); err != nil {
		return err
	}
	// Cluster exchange done: the peer may interleave pings from here on, and
	// this side must keep the connection warm while it waits on the peer's
	// index and while it reads blocks from disk.
	stopKeepalive := startKeepalive(conn)
	defer stopKeepalive()
	shared := covered
	// Same as the initiator side: the round counts as in flight for these
	// folders for the whole session (see markRound).
	n.markRound(conn.PeerID, shared, true)
	defer n.markRound(conn.PeerID, shared, false)
	if len(shared) == 0 {
		// Same as the initiator side: no overlap is a clean no-op. A failed
		// goodbye (the peer hung up first) must not look like a sync failure.
		if err := conn.Send(&protocol.Message{Type: protocol.MsgClose, Close: &protocol.Close{Reason: "no shared folders"}}); err != nil {
			n.Logf("inbound session from %s: peer closed before the goodbye (no shared folders)", conn.PeerName)
		}
		// The peer dialled us and completed the cluster exchange: it is up.
		n.markPeerReachable(conn.PeerID, false)
		return nil
	}
	// We read their indexes first, then write ours.
	if err := n.recvFullIndexes(conn, shared); err != nil {
		return err
	}
	snaps, err := n.sendIndexes(conn, shared, conn.PeerID)
	if err != nil {
		return err
	}
	// Phase 1: serve the initiator's pulls until it signals phase-done.
	if err := n.serveUntil(conn, protocol.MsgPhaseDone); err != nil {
		return err
	}
	// Phase 2: we pull; the initiator serves.
	if err := n.pullAll(conn, shared); err != nil {
		return err
	}
	// Our pull phase is done, so our own unsynced set is final for this
	// round. Reconcile first: an event whose path converged in this round
	// must not be advertised as still outstanding, or the peer would show a
	// phantom for a whole round.
	for _, id := range shared {
		n.reconcileUnsynced(id)
	}
	// Announce it before the Close, which the initiator's serveUntil treats
	// as terminal (rev-2 peers only).
	if err := n.sendUnsyncedStates(conn, shared); err != nil {
		return err
	}
	if err := conn.Send(&protocol.Message{Type: protocol.MsgClose, Close: &protocol.Close{Reason: "done"}}); err != nil {
		return err
	}
	// A completed inbound round is as good a proof of the peer's liveness as a
	// completed outbound one, and the node that never wins the dial race only
	// ever sees this direction.
	n.markPeerReachable(conn.PeerID, true)
	// Wait for the initiator's final Close so we do not abort their write
	// by closing the socket underneath them. A rev-2 initiator sends its
	// unsynced-state announcements first, so this reads a small sequence:
	// MsgEvent (stored) ... then MsgClose. A rev-1 initiator sends Close
	// directly, which ends the loop at once. Old RESPONDERS never run this
	// loop at all — a new initiator only sends MsgEvent when the Hello
	// advertised rev >= 2, and an old responder advertises 1 — so no old
	// daemon is ever exposed to a frame it does not expect.
	//
	// By the time we get here the initiator has already closed the
	// connection, so a Recv error just means "done" and is intentionally
	// discarded, exactly as the single Recv it replaces did.
waitDone:
	for {
		m, err := conn.Recv()
		if err != nil {
			break
		}
		switch m.Type {
		case protocol.MsgEvent:
			n.storeEventMsg(conn.PeerID, m)
		case protocol.MsgClose:
			break waitDone
		case protocol.MsgPing:
			// Keepalive liveness frame: ignored, never an error.
		case protocol.MsgIndexAck:
			n.noteIndexAck(conn, m.IndexAck)
		default:
		}
	}
	// The exchange succeeded end-to-end: record what the peer now holds.
	if err := n.recordPeerIndex(conn.PeerID, conn, snaps); err != nil {
		return err
	}
	n.markFoldersSynced(shared)
	return nil
}

// markFoldersSynced updates per-folder stats after a successful session and
// reconciles the folder's stale "unsynced" attention events (see
// reconcileUnsynced): a round that completed end-to-end is exactly the
// moment we know what is and is not still outstanding.
func (n *Node) markFoldersSynced(folders []string) {
	now := time.Now().UnixNano()
	for _, id := range folders {
		if f, ok := n.lookupFolder(id); ok {
			f.Engine.Stats.Syncs.Add(1)
			f.Engine.Stats.LastSync.Store(now)
		}
		// A completed round is when a peer's confirmation of a rename that
		// moved content out of this device's gate becomes visible (its index
		// frames have just refreshed our view of it), so releases are
		// evaluated here.
		n.confirmGateReleases(id)
		n.reconcileUnsynced(id)
	}
}

// reconcileUnsynced auto-resolves open warn+ "unsynced" events for paths
// that are now verifiably in sync on this device. Without this a stale
// event outlives its condition: it is only ever resolved on the success
// path of pullOne, and a path that becomes identical on both sides WITHOUT
// a later pull (it was pulled and then modified locally, or the peer
// already had it) never reaches that path again, so the event stays open
// forever and keeps the attention badge red.
//
// A path is only resolved when it is honestly converged: it must still be
// a live index entry, must not be waiting on a peer in either direction,
// and must not be held back by the stability gate (a file still being
// written is excluded from NeedPulls, so it would otherwise look in sync).
//
// Locking: the folder map is only read through lookupFolder (which drops
// foldersMu immediately), then per-folder engine/index work runs without
// any node-level lock held; probMu is taken alone, briefly, never across a
// store call (see the probMu note above checkMassChange).
func (n *Node) reconcileUnsynced(id string) {
	if n.Events == nil {
		return
	}
	f, ok := n.lookupFolder(id)
	if !ok {
		return
	}
	evs, err := n.Events.Query(events.Filter{Folder: id, Category: events.CatUnsynced, OpenOnly: true})
	if err != nil {
		n.Logf("folder %s: reconcile unsynced: %v", id, err)
		return
	}
	if len(evs) == 0 {
		return
	}
	paths := make([]string, 0, len(evs))
	reasons := make(map[string]string, len(evs))
	seen := make(map[string]bool, len(evs))
	for _, e := range evs {
		if e.Path == "" || seen[e.Path] {
			continue
		}
		seen[e.Path] = true
		paths = append(paths, e.Path)
		reasons[e.Path] = e.Reason
	}
	down, up := f.unsyncedDirections()
	for _, p := range paths {
		// (a)/(b): still owed in either direction, so not in sync yet.
		if down[p] || up[p] {
			continue
		}
		// (c): still being written; the gate hides it from NeedPulls.
		if f.Engine.InFlight(p) {
			continue
		}
		// (d): the path must be one we have seen. A live in-sync entry and a
		// tombstoned delete that has converged on both sides both qualify —
		// for the latter, (a)/(b) above already prove the peer owes us nothing
		// for it and (c) proves it is not mid-write, so the delete is
		// honestly in sync and the flag self-heals.
		//
		// The one path we do NOT see is a straggler: a file that was already
		// deleted-and-converged so long ago that its tombstone row has been
		// pruned, leaving the path absent from the index entirely. That used to
		// leave the unsynced flag open forever. It is safe to self-heal here
		// ONLY when the flag's reason is a peer-confirmed "no such file" (code
		// 2): the peer's serveBlock positively told us the file is gone on its
		// side, which combined with (a)/(b)/(c) proves the delete converged on
		// both sides. A path absent for any OTHER reason is a genuinely
		// unresolved condition (e.g. a locked/disk-full pull that never
		// produced a local entry), and that stays open so it keeps being
		// visible.
		_, ok, err := f.Ix.Get(p)
		if err != nil {
			continue
		}
		// The path is not in our index. A peer-confirmed "no such file" settles
		// it; so does "no peer view holds it live any more". A failed mkdir
		// never produced a local entry in the first place (the nested
		// testdata.sync-conflict-... directories NAS-02 could not create: file
		// name too long), so Get finds nothing; once the source deletes the
		// path there is nothing left to apply and the "cannot apply" event has
		// outlived its condition. A tombstone is NOT what we wait for: Tower
		// prunes tombstones as soon as every peer's delta marker passes them
		// (crosssync_folder_tombstones = 0 right after the first completed
		// round), so the evidence is gone before this runs. With no
		// authoritative peer view at all we cannot tell "gone everywhere" from
		// "not asked yet", and the event stays open.
		// Only a PERMANENT local failure (ENAMETOOLONG: a path that can never
		// be created here) is relaxed by the view check. A path that merely
		// failed to apply (locked, disk full, ...) stays open: it may still be
		// owed later, and the ghost/stuck case is pinned by
		// TestSyncRoundAutoResolvesConvergedUnsyncedEvents and
		// TestPeerUnsyncedStatePropagates.
		if !ok && !peerConfirmedGone(reasons[p]) {
			if !permanentlyUncreatable(reasons[p]) {
				continue
			}
			if live, have := f.Engine.PeerHoldsLive(p); !have || live {
				continue
			}
		}
		if err := n.Events.ResolveAutoCondition(id, p, events.CatUnsynced, "system"); err != nil {
			n.Logf("folder %s: resolve unsynced %s: %v", id, p, err)
			continue
		}
		// Forget the in-memory throttle entry too: reportProblem only emits
		// on a reason CHANGE, so a leftover entry would silence the next
		// genuine failure of this path.
		key := id + "\x00" + p
		n.probMu.Lock()
		delete(n.problems, key)
		n.probMu.Unlock()
	}
}

// permanentlyUncreatable reports whether an unsynced reason is a local failure
// that can never succeed: a path longer than PATH_MAX (ENAMETOOLONG, "file name
// too long"). Such a path is never indexed here; once no peer view holds it
// live any more, the "cannot apply" event has outlived its condition.
func permanentlyUncreatable(reason string) bool {
	return strings.Contains(reason, "file name too long") || strings.Contains(reason, "ENAMETOOLONG") ||
		// Older records carry the default wording, cut at 140 chars before the
		// error tail ("cannot apply: mkdir <path>...: file name too long" lost
		// the last words). An unclassified mkdir failure on a path that is
		// absent here, not owed and in no peer view has nothing left to retry.
		strings.HasPrefix(reason, "cannot apply: mkdir ")
}

// peerConfirmedGone reports whether an unsynced reason is the peer's own
// serveBlock telling us the file does not exist on its side — the
// RespNoSuchFile (code 2) path, i.e. a converging delete, not a hard
// failure. A reason like "cannot apply: block request failed: code 2" is
// the signature of that; any other reason (locked, disk full, permission,
// hash mismatch, ...) is a genuine unresolved condition that must stay open.
func peerConfirmedGone(reason string) bool {
	return strings.Contains(reason, fmt.Sprintf("code %d", protocol.RespNoSuchFile))
}

// maxUnsyncedPerFolder caps the entries carried in one EventMsg (and the
// stored per-peer view). A folder with a long backlog of stuck files must
// never produce an unbounded frame; paths are sorted first, so the cap
// always keeps the same deterministic prefix.
const maxUnsyncedPerFolder = 200

// protocolUnsyncedState is the protocol revision that introduced the
// end-of-round unsynced-state announcement (MsgEvent). It is only ever SENT
// when the peer advertised at least this revision (see sendUnsyncedStates);
// receiving is always accepted, because an unexpected MsgEvent from a peer
// that advertised more than we know about is harmless.
const protocolUnsyncedState = 2

// unsyncedDirections returns the two name sets that decide a path's
// direction tag: paths this device still needs from a peer ("down") and
// paths a peer still needs from this device ("up"). Both are read from the
// engine's existing computations, never from a fresh index walk.
func (f *Folder) unsyncedDirections() (down, up map[string]bool) {
	down = map[string]bool{}
	up = map[string]bool{}
	if pulls, err := f.Engine.NeedPulls(); err == nil {
		for _, name := range pulls {
			down[name] = true
		}
	}
	if ups, err := f.Engine.PendingUploads(); err == nil {
		for _, name := range ups {
			up[name] = true
		}
	}
	return down, up
}

// dirTag renders the direction tag shared by the API (AttentionFile.Dir)
// and the wire (protocol.UnsyncedEntry.Dir): "down" = we need that path
// from a peer, "up" = a peer needs it from us, "both" = both, "" = neither.
func dirTag(down, up bool) string {
	switch {
	case down && up:
		return "both"
	case down:
		return "down"
	case up:
		return "up"
	default:
		return ""
	}
}

// eventMsgFor builds this device's complete open unsynced set for one
// folder: one entry per path that still has an open warn+ unsynced event,
// with the direction tag the receiving peer will display. An empty (but
// non-nil) message is meaningful — it tells the peer we are fully synced —
// so a known folder always produces a message.
func (n *Node) eventMsgFor(id string) *protocol.EventMsg {
	f, ok := n.lookupFolder(id)
	if !ok {
		return nil
	}
	if n.Events == nil {
		return &protocol.EventMsg{Folder: id}
	}
	evs, err := n.Events.Query(events.Filter{Folder: id, Category: events.CatUnsynced, OpenOnly: true})
	if err != nil {
		n.Logf("folder %s: unsynced summary: %v", id, err)
		return &protocol.EventMsg{Folder: id}
	}
	down, up := f.unsyncedDirections()
	seen := make(map[string]bool, len(evs))
	out := make([]protocol.UnsyncedEntry, 0, len(evs))
	for _, e := range evs {
		if e.Path == "" || seen[e.Path] {
			continue // one entry per condition; newest reason wins
		}
		seen[e.Path] = true
		out = append(out, protocol.UnsyncedEntry{
			Path:   e.Path,
			Reason: e.Reason,
			Dir:    dirTag(down[e.Path], up[e.Path]),
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Path < out[j].Path })
	if len(out) > maxUnsyncedPerFolder {
		out = out[:maxUnsyncedPerFolder]
	}
	return &protocol.EventMsg{Folder: id, Entries: out}
}

// sendUnsyncedStates advertises our open unsynced set for every shared
// folder, one message per folder. It is sent at the end of every
// successful round (never only on change) so each peer always holds a
// current picture, and the receiver replaces its stored set wholesale.
//
// Gating: only a peer that advertised protocol rev >= 2 gets these frames.
// An old daemon would treat MsgEvent as an unknown type — harmless in the
// read loops, but it also never waits for one, and sending frames it did
// not expect near the end of the round is exactly the kind of avoidable
// surprise rolling upgrades must not have. So nothing is sent to a rev < 2
// peer; the round is byte-for-byte the old exchange.
func (n *Node) sendUnsyncedStates(conn *transfer.Conn, folders []string) error {
	if conn.PeerProtocol < protocolUnsyncedState {
		return nil
	}
	// folders comes from sharedFolders, which is empty for the whole startup
	// index walk: a node that has not finished its first pass never announces
	// "nothing is unsynced here", because the walk is exactly what will move
	// those files.
	for _, id := range folders {
		em := n.eventMsgFor(id)
		if em == nil {
			continue
		}
		if err := conn.Send(&protocol.Message{Type: protocol.MsgEvent, Event: em}); err != nil {
			return err
		}
	}
	return nil
}

// storeEventMsg records one received unsynced-state announcement for the
// peer that sent it. Malformed frames are ignored rather than failing a
// round that already succeeded.
func (n *Node) storeEventMsg(peerID uint64, m *protocol.Message) {
	if m == nil || m.Event == nil {
		return
	}
	n.StorePeerUnsynced(peerID, m.Event.Folder, m.Event.Entries)
}
