# CrossSync watcher-first reliability — detailed status (2026-12-21)

This is the working document for the current phase: make the **filesystem watcher the
primary mechanism** for detecting changes on both nodes, and reduce the full scan to a
**rare backstop** used only when something outside normal operation lost an event.

Target for daily use: two people on separate servers opening and saving each other's
files with a sync delay they don't notice — a save on one node appears on the other in
**seconds**, not minutes.

---

## 1. Definition of done

| # | Criterion | Status |
| --- | --- | --- |
| A | An SMB write on node A is reported by `internal/watcher` in the same second | **verified** |
| B | An SMB write is indexed on node A in ≤ ~15 s without any full walk | **verified** (11–13 s) |
| C | An SMB delete is indexed (removed) on node A in ≤ ~15 s without a walk | **verified** (removal event + one-pass confirmation, 21 s) |
| D | An indexed change is offered to the peer and arrives on node B within seconds | **verified** — full loop both ways: fresh save 12.7 s, old-mtime file 2.0 s, NAS-02→Tower edit 1.3 s (§3 rung 1234, §6) |
| E | A full scan is a scheduled backstop (e.g. daily), not a near-continuous loop | **done** (0.1.261) — `scan.full_interval`/`full_max` default 24h; lost watch events (`watcher_missed`) trigger a catch-up pass |
| F | A full scan's CPU cost is fixed (profiled), not ~440 µs/entry | **fixed** (0.1.253–0.1.254) — live walk 1,493 → **7,186 entries/s**; whole 1.06M-entry pass 275 s (§8) |
| G | Startup has no blind window: writes during restart/first pass are still indexed | **verified** — boot order pinned by test; live `/api/restart` write indexed 0.8 s after daemon start, peer +0.1 s (§7) |

Criteria D, E, F and G are now verified live (rungs 123, 1234, the startup
window, the walk profile and the daily-backstop cadence); C carried a single
unreproduced outlier (§3 rung 1234).

---

## 2. Architecture — what happens when a file is saved

```
SMB write (smbd → /mnt/user/<share> → shfs FUSE)
        │
        ├─ kernel inotify on /mnt/user/<share>  (verified: 6 events, same second)
        │        ▼
        │   internal/watcher  (fsnotify; debounce 250 ms; Change{Path, Removed})
        │        ▼
        │   pathQueue (coalesces paths; per-folder, keyed by peer+folder)
        │        ▼
        │   ScanFolderPathsWithRemovals → scanner.ScanScopeRemovals…
        │        ├─ settle gate: a fresh file (mtime now) is HELD until observed
        │        │  unchanged for settleSeconds (10 s) over settleScans (2). Old-mtime
        │        │  files (bulk imports) are promoted immediately.
        │        ├─ scheduleSettleFollowUp: one follow-up scoped pass at
        │        │  settleSeconds+1, max 6 attempts per folder   (0.1.236)
        │        └─ change applied to index → watchKickSync() → sync round
        │
        └─ full scan pass (safety net)
                 walk → hash changed → detect renames → confirm deletions →
                 apply to index → write events → publish settle table
```

Key code locations (main @ `bd6802d`):

| What | Where |
| --- | --- |
| Watcher (fsnotify, debounce, Change{Path,Removed}) | `internal/watcher/watcher.go` |
| Watcher start-up walk + registry | `internal/node/watchers.go` (`StartFolderWatchers`, `StartFolderWatcher`) |
| Path queue + watcher consumption | `internal/node/watchers.go` (`consumeWatcherChanges`, `newPathQueue`) |
| Scoped pass entry | `internal/node/node.go` (`ScanFolderPaths`, `ScanFolderPathsWithRemovals`, `scanFolderScoped*`) |
| Settle follow-up | `internal/node/node.go` (`scheduleSettleFollowUp`) |
| Scanner pass (walk/hash/settle/rename/delete) | `internal/scanner/scanner.go` (`scanScoped`) |
| CPU profile endpoint | `internal/control/profile.go`, route `/api/debug/profile?seconds=N` |
| Startup order | `cmd/crosssync/main.go` (watchers before first pass) |
| Sync candidate selection | `internal/node/run.go` (`syncCandidates`), `internal/node/session.go` (`advertisedFolders`) |

---

## 3. Verified rungs (evidence)

Method: only **TestSync** (`7szmpg7h6xzloozo`, `/mnt/user/TestSync`) is active;
**Assets** (`fisy2beztgmyyeb9`) is paused. Files are written via the Windows SMB mount
`J:` into a dedicated directory and removed after the test. Measurements poll
`GET /api/status` on `192.168.18.36:55556` / `100.87.122.41:55556`.

### Rung 1 — the watcher sees an SMB write (daemon stopped, standalone probe)

`cmd/watchprobe` imports `internal/watcher` (same package the daemon uses), built with
`GOOS=linux GOARCH=amd64`, copied to `/tmp/watchprobe` on Tower, run with
`-root /mnt/user/TestSync -seconds 90`.

```
WATCHING /mnt/user/TestSync watches=149 for 90s
10:10:03.110 EVENT watchprobe-smb.txt removed=false     ← written from Windows over SMB
10:10:14.631 EVENT watchprobe-smb.txt removed=true      ← rm on Tower
```

Write at 13:10:03 local (Windows) = 10:10:03 on Tower's clock — same second.
Kernel-level control: `inotifywait -m /mnt/user/assets` logged CREATE / ATTRIB ×3 /
MODIFY / CLOSE_WRITE for an SMB write, same second.

**Correction of an earlier wrong conclusion:** "the watcher is blind on SMB" came from
(a) a probe watching the *index count* that hit the settle gate and (b) two SMB writes
that had failed with `Permission denied` on Windows. Unraid's SMB share serves
`/mnt/user/assets` (verified in `/etc/samba/smb-shares.conf`), i.e. through shfs.

### Rung 12 — watcher → scoped pass → indexed

On 0.1.236 (TestSync unpaused, Assets paused):

```
14:10:13  wrote r12c.txt via SMB (J:)
  +2 s    scoped pass fired (passes 2, inflight 1 — settle gate holding the fresh file)
  +11 s   files 741 → 742                        INDEXED after 11 s
14:10:2x  deleted r12b/r12c → files 741, pending_deletions 0
```

Re-verified on 0.1.240: write → indexed in **13 s** (742 → 743), then removed → 741.

### Settle follow-up (the 0.1.236 fix) — why it was needed

Before it:

```
13:16:10  mkdir r12test + 5 files via SMB   → no scoped pass (directory created &
                                               populated in the same second — §7 gap 1)
13:19:56  f6.txt written                    → scoped pass same second, changed=0,
                                               inflight=6, files stayed 741
+90 s     inflight still 6, no further pass
```

Detection was instant, but promotion never happened until the next event or the walk.

### Rung 1234 — full loop, both directions (0.1.247 → 0.1.248)

Method: unique sandbox `testdata/r1234-<ts>/` on TestSync; Tower side via the
Windows SMB mount (`J:`), NAS-02 side via `POST /api/folders/{id}/testdata`
(writes on NAS-02's own disk through its daemon — no shell); times from
`/api/status` + `/api/events`, polled every 0.25–0.5 s; the folder's full-walk
`started/finished` was compared before and after each step (no walk in any
window unless noted).

| Op | Origin | Target shows it after | Walk? |
| --- | --- | --- | --- |
| new file, old mtime (promoted at once) | Tower SMB | own index 1.9 s · NAS-02 index 2.0 s | no |
| fresh-mtime SMB save | Tower SMB | own index 11.8 s · NAS-02 21.3 s → **12.7 s** after the kick fix (10.8 s + 1.9 s) | no |
| edit: new bytes + newer mtime | NAS-02 | Tower index 1.3 s; bytes on Tower disk == expected | no |
| append edit | Tower SMB | NAS-02 11.1 s (settle window) | no |
| new file | NAS-02 | Tower 1.3 s | no |
| file rename | NAS-02 | Tower: new path only, 2.0 s | no |
| dir + 3 files (dir pre-created) | Tower SMB | Tower ~1 s, NAS-02 0.2 s later | no |
| dir rename (3 files) | Tower SMB | Tower index 0.9 s, NAS-02 4.5 s | safety walk overlapped the Tower window |
| dir + 4 files created in one go (0.45 s) | Tower SMB | Tower 1.5 s, NAS-02 8.0 s | no — gap 1 (§7) did not reproduce |
| delete file inside a dir | NAS-02 | NAS-02 0.4 s, Tower 0.6 s | no |
| delete dir + file (cleanup) | NAS-02 | NAS-02 0.8 s, Tower 1.4 s (one earlier run: 35 s / 56 s, not reproduced) | no |
| delete (rung-123 run, 0.1.246) | Tower SMB | NAS-02 4.7–10.5 s | no |

**Found in this loop:** the settle follow-up pass and the deletion-confirmation
pass discarded their applied count, so they kicked no sync round — a fresh save
was indexed at 11.8 s but the peer only heard at the next 10 s tick (21.3 s).
Fixed in `506365a` (0.1.248, `TestSettleFollowUpPassKicksSync`); live after:
10.8 s + 1.9 s = 12.7 s. Also: `testdata` cleanup (RemoveAll) answers
"directory not empty" on shfs while a serve handle is open on a file inside that
directory (the unlinked inode sits there as `.fuse_hidden…`); it succeeds once
the 60 s idle TTL has closed the handle (testing tool only).

---

## 4. Shipped in this phase (all on `main`, CI green)

| Commit | Version | Change |
| --- | --- | --- |
| `7d6a625` | 0.1.236 | **Settle follow-up pass** — a scoped pass leaving files in flight schedules one follow-up after `settleSeconds+1`, bounded to 6 attempts per folder (`settleFollowUps` std.Map, `node.go`). |
| `961f42d` | 0.1.237 | **Install watches before the first pass** — `cmd/crosssync/main.go` calls `StartFolderWatchers()` before launching `ScanAllFirstPass`. |
| `e2daaf4` | 0.1.240 | **Skip paused folders when starting watchers**, install unpaused folders' watchers **concurrently** (`internal/node/watchers.go`). A paused Assets watcher (108,446 dirs) delayed TestSync's startup pass ~5 min once watchers ran first. |
| `2b7fc2a` | — | Revert of the first skip-paused attempt (broke `TestSeparateFoldersSyncConcurrently`). |
| `1d691ed` | — | Reverted skip-paused attempt. |
| `bd6802d` | — | Status doc (short form). |
| `1a8fb19` | 0.1.243 | `cmd/watchprobe` — standalone watcher probe (rung 1) + detailed status doc. |
| `16ced62` | 0.1.244 | **Owed first pass is not "busy"** — `Node.FirstPassServing` gates `RequestRescan`/`FolderSync`/rescan endpoint; `scanAll(false)` skips only folders actually served; resume reinstalls the watcher (§6). |
| `247ebe3` | 0.1.246 | **Serve handle idle sweep** — `serveHandleCache.sweep` from the 5 s refresher (idle handle kept a deleted inode / `.fuse_hidden` in the share). |
| `506365a` | 0.1.248 | **Follow-up passes kick a sync round** — the settle follow-up and the deletion-confirmation pass no longer leave their change for the next 10 s tick (fresh save → peer 21.3 s → 12.7 s). |
| `2b525ef` | 0.1.250 | **Startup-window tests** — `startWatchersAndFirstPass` extracted and pinned (`TestBootOrderInstallsWatchersBeforeTheFirstPass`), write-during-first-pass and dir-created+populated-one-go tests. |
| `bab7df4` | 0.1.251 | **A walk that applied changes kicks a sync round** — startup/safety walk no longer waits for the 10 s tick (restart-write peer hop 10.9 s → 0.1 s). |
| `560c5ac` | 0.1.253 | **walkfd** — `internal/walkfd`.`WalkDir`: fstatat relative to the open dirfd (what `find -printf` does), not a full-path lstat through shfs. Probe 20k entries: 1,620 → 7,530–7,645 entries/s (4.6×); live walk 1,493 → 3,020/s. `cmd/walkprobe` measures it; the scanner's `walkTrees` uses it. |
| `777d85e` | 0.1.254 | **Lean meta snapshot** (`index.MetaSnapshot`: name/size/mtime/type, no block lists, ~140 MB on 1.06M rows) — full walks answer their unchanged check from one sequential scan instead of a `GetMany` per directory (50% of walk CPU in the post-walkfd profile; old full-row snapshot was 22.8 GB). Live walk **3,020 → 7,186 entries/s**; whole pass 275 s. |
| `92e5754` | 0.1.255 | **Drift check** — `RunMaintenance` skips paused folders (their staleness is by design; no 1.06M-entry walk of a folder the operator parked), `CheckDrift` takes `f.mu.RLock` (read-only) and walks with `walkfd`. |
| `d12f98f` | 0.1.256 | **`Stats()` cache hits on a reopened index** — the guard `statsWrites != 0` read a fresh/reopened index (writes 0) as "never computed": every call recomputed the 1.06M-row aggregate (~35 s live), on the 5 s refresher forever and again at a first pass's start. Now keyed on `statsAt`. |
| `f97b582` | 0.1.257 | **Covering index for `Stats`** (schema 3): `files_stats(deleted, type, size, name)`, `INDEXED BY`; the aggregate no longer scans the table (every row carries the `blocks` blob). Local 200k rows: 245 → 97 ms. |
| `f17513b` | 0.1.259 | **Boot stale-temp sweep no longer blocks scans** — `CleanupStaleTemps` skips paused folders, reads `f.Stager` under `RLock` and runs the whole-tree sweep unlocked (it held `f.mu.Lock` for the walk: 37–52 s resume delay after a restart); `CleanupOrphans` walks with `walkfd`. Tests `TestCleanupStaleTempsSkipsPausedFolders`, `TestCleanupStaleTempsDoesNotHoldTheFolderLock`. |
| `9acfedb` | 0.1.261 | **Full walk is a daily backstop; lost watch events counted and caught up** — `scan.full_interval`/`full_max` defaults 3m/15m → 24h/24h; watcher counts fsnotify overflow (1) and dropped batches (paths) into `watcher_missed` (`/api/status` field + `crosssync_folder_watcher_missed_total` metric) and signals `Lost()`; the folder consumer runs one full catch-up pass. Tests `TestWatcherCountsDroppedBatch`, `TestWatcherCountsOverflow`, `TestLostWatchEventTriggersAFullCatchUpPass`. |
| `218b35c` | 0.1.263 | **Hygiene fixes** — conflict copies counted as files only (`type IN (0,2)`; a conflict dir no longer counts); `CheckDrift` applies the include (whitelist) gate like the scanner; a file that fails to hash (unreadable / I/O error) is logged — first five per pass with path + error, then a count (`Scanner.SetLogf` → `n.Logf`). Live: the log named the unreadable `.BvMUBI` partial (`permission denied`; daemon is uid 99, the file root:root 0600). Tests `TestStatsConflictCountsFilesOnly`, `TestDriftCheckAppliesTheIncludeGate`, `TestHashFailureIsLogged` (non-root unix). |
| `f40bf84` | 0.1.265 | **Paused folders out of the 5 s pending refresher** — `Node.RefreshPendingStats` skips paused folders (a paused folder's pending lists are read by no round; after a restart the build is an `Ix.ListAll` over 1.06M rows on the refresher — measured in the 0.1.257 post-restart dumps). Test `TestRefreshPendingStatsSkipsPausedFolders` + `Engine.PendingRefreshedAt`. `watcher.addTree` moved to `walkfd` (measured neutral: install 2m8s → 2m8s; the cost is 108,450 `inotify_add_watch` calls). |
| `6a77589` | 0.1.267 | **Pending rebuild skips the index walk with no peer view** — `rebuildPendingLocked` publishes the empty answer when `len(e.peers)==0` (a resumed folder before its first session, or any folder after a restart before any peer view arrives: no view → nothing can be pending). The first view (`SetPeerIndex`/`SetPeerIndexAppend`) marks everything pending and rebuilds. Test `TestPendingRebuildSkipsTheIndexWalkWithNoPeerViews`. |

Supporting work already deployed (same arc): watcher `Change{Path,Removed}` with
one-pass delete confirmation (15+ min → 21 s); `Stats()` cache (0.1.200); walk worker
pool (0.1.216, +33%); walk stat cuts (0.1.226); row snapshot (0.1.232, now off by
default); profiler endpoint (0.1.234).

---

## 5. Tried and reverted / disabled (with numbers)

| Attempt | Result | Decision |
| --- | --- | --- |
| Per-directory range scan (`ListDir`) lookups | 1,800 → **858 entries/s** (−50%) | reverted — range includes every DESCENDANT; child filter in Go |
| Batched `IN` lookups (`GetMany` prefetch) | 1,501–1,652 vs 1,690 — noise | code kept, neutral |
| Whole-index row snapshot per pass | 1,853 vs 1,782 — no gain; 22.8 GB RSS | **default off** — superseded by the lean `MetaSnapshot` (0.1.254: name/size/mtime/type only, ~140 MB, 7,186/s live) |
| Walk workers 8 | 1,618 vs 1,690–1,800 — worse | default 1 worker; `CROSSSYNC_WALK_WORKERS` override |
| Skip paused folders (first try) | `TestSeparateFoldersSyncConcurrently` failed | reverted, re-landed with concurrency |

Measurement corrections worth remembering:

- `find -type f` is **readdir-only** (d_type): 26,567–29,410 entries/s via shfs.
  `find -printf '%s %T@'` forces lstat: **7,367 entries/s**.
- Our walker: **~2,100 entries/s** with the same stat — ~440 µs/entry of **our CPU**
  (94% of a core while `find` ran the same tree at 29,410/s). Real bottleneck: our code.
- Index DB is on `/mnt/cache/appdata/crosssync → /config` (direct SSD), not shfs.
- `POST /mnt/user/.../testdata` blocked >300 s during a walk (folder lock).

---

## 6. Rung 123 (index → peer) — root cause and fix

**Symptom (0.1.240).** Tower indexed `r123.txt` in 14 s; NAS-02 never received it
(741 stayed 741 after 3+ min). Tower: `files 742 pending_up 0 syncs 0`, peer
`known_folders None`; NAS-02: `startup_scanning true`, its TestSync scan record
`started=0` (the first pass never ran), Tower's peer `known_folders
['7szmpg7h6xzloozo']`. `POST /api/sync` → `{"synced":true}`, nothing changed.

**Root cause.** `firstPassPending` is a publication gate: `advertisedFolders`
skips the folder while it is set, and it is cleared only by a full pass that
completes uncancelled. NAS-02's TestSync was **paused when the daemon started**,
so `ScanAllFirstPass` skipped it (and a pause landing mid-pass cancels it — the
Assets scan record on the same node shows `phase: cancelled`). Nothing ever
cleared the mark afterwards:

- `RequestRescan` (what the resume handler calls) refused with
  `ErrScanBusy: this folder's first index pass since start is still running or
  queued` for as long as the mark was set — forever;
- `scanAll` (the safety walk) skipped any folder with the mark;
- resuming installed no watcher either (`StartFolderWatchers` skips paused
  folders, and nothing re-added it).

So the folder was never indexed, never advertised, never synced until the next
restart — and the same thing happens to a folder a pause cancels mid-pass.

**Fix (0.1.244, `16ced62`).** `Node.FirstPassServing(id)` — the set the startup
walk claims when it dispatches a folder and releases when its `ScanFolder`
returns — is now the "is a pass already running" answer:

- `RequestRescan`, `FolderSync` and the rescan endpoint gate on it, so a
  resume's (or an operator's) rescan can run the owed first pass and clear the
  mark;
- `scanAll(false)` skips only folders actually being served, so an owed mark
  with no owner is adopted and cleared by the safety walk;
- `SetFolderPaused(id, false)` reinstalls the folder's watcher.

Tests (`internal/node/first_pass_owed_test.go`) fail on the pre-fix code with
the live error strings.

**Verified live on 0.1.244 (both nodes, TestSync):** both `startup_scanning
false`, `shared_peers 1`, `known_folders ['7szmpg7h6xzloozo']` both ways, and
the leftover `r123.txt` arrived on NAS-02 (742 on both, was 742/741). Then:

```
20:29:xx  Tower SMB write r123fix-1797903073.txt (29 B)
 +12.1 s  NAS-02 index holds r123fix-…txt, size 29   (743 on both)
delete both files via SMB
 +10.5 s  NAS-02 index dropped both (pending_deletions 2→0); final 741/741
```

Re-run on 0.1.246 (after the handle-sweep fix, 20:47): write → NAS-02 index
**12.8 s**, delete → NAS-02 dropped **4.7 s**, and the `.fuse_hidden…` inode the
deleted file leaves on shfs disappeared at **+60 s** (serve handle idle TTL,
swept by the 5 s refresher) — both nodes 741, pending 0/0, `shared_peers 1`.

**Also found while verifying:** after the delete the Tower daemon still held an
fd to the deleted file (`/proc/<pid>/fd → r123fix-…txt (deleted)`) and shfs
showed it as `.fuse_hidden007e83e800000012` in the share root. Cause: the serve
handle cache swept idle handles only when a *new* handle was opened, so an idle
pair kept the last served files open indefinitely. Fixed in `247ebe3`
(`serveHandleCache.sweep` from the 5 s refresher; `TestServeHandleCacheSweepsIdleHandles`).

---

## 7. Known gaps (not yet fixed)

1. ~~**Directory created and populated in the same second is missed.**~~ **Verified
   caught (0.1.250–0.251):** the CREATE event for the directory adds its watch and
   puts the directory path in the batch, so the scoped pass walks it
   (`TestDirectoryCreatedAndPopulatedInOneGoIsNotMissed`; live: dir + 4 files
   written in one go → Tower index 1.5 s, NAS-02 8.0 s, no walk). The 13:16
   observation was a real miss under the 0.1.240 build; it does not reproduce.
2. ~~**Startup window**~~ **Verified (0.1.250–0.251):** boot order pinned by
   `TestBootOrderInstallsWatchersBeforeTheFirstPass` (fails with the order
   swapped) and `TestWriteDuringFirstPassIsIndexedByTheWatcher`; live
   `POST /api/restart` on Tower with a write at +0.43 s: the old daemon went
   away before indexing it, the new one indexed it 0.8 s after "daemon started"
   with NO second event (Tower +45.9 s, NAS-02 +46.0 s after the write — the
   42 s in between is the restart itself, dominated by opening the 1M-row
   Assets index). The startup walk's applied change now kicks a sync round
   (`bab7df4`, 0.1.251) — before that the peer waited 10.9 s for the tick.
3. ~~**Walk CPU cost** ~440 µs/entry in our process. Profiler endpoint exists; a profile
   has never been captured.~~ **Fixed (0.1.253–0.1.254):** walk 1,493 → 7,186 entries/s
   live, pass 275 s (§8).
4. ~~**Full-scan cadence** duration-driven (~50% duty on 1.17M entries). Should be a
   scheduled backstop (e.g. daily 03:00) once the watcher is primary.~~ **Fixed
   (0.1.261):** `scan.full_interval` / `scan.full_max` default 24h (was 3m/15m);
   lost watch events are counted (`watcher_missed`, metric
   `crosssync_folder_watcher_missed_total`) and trigger a full catch-up pass
   (fsnotify overflow = 1, dropped batch = its path count).
5. **Prod hygiene:** nested `testdata.sync-conflict-…` dirs (path too long → pending
   forever); the `.BvMUBI` partial (`3D/Hum3D/Peugeot/.Peugeot iOn 2011 3D
   model.rar.BvMUBI`, 13 MB, root:root 0600) is unreadable to the daemon —
   the container runs as **uid 99 (gid 100)**, `docker exec` is root, which is
   why manual reads worked; the scanner skips it (now logged:
   `scanner: …: hash failed: … permission denied`, 0.1.263) so it shows as
   drift-unknown, correctly; deleting it needs the operator's approval (root-
   owned);
   conflict count = files only and drift include gate fixed in 0.1.263;
   `events.db-wal` 396 MB; memory cap only via `docker update` (8 GiB), not compose.
6. **Earlier sync wedge** (Dec 20/21): "every folder is already syncing (cap 4)" for
   hours; not seen in the last 15 min of logs, not reproduced after restart.

---

## 8. Performance baseline

| Build | Workers | entries/s | notes |
| --- | --- | --- | --- |
| 0.1.210 baseline | 1 | 1,354 | per-entry index query |
| 0.1.216 pool | 4 | 1,690–1,800 | +33% |
| 0.1.225 | 8 | 1,618 | worse |
| 0.1.226 stat cuts | 8 | 1,782 | recovered |
| 0.1.232 snapshot | 8 | 1,853 | no gain; off by default |
| 0.1.233 single worker | 1 | **2,131** | best deployed |
| 0.1.252 live walk | 1 | 1,493 | live Assets walk (contended) |
| 0.1.253 walkfd | 1 | 3,020 live / 7,530–7,645 probe | fstatat on the open dirfd |
| 0.1.254 + MetaSnapshot | 1 | **6,500–7,186 live** | walk phase; full pass 275 s |

Reference: `find` readdir-only 26.5–29.4k/s; `find` + stat 7,367/s (fts:
fstatat on the dirfd — the same syscall the walker now uses).

**Profile 2, live walk on 0.1.253 (Assets, 1.06M entries, 30 s, 26.6% CPU):**
`prefetcher.lookup` 50% of the walk (SQLite `GetMany` 38%, a redundant
`os.ReadDir` per directory 10%), walkfd fstatat 14%, directory opens 15%.
The first profile (1,493/s) was `os.Lstat` 23% + `os.ReadDir` 31% — the
full-path lstat through FUSE and the per-directory readdir. walkfd removed
the first; `MetaSnapshot` removed the second and the per-directory queries.

**Full pass on 0.1.254, live (Assets: 1,061,322 files, 1,169,843 walk
entries):** started 23:21:46 → finished 23:26:21 = **275 s** — walk ~163 s at
7,186/s, 70 files hashed, 1,391 changes applied. Before walkfd the same pass
was ≥ 13 min of walk alone (1,493/s).

### Pause → resume: why a first pass took 35–52 s to start (0.1.255–0.1.259)

Measured on Tower via `POST /api/folders/{id}/pause` and `/api/status` polled
every 50–250 ms: unpause → scan `running: true` took 34.7–39.0 s on three
runs / three builds (steady state) and 36.8 s / 51.6 s right **after a daemon
restart**. Goroutine dumps at the stalls gave four causes, all fixed:

1. **`RunMaintenance` → `CheckDrift`** walked every folder, paused ones too,
   with `filepath.WalkDir` under `f.mu.Lock` (at boot); the resume's
   `runPendingScan` sat at `f.mu.RLock` for its duration. `92e5754` (0.1.255):
   paused folders skipped, `RLock`, `walkfd`.
2. **`Stats()` cache never hit on an index reopened with no writes** (the
   `statsWrites != 0` guard): the 5 s status refresher and `scanPassRemovals`
   each recomputed the 1.06M-row aggregate (~35 s each, concurrently).
   `d12f98f` (0.1.256): keyed on `statsAt`.
3. **The aggregate scanned the whole `files` table** — every row carries the
   `blocks` blob. `f97b582` (0.1.257): covering index `files_stats`.
4. **`CleanupStaleTemps` (boot) swept every folder under `f.mu.Lock`** —
   `Stager.CleanupOrphans` is a whole-tree `filepath.WalkDir` (same-directory
   `.sfx-*` temps live at any depth) and ran on paused folders too. A dump
   2 s after a post-restart unpause showed the resume parked at `f.mu.RLock`
   while the sweep walked the 1.06M-entry Assets tree. `f17513b` (0.1.259):
   paused folders skipped, `f.Stager` read under `RLock` and the sweep runs
   unlocked, walk via `walkfd`.

After 0.1.259: unpause → pass running **0.03 s**, both in steady state
(3 cycles) and as the first resume after a restart (verified 00:19); the pass
then spends ~17–18 s building the `MetaSnapshot` before `walked` moves, then
walks at ~7,100/s. Tests: `TestCleanupStaleTempsSkipsPausedFolders`,
`TestCleanupStaleTempsDoesNotHoldTheFolderLock` (both fail on pre-0.1.259).

Still open (unrelated, seen in the same dumps): after a restart the 5 s
refresher's `pending_incremental.rebuildPendingLocked` (`Ix.ListAll`, 1.06M
rows) and `JoinIdentical` → `scanRow` run for tens of seconds; a first resume
that lands in that window now starts its pass (`f.mu.RLock` no longer waits
for them), but the refresher itself is busy that long.

---

## 9. Current machine state (end of 2026-12-21)

- **Tower** `192.168.18.36:55556`: **0.1.267**, container running, 8 GiB cap
  (`docker update`; host lacks swap limit support). TestSync 741 files, pending
  0/0, shared_peers 1; Assets **paused** (1,061,390 files; index schema 3).
  The `.BvMUBI` partial was removed by the operator.
- **NAS-02** `100.87.122.41:55556`: **0.1.267**, TestSync 741, pending 0/0,
  shared_peers 1; Assets paused (1,061,322). Never SSH into NAS-02 without
  explicit permission.
- Both connected, TestSync shared both ways. CI green for
  `560c5ac` (0.1.253), `777d85e` (0.1.254), `92e5754` (0.1.255),
  `d12f98f` (0.1.256), `f97b582` (0.1.257), `f17513b` (0.1.259),
  `9acfedb` (0.1.261), `218b35c` (0.1.263) — runs 50970683395, 50972039911,
  50973133480, 50974976515, 50978075434, 51048094523, 51051855975. 0.1.260
  was the docs-only build of `9a88a4d`, 0.1.262 of `548f48a`; both nodes
  updated 0.1.261 → 0.1.263 via `/api/update/apply` at 07:02–07:03.
- Startup log on 0.1.261: `startup scan finished in 261ms; next full safety
  scan in 24h0m0s`; `watcher_missed` 0 and the metric present on both nodes
  (0.1.261 restarted at 06:42 UTC / 00:42 local).
- 07:03–07:08 (0.1.263): one Assets pass on Tower — 1,169,843 walked, 1 file
  hashed (failed: the `.BvMUBI` partial, permission denied), pass finished
  clean; Assets paused again. The new `scanner:` log line is the proof the
  hash-failure instrumentation works on the live box.
- Note (00:04–00:17): the UI/a caller resumed Assets on Tower right after the
  0.1.258 restart; it ran one full pass on 0.1.259 (started 00:12:40 after a
  2 min watcher install, finished 00:17:08 = 268 s) and was paused again at
  00:17:15 (`paused: true` in config; it survived the 00:19 restart).
- Nothing running in the agent shell.

---

## 10. Roadmap — next steps in order

### Step 1 — unblock rung 123: DONE (0.1.244, verified live — §6)
- [x] Determine why no TestSync session opens after restart (`firstPassPending`
      stuck because the folder was paused at start/resume; `RequestRescan`
      refused a mark nobody was serving).
- [x] Fix; tests that a folder whose first pass was skipped or cancelled is
      resumed, walked, cleared and advertised (`first_pass_owed_test.go`).
- [x] Re-run: SMB write on Tower → NAS-02 index holds it in **12.1 s**
      (29-byte file `r123fix-…`); delete → both dropped in **10.5 s**; 741/741.
- [x] Removed `r123.txt` and the test file. (Also fixed the serve-handle leak
      that left the deleted file open as `.fuse_hidden…`.)

### Step 2 — rung 1234 (full loop): DONE (0.1.247–0.1.248 — table in §3)
- [x] Write on Tower → NAS-02 → edit on NAS-02 → Tower.
- [x] Record times for new file, modified, delete, rename, dir with several
      files (all in seconds; no walk was the detector; gaps called out).
- [x] Acceptance: seconds; nothing missed without a walk. (One directory-delete
      outlier — 35 s/56 s — did not reproduce: clean re-run 0.8 s/1.4 s.)
- [x] Fixed the gap found here: follow-up passes now kick a sync round
      (`506365a`, 0.1.248).

### Step 3 — startup-window gaps: DONE (0.1.250–0.251)
- [x] Write during `docker restart`: indexed without a second event — live,
      Tower `/api/restart`, write at +0.43 s, indexed 0.8 s after "daemon started",
      peer +0.1 s after Tower (kick fix `bab7df4`).
- [x] Directory created + populated in one go: not missed (live dir+4 files in
      0.45 s → Tower 1.5 s, NAS-02 8.0 s, no walk; unit test, no walk).
- [x] Tests for both: `TestBootOrderInstallsWatchersBeforeTheFirstPass`,
      `TestWriteDuringFirstPassIsIndexedByTheWatcher`,
      `TestDirectoryCreatedAndPopulatedInOneGoIsNotMissed`,
      `TestScanAllKicksWhenItAppliesChanges`.

### Step 4: performance — walk fixed (0.1.253–0.254), residual items open
- [x] Capture `/api/debug/profile?seconds=30` during a walk. First profile
      (0.1.252): 14.65 s samples, 70% raw syscalls, `os.ReadDir` 31%,
      `os.Lstat` 23%, index prefetch 18%. Second (0.1.253): 26.6% CPU,
      `prefetcher.lookup` 50% (`GetMany` 38% + redundant `os.ReadDir` 10%),
      walkfd fstatat 14%, dir opens 15% (§8).
- [x] Fix per-entry CPU (target ~7,000 entries/s): `walkfd` (0.1.253) →
      3,020/s live; lean `MetaSnapshot` (0.1.254) → **7,186/s live**; whole
      1.06M-entry pass **275 s** (was ≥ 13 min walk alone).
- [x] Full scan becomes scheduled backstop; instrument missed-event count —
      `9acfedb` (0.1.261): `scan.full_interval`/`full_max` default 24h (was
      3m/15m); the watcher counts lost events (`watcher_missed` status field +
      `crosssync_folder_watcher_missed_total` metric) and each loss triggers
      one full catch-up pass. Live: startup log `next full safety scan in
      24h0m0s` (was 3m); field/metric 0 on both nodes; write → Tower 10.2 s,
      NAS-02 14.2 s, delete → 0.6 s / 3.3 s; 741/741, pending 0/0.
- [x] Product hygiene (gap 5), code parts: conflict count files-only + drift
      include gate (`218b35c`, 0.1.263); unreadable-file hash failures are
      logged (the `.BvMUBI` partial: permission denied — daemon uid 99, file
      root:root 0600). Still open: delete the `.BvMUBI` partial (needs
      approval), testdata conflict dirs cleanup, compose memory limit,
      `events.db-wal` watch.
- [x] After a restart the 5 s refresher rebuilt pending lists for PAUSED
      folders too (`ensurePendingLocked` → `Ix.ListAll`, 1.06M rows) — fixed
      `f40bf84` (0.1.265): `RefreshPendingStats` skips paused folders; verified
      right after a restart: 0 `rebuildPendingLocked` goroutines with Assets
      paused. Still open: a paused folder's counts now sit at their last
      values until a resume (the resume's round rebuilds them), and
      `JoinIdentical` inside a session round still scans the whole index.
- [x] The pending rebuild after a restart walked the whole index even when no
      peer had sent a view of the folder — fixed `6a77589` (0.1.267):
      `rebuildPendingLocked` publishes the empty answer without the walk when
      `len(e.peers)==0` (first view marks everything pending and rebuilds).
      Test `TestPendingRebuildSkipsTheIndexWalkWithNoPeerViews`.
- [x] Resume after a daemon restart: fixed `f17513b` (0.1.259) — the writer
      was the boot `CleanupStaleTemps` sweep (whole-tree walk under
      `f.mu.Lock`, paused folders included). Now 0.03 s to pass start after a
      restart; tests `TestCleanupStaleTempsSkipsPausedFolders`,
      `TestCleanupStaleTempsDoesNotHoldTheFolderLock`.
- [ ] `MetaSnapshot` costs ~17–18 s of each full walk (1.06M-row SELECT → map,
      before `walked` increments) — consider overlapping or a cheaper build.
- [ ] A resumed folder's watcher reinstall walks all 108k dirs: measured
      **2m8s** (resume 12:31:14 → `watcher: watching` 12:33:22), the same
      before and after `addTree` moved to walkfd — the cost is one
      `inotify_add_watch` per directory (a path lookup through FUSE), not the
      stat. `StartFolderWatches`/`startup_scanning` wait for it.
      (`f40bf84` moved addTree to walkfd, neutral.)


### Design note (2026-12-22) — RAM scales with folder size: the peer views live in memory

From the first unpause of Assets (1.06M entries, 0.1.270), measured by
`crosssync_process_resident_memory_bytes`:

- Tower: 205 MB idle → **7.98 GB** during the first index exchange (container
  limit 8 GiB — cgroup OOM-killed at 8.27 GB on 0.1.267 before the exchange
  streamed frame-by-frame, `4ca7989`; on 0.1.270 it survived the exchange but
  sat pinned at the cap afterwards: `/api/status` and even a pause POST timed
  out until the container was restarted by hand).
- NAS-02 (uncapped): 399 MB idle → **11.07 GB** and stayed there while paused.

The memory is the **in-memory peer index view**: `sync.Engine.peers`
(`map[uint64]map[string]*index.FileInfo`) — one cloned `FileInfo` per entry per
peer: name string, block-hash slice (`[][]byte`, one allocation per block plus
its 24-byte slice header), and a version vector stored as a **Go map per
entry**. ~8–11 GB for 1.06M entries => **RAM grows linearly with folder size
(x peers)**; views are never persisted (a full exchange rebuilds them on every
restart, which is also why each restart re-pays the exchange).

So: 8 GiB is not "a bit low", it is below what a 1.06M-entry folder needs
(11 GB observed on the uncapped node). Options, in order:

1. Compact the view: block hashes as one flat `[]byte` per file (kills the
   per-block allocation + slice header: ~32 B/block instead of ~56-72), and a
   non-map version vector (1-2 slots inline). Estimate 3-5x smaller.
2. Do not keep `Blocks` for a view at all if `identicalContent` can be answered
   from a single content hash; or keep a bounded LRU of views and degrade the
   upload figure to "unknown" beyond it.
3. Spill views to disk (per-peer table) — trades RAM for the SQLite read path.
4. Operational stop-gap only: raise the container cap (host has ~26 GB free of
   32 GB) and set `GOMEMLIMIT` below the cgroup limit so Go GCs hard instead of
   being OOM-killed by the cgroup.

Not fixed yet — design work for the next phase.

### Step 5: hygiene
- [ ] Remove testdata conflict trees (both nodes). `.BvMUBI` partial: removed by
      the operator (was root:root 0600, unreadable to the uid-99 daemon).
      These nested `testdata.sync-conflict-.../...sync-conflict-...` **directories**
      are what keeps NAS-02 at "5 pending downloads" that never resolve: the
      path is too long to `mkdir` there (90 open `unsynced` events since
      Dec 4, 5 per day — all the same 5 paths), and the round sits at 76/81.
      They only exist in Tower's index (the source); removing them on Tower is
      what closes the round.
- [x] A conflict copy that is a DIRECTORY can be resolved: `RemoveConflict`
      (DELETE /api/folders/{id}/files/{name}) walks the tree, tombstones every
      entry deepest-first and `os.RemoveAll`s it. Before, `os.Remove` only took
      an empty directory, so the nested `testdata.sync-conflict-…` trees could
      not be cleared through any API. Test
      `TestRemoveConflictRemovesAConflictDirectoryTree`.
- [x] NAS-02's 5 stuck `unsynced` "cannot apply: mkdir … file name too long"
      events auto-resolve once the source tombstones the path: a failed mkdir
      leaves no local entry, so `reconcileUnsynced` found nothing in the index
      and kept the event open forever unless the peer had said "no such file".
      It now also resolves when an authoritative peer view holds a TOMBSTONE
      for the path (`Engine.PeerTombstoned`); mere absence still keeps it
      open. Test `TestUnsyncedEventAutoResolvesWhenThePeerTombstonesThePath`
      (fails pre-fix: 1 open, want 0).
- [x] Blocks packed: `index.FileInfo.Blocks` is now ONE `[]byte` (32-byte
      SHA-256 hashes back to back) instead of `[][]byte` — the per-block
      24-byte slice header was ~1.4 GB of the view. Measured per-entry view
      cost (60 blocks, 2-entry vector): **3,899 → 2,490 B**, i.e. live view
      ~4.1 → ~2.6 GB for 1.06M entries. `NumBlocks()/Block(i)/SetBlocks/
      BlockHashes` are the accessors; the wire format (`protocol.FileMessage`)
      and the on-disk `blocks` column (already flattened) are unchanged.
      (0.1.275)
- [x] `JoinIdentical` no longer materialises the whole index: it used to append
      every live entry to a `candidates` slice before comparing (1.06M
      FileInfos with block hashes — another peer-view-sized heap). With the
      view already resident the live heap doubled, Go sat at its soft limit in
      GC for minutes and the round's session stalled: measured on Tower
      2026-12-22 — RSS pinned at 6,144 MiB, `/api/status` unresponsive ~2 min,
      the round aborted and `reconcileUnsynced` never ran. The decision now
      happens inside the `ListAll` callback and only the rewritten entries are
      kept (0.1.274).
- [x] Memory budget, first steps (2026-12-22, 0.1.272): the daemon reads its
      cgroup memory limit at start (v2 `memory.max` / v1
      `memory.limit_in_bytes`) and sets Go's soft memory limit to 3/4 of it
      when `GOMEMLIMIT` is unset — the GC now pushes back before the cap
      instead of being OOM-killed or thrashing at it (previously: default
      GOGC=100, heap allowed to reach ~2× live, 8.27 GB anon-rss in an 8 GiB
      container). `GET /api/debug/profile?kind=heap` returns a heap snapshot
      for the before/after numbers. Measured per-entry view cost with a
      synthetic 60-block, 2-vector row: 3,899 B/entry (blocks 60×(32+24)=3,360;
      version map ~200; name+struct+map ~340) — so 1.06M entries ≈ 4.1 GB live
      per peer view and RSS ≈ 2× that under GOGC=100. A flat-buffer block copy
      measured 4,028 B (no better: the 24 B slice headers stay) and was
      reverted. The real reduction is a compact view entry (block hashes as
      one `[]byte`, version ref without a per-entry map): est. ~2.2 KB/entry,
      still to do.
- [x] Stale attention events are auto-resolved: `RecordDrift` now supersedes
      (auto-resolves) the folder's previous "index and disk disagree" record
      before writing its own, and the manual "Check index vs disk" endpoint
      (`handleDrift`) records too — it used to update the counters only, so
      64 open drift events from Nov 27–Dec 22 stayed on Tower's Assets folder
      while `drift 0/0` said the condition was gone. Test
      `TestDriftRecorderKeepsOneOpenEventAndClearsItWhenClean`.
- [x] Conflict count = files only; drift uses scanner exclusions
      (`218b35c`, 0.1.263): conflict copies count `type IN (0,2)`; `CheckDrift`
      applies the include gate (the scanner's other exclusion); unreadable
      files are logged by the scanner instead of vanishing.
- [ ] Memory limit in compose; watch the 396 MB `events.db-wal`.

---

## 11. Test playbook

- Only **TestSync**; Assets paused on both nodes.
- Write via `J:\` (SMB), fresh dir or root; never leave files; verify `files` back to
  baseline (741).
- Measure with `/api/status`: per folder `files`, `pending_up`, `pending_files`,
  `syncs`; per scan `running`, `phase`, `walked`, `scoped.passes`, `scoped.inflight`.
- Tower shell only through the local-model relay (`ask-local` with `ssh unraid`, key
  `C:/Users/Patrick/.ssh/id_ed25519_hermes`); batch remote commands into one call —
  replies include the model's reasoning.
- CI: check the run for every push (`gh run view <id> --log-failed`); never move on
  with red `main`.
- Deploy: `POST /api/update/check?refresh=1` then `POST /api/update/apply`; control API
  binds ~30 s after restart — poll `/api/status` for HTTP 200.
- Never bypass FUSE for file I/O; scanning ideas only (verified against a fuse walk) —
  operator constraint.
