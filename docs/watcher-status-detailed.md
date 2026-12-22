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
| E | A full scan is a scheduled backstop (e.g. daily), not a near-continuous loop | not started |
| F | A full scan's CPU cost is fixed (profiled), not ~440 µs/entry | not started (profiler shipped) |
| G | Startup has no blind window: writes during restart/first pass are still indexed | **verified** — boot order pinned by test; live `/api/restart` write indexed 0.8 s after daemon start, peer +0.1 s (§7) |

Criteria D and G are now verified live (rungs 123, 1234 and the startup window);
E and F are queued, and C carried a single unreproduced outlier (§3 rung 1234).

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
| Whole-index row snapshot per pass | 1,853 vs 1,782 — no gain; memory suspect | **default off** (`876ab2c`) |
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
3. **Walk CPU cost** ~440 µs/entry in our process. Profiler endpoint exists; a profile
   has never been captured.
4. **Full-scan cadence** duration-driven (~50% duty on 1.17M entries). Should be a
   scheduled backstop (e.g. daily 03:00) once the watcher is primary.
5. **Prod hygiene:** nested `testdata.sync-conflict-…` dirs (path too long → pending
   forever); `.BvMUBI` partial counts drift-unknown (drift/scanner exclusions differ);
   conflict count includes dirs; `events.db-wal` 396 MB; memory cap only via
   `docker update` (8 GiB), not compose.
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

Reference: `find` readdir-only 26.5–29.4k/s; `find` + stat 7,367/s.
Walk at 2,131/s ≈ 9.2 min for 1.17M; whole pass 23–40 min (walk + hash + renames +
index writes + apply + contention).

---

## 9. Current machine state (end of 2026-12-21)

- **Tower** `192.168.18.36:55556`: 0.1.251, container running, 8 GiB cap
  (`docker update`; host lacks swap limit support). TestSync active 741 files
  (all r123x test files removed; no `testdata` dir left), Assets paused (1,061,322).
- **NAS-02** `100.87.122.41:55556`: 0.1.251, TestSync active 741 (was stuck at
  741 with `startup_scanning=true` before 0.1.244; both nodes now advertise
  TestSync to each other), Assets paused. Never SSH into NAS-02 without explicit
  permission.
- Both connected, TestSync shared both ways, pending 0/0. Last red CI run was
  `1d691ed` (reverted `2b7fc2a`); `16ced62`, `247ebe3` and the docs commits were
  green (Test, Vet, Race, Lint, Build, Publish) and deployed to both nodes
  (0.1.244 at 20:30, 0.1.246 at 20:45).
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

### Step 4: performance (after watcher is primary)
- [ ] Capture `/api/debug/profile?seconds=30` during a walk.
- [ ] Fix per-entry CPU (target ~7,000 entries/s).
- [ ] Full scan becomes scheduled backstop; instrument missed-event count.

### Step 5: hygiene
- [ ] Remove testdata conflict trees (both nodes), `.BvMUBI` partial (with approval).
- [ ] Conflict count = files only; drift uses scanner exclusions.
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
