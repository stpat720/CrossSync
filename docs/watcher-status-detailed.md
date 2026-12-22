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
| D | An indexed change is offered to the peer and arrives on node B within seconds | **blocked** (rung 123, §6) |
| E | A full scan is a scheduled backstop (e.g. daily), not a near-continuous loop | not started |
| F | A full scan's CPU cost is fixed (profiled), not ~440 µs/entry | not started (profiler shipped) |
| G | Startup has no blind window: writes during restart/first pass are still indexed | partial (ordering fixed; §7) |

Criterion D is the current blocker. Everything before it is verified with measurements
on Tower; everything after is queued.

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

## 6. Where it is blocked — Rung 123 (index → peer)

**Symptom.** Tower indexes `r123.txt` in 14 s; NAS-02 never receives it (741 stays 741
after 3+ min).

**Evidence (both 0.1.240, TestSync shared & unpaused both, both connected):**

```
Tower:  files 742  pending_up 0  pending_files 0  syncs 0
        peers: NAS-02 connected last_sync recent  known_folders None (after restart;
               before restart: ['fisy2beztgmyyeb9'] only)
NAS-02: files 741  peers: Tower connected known_folders ['7szmpg7h6xzloozo']
POST /api/sync → {"synced":true}  and nothing changes
Logs (15 min): no "sync with peer", no "already syncing", only safety-scan lines
```

Ruled out: connectivity, config (`peers: [4227687894425264044]` = NAS-02), paused state,
`PUT /api/folders/{id}/peers` success, restart (peer view became `known_folders None`).

**Leading hypothesis.** `advertisedFolders(peerID)` (`internal/node/session.go:340`)
requires `f.Cfg.AllowsPeer(peerID) && !f.Paused() && !f.firstPassPending.Load()`.
If `firstPassPending` stays true for TestSync after the restart walk, no folder is
advertised → `syncCandidates` empty → `SyncWithPeer` only probes → no session →
NAS-02's folder list is never learned → `known_folders None`, `syncs 0`. Manual
`/api/sync` hits the same gate.

Next: confirm `firstPassPending` for TestSync after restart (status field
`pending_first_pass` was absent), find the path that clears it (`node.go:2925`, the
batch-pass commit path), fix why it does not fire for a small folder.

Secondary: `syncCandidates` non-empty but `SyncWithPeer` skips because the folder has
never synced with this peer (stale peer view).

---

## 7. Known gaps (not yet fixed)

1. **Directory created and populated in the same second is missed.** Watch is added on
   the CREATE event; files written before the watch is installed produce no events
   (`r12test` + 5 files at 13:16:10 → no scoped pass; index stayed 741).
   Fix idea: on a new-directory event, scan it as well as watch it.
2. **Startup window** — covered for the first pass by the ordering fix; needs a test:
   write at `docker restart` time, require indexing without a second event.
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

- **Tower** `192.168.18.36:55556`: 0.1.240, container running, 8 GiB cap
  (`docker update`; host lacks swap limit support). TestSync active 742 files (incl.
  leftover `r123.txt`), Assets paused (1,061,322).
- **NAS-02** `100.87.122.41:55556`: 0.1.240, TestSync active 741, Assets paused. Never
  SSH into NAS-02 without explicit permission.
- Both connected. Last red CI run was `1d691ed` (reverted `2b7fc2a`); `main` green at
  `e2daaf4`.
- Nothing running in the agent shell.

---

## 10. Roadmap — next steps in order

### Step 1 (current): unblock rung 123
- [ ] Determine why no TestSync session opens after restart (`firstPassPending` stuck?
      `advertisedFolders` empty? `syncCandidates` empty?).
- [ ] Fix; test that a folder whose first pass completed is advertised to a
      newly-configured peer.
- [ ] Re-run: SMB write on Tower → poll NAS-02 until files 742 → record seconds.
- [ ] Remove `r123.txt` after.

### Step 2: rung 1234 (full loop)
- [ ] Write on Tower → NAS-02 → edit on NAS-02 → Tower.
- [ ] Record times for new file, modified, delete, rename, dir with several files.
- [ ] Acceptance: seconds; nothing missed without a walk.

### Step 3: startup-window gaps
- [ ] Write during `docker restart`: indexed without a second event.
- [ ] Directory created + populated in one go: not missed.
- [ ] Tests for both.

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
