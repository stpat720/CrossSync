# Watcher-first reliability — status and next steps

Goal: the filesystem watcher is the primary path for every change on both directions;
a full scan is only a rare backstop for events lost outside normal operation. Target
end-to-end latency: a save on one node is visible on the other in seconds, so two
people can work on separate servers as if local.

## Where we are

### Verified on Tower (daemon-level, TestSync folder only)

- **Rung 1 — watcher sees SMB writes.** `internal/watcher` reports an SMB write in the
  same second (debounce 250 ms) and a delete with `removed=true`. Kernel inotify on
  `/mnt/user` also reports SMB writes (6 events, same second) — the earlier "watcher
  is blind on SMB" conclusion was wrong: that probe watched the index count and hit
  the settle gate; two SMB writes had silently failed with Permission denied.
- **Rung 12 — watcher → scoped pass → indexed.** SMB write of a file in a watched
  directory → scoped pass in the same second → settle gate holds the fresh file
  (correct) → follow-up pass after the settle window → **indexed in 11–13 s**.
  Deletion: index drops it, `pending_deletions` back to 0.

### Shipped (all on main, CI green)

- `7d6a625` **0.1.236** — settle follow-up: a scoped pass that leaves files in flight
  schedules one follow-up scoped pass after `settleSeconds+1`, bounded to 6 attempts.
  Without it, watcher-detected files sat at `inflight` until the next event or the
  walk — why the watcher never felt like the primary path.
- `961f42d` **0.1.237** — install watches BEFORE the first pass. Watcher start walks
  the tree to add inotify watches; on TestSync it came up 100 s after restart and a
  file written in that window (`r12b.txt`) was never indexed.
- `e2daaf4` **0.1.240** — skip paused folders when installing watchers (a paused
  folder's watcher serves nobody; Assets' 108k-dir watch walk delayed TestSync's
  startup pass by ~5 min once watchers ran before the pass) and install unpaused
  folders' watchers concurrently.
- Earlier in this arc: watcher `Change{Path,Removed}` (fsnotify Remove carried end to
  end) and one-pass deletion confirmation (delete 15+ min → 21 s), which are the
  foundation of a watcher-first design.

### Where it breaks (rung 123 — index → peer)

TestSync is shared on both nodes (`config.yaml` peers set), unpaused, both on
0.1.240, both connected. Write on Tower indexes in 14 s, but NAS-02 never receives it:

- Tower: `pending_up 0`, `pending_files 0`, `syncs 0` — the new file is never offered.
- Peer view: after restart Tower shows NAS-02 `known_folders: None`; before restart it
  showed only Assets. Rounds complete with no error and no error line, `/api/sync`
  returns `{"synced":true}` and changes nothing.
- Suspect: `advertisedFolders(peerID)` requires `!f.firstPassPending.Load()`; the
  restart walk for TestSync (`walked 892`) may not clear `firstPassPending`, so no
  session is created for TestSync → no advertisement → `known_folders None` →
  deadlock.

### Other known gaps

- A directory **created and populated in the same second** is missed: the watch is
  installed on the CREATE event, after the files have landed.
- Startup window: covered by the ordering fix only if the first pass follows the
  watcher install for that folder.
- **Performance**: the walk is CPU-bound in our code (~440 µs/entry; `find` with the
  same lstat does 26.5k entries/s readdir-only and 7.4k with stat, vs our 2.1k). The
  profiler endpoint `GET /api/debug/profile?seconds=N` is live (0.1.234+); a profile
  has still never been captured. Full scan is 23–40 min end-to-end; the walk is
  currently re-run on a cadence derived from its own duration (near-continuous duty).
- **Production hygiene**: nested `testdata.sync-conflict-…` dirs (path too long for
  the peer to mkdir) still on Tower; one `.BvMUBI` partial counts as drift-unknown;
  conflict count includes directories; the 396 MB `events.db-wal`; container memory
  cap (8 GiB) applied via docker update, not in compose.
- Earlier sync wedge report: session slots held for hours with
  "every folder is already syncing (cap 4); skipping this tick" — seen 2026-12-20/21,
  not present in the last 15 min of logs. Not reproduced since restart.

## State right now

- Tower: CrossSync 0.1.240, 8 GiB cap, TestSync active (742 files incl. `r123.txt`),
  Assets paused. NAS-02: 0.1.240, TestSync 741, Assets paused. Both connected.
- Test leftovers: `r123.txt` on Tower TestSync (root). Removed with the next test.
- Nothing running in the agent shell.

## Next steps (in order)

1. **Rung 123**: confirm whether `firstPassPending` for TestSync is stuck after a
   restart (status field `pending_first_pass` was absent). Fix its clearing (or the
   advertisedFolders gate), then re-run the exact TestSync test: SMB write on Tower →
   file on NAS-02, target seconds not minutes.
2. **Rung 1234**: full loop both directions — write on Tower, confirm on NAS-02, edit
   on NAS-02, confirm on Tower; record time from SMB write to confirmed on the peer
   (this is the "work like locals" number).
3. **Startup-window gaps**: write during restart and during the first pass must index
   without a second event; directory created + populated in one go must not be missed
   (on CREATE, scan the new directory as well as watch it).
4. **Then performance**: capture the CPU profile during a walk; fix the per-entry CPU
   (the 4× that matters); make the full scan a scheduled backstop (e.g. daily, low
   activity) instead of duration-driven; keep the watcher as the primary path.
5. **Cleanup / hygiene** after tests: remove testdata conflict trees, the `.BvMUBI`
   partial (with user approval), conflict counting to files only, drift to use the
   scanner's exclusion rules, compose-level memory limit.
