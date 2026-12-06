# Known issues deferred by decision (2026-11-29)

Recorded rather than fixed, per instruction: do not change production config now.

## 1. `scan.full_interval` is 3 minutes on a folder whose walk takes 16–30 minutes

Measured on Assets (fysi2beztgmyyeb9, 1.06M entries): a full pass takes 16–30
min, and `full_interval` is a MINIMUM GAP, so the folder is walking ~85% of the
time. Consequences:

- the structural lock is almost always held, so API writes that need it
  (`POST /testdata`, a queued `rescan`, pause/unpause) wait for a pass — measured
  at 47 minutes for a 200-file seed;
- sustained CPU/iowait and continuous SQLite contention with the sync path.

**Fix when allowed:** `scan.full_interval: 30m` (or `1h`) for this folder, or set
it globally. The watcher is supposed to cover changes between walks — see the
next item for why it currently does not.

## 2. The watcher is RUNNING, and still sees nothing on this share

Measured (Tower container log): `watcher: watching /mnt/user/assets (108391 dirs)`,
`fs.inotify.max_user_watches = 524288`, `max_user_instances = 128`, and no
fsnotify errors. The watches are fine — Unraid's shfs simply does not deliver
inotify events for a write that arrives over SMB, so the handler never fires.

Measured the same day: one file written to `\\TOWER\assets` at 18:44:58 produced
no scoped pass (`scoped.passes` stayed at 11, `scoped.running` false) and no index
change while a walk was running past it. The change was only picked up by the next
full walk.

## 2b. What detection therefore costs

The metadata walk runs at **1,354 entries/s** (Tower: 252,864 → 496,640 in 180 s),
so a 1.17M-entry pass is **~14 minutes**, and `scan.full_interval` (3 min) means
the folder walks almost continuously. That is the detection clock for every change
made over SMB: 14–30 minutes, and the same number bounds the audit's phases.

A directory-only mtime poll would cost roughly 108k stats at the same rate (~80 s
per pass), i.e. detection in ~2–3 minutes: better, but not "seconds". The change
that actually gets to seconds is walking directories in parallel (8 walkers at
~1,350 entries/s each would make a full pass 2–4 minutes and a dir-only poll ~10 s),
or finding a change source that works on shfs.


**Fix options when allowed:**
1. config: shorten the interval (cheap, but reintroduces the load in item 1);
2. implement a change source that works on shfs: a journal/dirty-list from the
   share (Unraid does not expose one), or a lightweight directory-mtime poller
   that scoped-scans directories whose mtime changed since the last poll
   (bounded cost: one stat per directory, ~108k directories here, seconds);
3. keep watchers but ALSO have the SMB-facing side (Samba) notify the daemon.

Option 2 is the one that matches the product goal ("a saved file is indexed in
seconds") without shortening the walk interval.

## 3. Consequence for the audit's P3 gate

P3 (detection latency) cannot pass on this deployment: with no watcher events,
detection latency is "time until the next full walk" — up to 30 minutes. The
gate stays at 20 s and P3 stays FAILING until item 2 is fixed; that failure is
the measurement, not a defect in the harness.

## 4. The daemon holds handles on paths it unlinks, and shfs turns that into `.fuse_hidden` files

Found while cleaning the audit sandbox: `testdata/r1130-225203/p6/moves/dst` could
not be removed by eight consecutive delete passes — every one answered
`unlinkat ...: directory not empty` — and the directory contained only
`.fuse_hidden…` entries (1 KB each, the corpus files' size). Those are the kernel's
artifacts for a file that was unlinked while a process still had it open: the name
is gone from the user's view, the space is not, and `rmdir` fails until the last
handle closes.

`docker restart CrossSync` on Tower made the directory empty immediately, which
identifies the daemon as the holder. So a delete pass (or a serve/hash pass racing
one) leaves handles behind on this share, and any directory that contained one of
those files becomes permanently unremovable until a restart.

Impact: wasted space and a sandbox that cannot be cleaned; a real folder delete
from the peer has the same shape. Worth fixing by closing read handles before
unlinking (or by unlinking only after the handle is released) and by treating
`.fuse_hidden` as a transient name the scan ignores.

## 5. Additions are detected in seconds; deleting a whole DIRECTORY waits for a walk

Measured after the settle-age fix: 100 files written in one go were indexed in
**84 s**, and the scoped pass started **5 s** after the write. Deleting the same
tree behaves differently — the 600 files stayed in Tower's index for the whole
walk cycle (Tower was still counting 1,061,617 while NAS had 1,061,017, for
20+ minutes).

Cause: a scoped pass walks its scope roots. When the event is "this directory is
gone", the root does not exist, so `WalkDir` returns ErrNotExist and the pass
observes nothing — it cannot report anything as missing. `confirmDeletions` would
happily confirm an in-scope path that was observed absent, but nothing observed
it. Only a full walk, which lists the parent, sees the children are gone.

**Fix when allowed:** when a scope root is absent, feed every index entry under
that prefix into the same confirmation gate (deletionScans misses, inScope,
unsettled keys), so a directory delete is confirmed by the events that describe
it instead of waiting for the next walk. Everything else in the gate already
handles scoped passes correctly (`confirmDeletions` preserves out-of-scope
confirmations), so this is a bounded change.

## 6. Orphaned child rows under a tombstoned directory (5 live rows, cosmetic)

NAS-02's index carries five live rows whose parent is already tombstoned:

```
testdata.sync-conflict-19700101-000000-1/p6
testdata.sync-conflict-19700101-000000-1/p6/moves
testdata.sync-conflict-19700101-000000-1/r1201-002621
testdata.sync-conflict-19700101-000000-1/r1201-002621/p4
testdata.sync-conflict-19700101-000000-1/r1201-002621/p4/conflict
```

They survive full walks and keep reporting as `missing` drift, because a walk can
only observe a path it can reach: the parent does not exist on disk, so nothing
visits the children, so the deletion gate never confirms them and never clears
them.

The obvious fix — tombstone leftover children when a directory is removed — does
not apply here: in that path `deleteDeletedChildren` REFUSES to remove the
directory when it still has children the peer did not delete ("directory kept —
it still holds files this peer did not delete"), which was verified with a test.
So the rows were created by a different sequence (the parent was confirmed
missing by a walk while its children stayed live) and a correct repair has to
stat the paths before tombstoning them — an absent child may be re-created later,
and a tombstoned row for a file that exists on disk is NOT re-added by the
scanner (an existing deleted row is treated as "no change"), so a blind repair
would lose that file permanently.

Cost today: five empty directory rows, no data, no transfer, one node. Worth a
careful repair pass, not a rushed one.

## 5b. Deletes measured on 0.1.192: still walk-bound (blocks relaxing the interval)

Controlled test through the daemon's own API (`kind:"base"` then `kind:"cleanup"`),
so the shape is exactly "files vanished from disk while the index still lists
them":

```
07:00:48  seed 5 files   -> indexed immediately (1,061,084 -> 1,061,089)
07:00:48  cleanup        -> files stayed 1,061,089
+15 min   unchanged, a full walk running in "applying"
```

Adds are event-driven (seconds); deletes were NOT confirmed by the watcher's
passes inside a 15-minute window. **Until this is fixed, a walk every few hours
would hold a deleted folder's entries — and the peer's copies and space — for
that long.** This is the blocker for raising `full_max`.

### What is known about the cause

A scoped pass over an ABSENT scope root produced no confirmed deletions. The
candidate path is shared with a full walk: `detectRenames` enumerates the index
entries under the scope (tombstones + `Get(root)` + `ListPrefix(root+"/")`), the
entry is in scope, its targeted `Lstat` says ENOENT, and then
`confirmDeletions` holds it because `deletionScans` (2) wants a second
observation — and a watcher delete produces one event burst, so the second
observation arrives with the next WALK.

The attempted fix (confirm in one pass when the parent directory is absent,
`parentAbsent`) did NOT change the observed result: the pass still returned no
changes, so the candidates are being dropped before the confirmation gate rather
than held by it. The next step is a characterisation test that prints the
candidate list at each stage (`detectRenames` output, then `confirmDeletions`
input/output) — the failure must be reproduced in a test BEFORE the fix is
attempted again, because this is the one path in the system that can delete real
files.

### 5c. The one-pass deletion rule works — and breaks the rename guarantee

Built the characterisation test the plan asked for. It calls each stage
directly, which produced the first accurate picture of this path:

```
initial pass          -> 3 changes (dir + 2 files), applied to the index
remove the directory
detectRenames         -> 3 changes, all Deleted          (candidates ARE produced)
confirmDeletions #1   -> 1 change  (only the directory)   (the gate holds the files)
confirmDeletions #2   -> 3 changes                        (the gate confirms them)
```

So candidates are produced and the gate holds them exactly as documented; a
watcher delete produces ONE pass, so the second observation waits for a walk.

A rule that confirms immediately when the PARENT directory is absent fixed it —
both files confirmed in the first pass — and `TestDeletionWithIntactParentStillWaits`
proved the other half (a deletion with an intact parent still waits).

**But it broke two existing tests**, and they encode a guarantee worth more than
the latency: `TestRenameDeletionWaitsForSettleGate` and
`TestScopedRenameDeletionDefersToo`. A deleted path under a vanished directory can
be the OLD HALF OF A RENAME whose new copy is still settling; publishing that
deletion alone makes the peer destroy or park its copy and re-upload every byte at
the new path — the exact regression the deferral exists to prevent. The deferral
is keyed on the stability gate's unsettled (size, mtime) set, which does not cover
every shape these tests build.

So the next change must be narrower: confirm under an absent parent only when the
change is not a rename candidate — no unclaimed add in this pass with the same
(size, mtime) and content — rather than relying on `deferred` alone. Both tests
must pass unchanged, plus the absent-parent test, before it ships.

### 5d. Second attempt: keying the quick confirmation on the settle table is still not enough

Tried the narrowed rule: confirm under an absent parent only when the stability
gate is NOT holding a file with the same (size, mtime)
(`unsettled[mtKey{size, modS, modNs}]`), on top of the existing `deferred` set.
`TestRenameDeletionWaitsForSettleGate` and `TestScopedRenameDeletionDefersToo`
still fail, which means neither signal contains the settling twin in the shape
those tests build (a directory rename whose new files are inside the quiet
window).

That is the open question, and it must be answered by reading what
`unsettledKeys(settle, nextSettle)` actually returns during a directory rename —
its keys are the only thing standing between "confirm the delete immediately" and
"publish the deletion half of a move". The rule itself is proven to work (both
files confirmed in the first pass by the characterisation test); what is missing
is a reliable "is this deletion a rename in flight" test.

Until then, deletes stay walk-bound and the interval stays where it is.

### 5e. FIXED (0.1.198): the watcher knew the path was unlinked and threw it away

Root cause, in code: `internal/watcher/watcher.go` branched on
`ev.Op&(fsnotify.Remove|fsnotify.Rename)` to drop the watch, then flattened the
event to `w.pending[rel] = true`. Downstream a deletion and a creation were the
same string, so a deletion was only ever absence — and absence is ambiguous, so
the gate demanded two observations that a watcher pass never produces.

The operation is now carried end to end: `watcher.Change{Path, Removed}` ->
`pathQueue` (a later Create/Write clears the bit) -> `ScanFolderPathsWithRemovals`
-> `ScanScopeRemovalsWithProgress` -> `confirmDeletions`, where a path the kernel
reported removed (or one under such a path) skips the second observation.

The rename guarantee is untouched and is now precise by construction: a directory
rename arrives as Rename/Create, never Remove, so the old half keeps the ordinary
two-look rule and a settling twin keeps it deferred. Both rename-defer tests pass
unchanged.

Tests: `TestWatcherReportsRemoval`, `TestWatcherRemovalConfirmsInOnePass`,
`TestUnreportedRemovalStillWaits` (no report = old behaviour).

### 5f. Verified live (0.1.198): deletes 28 s, was 15+ minutes

Same test that failed before (seed 5 files, delete the directory, watch the index):

```
11:42:37  seeded 5 files -> indexed
11:44:18  directory deleted
11:44:46  index dropped the entries   -> 28 s
```

The scoped pass that consumed it ran 11:44:13 -> 11:44:30 (17 s, 6 changes). So the
remaining latency is the PASS, not the confirmation rule: 28 s total against a
Phase 2 target of under 5 s. The pass reports `walked 0` for its whole duration
because the scope root is gone, which makes the phase labels useless for this
shape — the next instrument is per-stage timing inside the pass (start -> settle
read -> apply -> publish), since the delete itself is now decided in one pass.

### 5g. Re-measured on 0.1.200 (stats cache): 21 s

```
12:04:19  directory deleted
12:04:40  index dropped the entries   -> 21 s   (was 28 s on 0.1.198, 15+ min before the fix)
```

The consuming scoped pass took 12 s for 6 changes, so roughly 9 s is event delivery
and status refresh and 12 s is the pass. Still above the under-5-s Phase 2 target;
the pass internals (settle read -> hashing -> rename/deletion -> apply -> publish)
need per-stage timing to go further, since `walked 0` makes the phase label
useless for a scope whose root is gone.

### 6. Measured: a write cannot get in while a walk holds the folder

Two observations from the 0.1.203 cycle, both on Tower during a full walk
(`walked 753,024` of 1.17M):

- **40 minutes, zero scoped passes.** A capture loop read the status every 20 s and
  never saw `scoped.passes` leave 0. On an idle folder that is expected — no events,
  no passes — but it also means `scoped.stages` cannot be sampled while the folder
  is busy being walked.
- **A one-file `POST /testdata` did not return within 300 s.** The same endpoint
  returned in 16–400 ms over a 500-file batch when the walk was idle. So the cost is
  not the write: it is waiting for the folder's scan lock.

This is the "29 s pass-start stall" seen earlier, now bounded from above: the worst
case is the remainder of the current walk, i.e. up to ~14 minutes on Tower. It also
means the watcher's own pass is starved by the walk, which is the real reason a
delete or an add measured from an external write can look slower than the pass that
consumed it.

Consequence for the plan: Phase 4 (parallel walking) shortens the walk and therefore
shortens the starvation window, but the fix that removes it is letting a scoped pass
run **concurrently** with the walk (they already have separate slots) without
serialising on the same lock. That belongs at the top of the batch, ahead of the
delta work: it is the difference between "detection in seconds" and "detection when
the walk finishes", which is the requirement the user actually stated.

### 7. Walk throughput: three levers measured, one worked

All on Tower, same folder, same conditions (1.17M entries):

| change | entries/s | vs baseline |
| --- | --- | --- |
| baseline, single walker, point lookups | 1,354 | — |
| + worker pool (4) | 1,690–1,800 | **+33%** |
| + per-directory range scan (`ListDir`) | 858 | **−50%** (reverted) |
| + per-directory batched `IN` lookups (`GetMany`) | 1,501–1,652 | ~0 (noise) |

Conclusion: the walk is bound by shfs metadata throughput, not by our code. Parallelism
helped because it overlapped FUSE round trips; neither index shape moved the needle,
and the range scan actively hurt because it reads every descendant of a directory.

The lever left is not making the walk faster but making it RARER. Deletions and adds
are now event-driven (watcher Remove/Write carried end to end), so a walk is only
needed to recover missed events and to confirm drift. At ~1,700 entries/s a pass is
~11.5 min, and the current cadence (full_interval 3 m, capped by full_max) runs it
almost continuously — which is also what starves writes and scoped passes behind it.

### 8. Walk curve (Tower, live folder, 1.17M entries)

| build | workers | entries/s |
| --- | --- | --- |
| 0.1.210 baseline | 1 | 1,354 |
| 0.1.216 pool | 4 | 1,690–1,800 |
| 0.1.225 | 8 | 1,618 |
| 0.1.226 stat cuts | 8 | 1,782 |

More workers than 4 make it WORSE: shfs saturates at ~4 concurrent readers (FUSE's
in-flight cap plus its serialised merge), so the +33% from 1→4 was the whole of that
direction's headroom. The stat cuts (no stat for ignored entries, none for indexed
directories) recovered the 8-worker regression and are the last change that paid:
1,354 → 1,782 = **+32%**.

The floor is arithmetic: 1.17M `lstat`s at the share's ~0.6 ms round trip = ~11 min,
and neither concurrency nor index shape moves it. Beating it needs fewer calls, not
faster ones — readdirplus/attr_timeout on the mount (kernel answers the stat from
cache), directory-mtime pruning (skip subtrees nothing touched), or per-disk scanning
for the walk only, with a fuse-walk verifier, leaving all file I/O on /mnt/user.
