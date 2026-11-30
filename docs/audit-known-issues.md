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
