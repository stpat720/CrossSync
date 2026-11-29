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

## 2. The watcher does not see writes made through SMB on this share

Measured: one file written to `\\TOWER\assets` at 18:44:58 while a walk was at
931,776 entries. The walk had already passed the root, so it could not see the
file; **no scoped pass fired** (`scoped.passes` stayed at 11, `scoped.running`
false) and the index did not change. The change was only picked up by the next
full walk.

Cause (to confirm): the daemon watches `/mnt/user/assets`, a shfs/FUSE mount, and
inotify events from a write that arrives through SMB → shfs → disk are not
delivered to a watcher on the FUSE mount. `watchers.go` already calls watchers an
optimisation ("a watcher that cannot start is logged"), so this is a known
degradation, not a crash — but it means **every change waits for a walk**.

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
