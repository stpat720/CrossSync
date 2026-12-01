# Battle-test results — Assets (fisy2beztgmyyeb9), 1.06M files

Run against the production pair (Tower `192.168.18.36:55556`, NAS-02
`100.87.122.41:55556`), every mutation confined to `<root>/testdata/`, with a
verified P0 archive on both nodes (`1,768,395,578` bytes, 2 index snapshots).

## Phase results (0.1.175)

| Phase | Result | Measurement |
|---|---|---|
| P1 seed + converge | PASS | 200 files converged in **14m22s** (50 files: 14m40s) |
| P4 concurrent edit | PASS | **4 conflict copies preserved** (A=2, B=2) |
| P6 move economy | PASS | **0 bytes re-transferred of 512,000** |
| P9 integrity | PASS | 1,061,835 files / 8,051,192,389,859 bytes identical both sides |
| P3 detection latency | BLOCKED | no change source on shfs; latency = one scan cycle |

API latency during every phase: **p50 0.00s, p99 0.00s, max 0.05s**, zero
samples over 5 s (before the engine-lock fix: p95 35.7 s, max 90 s).

## Defects found and fixed by the audit

1. **One SQLite commit per deleted file** (~11 s each; a 500-file delete took 90
   minutes). Fixed: `ApplyDeletions` applies a whole pass as one `PutBatch`, and
   `emitBatch` writes all its event rows in one transaction. Measured: 527
   pending deletions drained in under a minute.
2. **Index pool of one connection** — the sync planner could not read the index
   while a walk held it, so rounds sat "running" for hours with `pending 0` and
   the index was re-sent on every retry. Fixed: WAL read pool (6), busy_timeout
   in the DSN at 60 s. Measured: `last_sync` now seconds old, rounds complete in
   seconds.
3. **Unprepared statements in the walk** — one prepare/execute/close per entry,
   1.17M times per pass, against a 2.5 GB index on a 2 MB page cache. The
   filesystem stats the same tree in 36.5 s; the walk took 900 s. Fixed:
   prepared `Get`/`Put` + 64 MB page cache. Measured: NAS pass **304 s**
   (4,068 entries/s, was 1,354).
4. **Round progress took the engine lock** (`RoundProgress` → `Index.ListAll`),
   which starved the control plane: `/api/status` p95 35.7 s. Fixed with
   atomics; regression test holds the mutex and requires a sub-2-second answer.

## Harness defects found (not product)

- P1 waited for a target count the daemon never wrote (500 requested, 200
  written); the target now comes from the seeded count the daemon reports.
- The start-of-run cleanup deleted 670 files *mid-phase*, moving the baseline it
  was being measured against. Cleanup is now opt-in, and every run gets its own
  sandbox directory.
- P4 seeded `f0950000.bin…` but its edits asked for `f0000000.bin…` (testgen
  names files from `StartAt`); the phase was editing files it never created.
- `waitFiles` waited out `safetyInterval` (12× the last walk, clamped) instead
  of asking for a scan; it now nudges the seeding node while it waits.

## Remaining gap: P3

Detection of a change made over SMB is one scan cycle, because:

- the watcher runs (`watcher: watching /mnt/user/assets (108391 dirs)`, healthy
  inotify limits, no errors) but shfs delivers no events for SMB writes;
- `testdata`'s mtime read 19:22 while a subdirectory was created at 22:07, so a
  directory-mtime poller would be blind for the same reason;
- the walk is single-threaded: 1,673 entries/s on Tower (disk-contended),
  4,068/s on NAS.

Parallel walking is the only remaining lever that reaches sub-minute detection.

## Detection latency, measured (not predicted)

Probes on the live pair, timestamps from the daemon's own status:

| Event | Detected | Indexed |
|---|---|---|
| One file written over SMB | watcher fires, scoped pass starts **5 s** later | **~45 s** |
| 100 files written at once | same pass, all 101 entries walked | **84 s** (was ~5 min) |
| 500 files written at once (old tree) | two scoped passes needed previously | one pass after the settle-age fix |

The 84 s is not the walk (no walk ran) and not the write (84 ms). It is the
scoped pass itself: the settle gate now promotes files whose own mtime is older
than the quiet window on first sight (the shape of every bulk import), and what
remains is rename detection listing the whole index whenever a pass finds
changes — the documented next fix.

A single saved file being **seconds to a minute** is the number that decides
whether the sync feels instant, and it is now in that range on this share.
The 15-40 minute figures that appear earlier in this file describe the FALLBACK
walk, which only applies to changes the watcher misses.

## Open items, each with a specified fix

1. Whole-directory deletes wait for a walk (a scoped pass cannot observe a scope
   root that no longer exists). `docs/audit-known-issues.md` §5.
2. Rename detection lists the full index on any pass that finds changes — the
   ~60 s tail of an 84 s pass. Limiting it to the pass scope would break
   cross-directory moves whose two halves arrive in different passes.
3. The daemon holds handles on files it unlinks, so shfs leaves `.fuse_hidden`
   placeholders that make a directory unremovable until restart. §4.
