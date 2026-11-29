# Battle-test audit: 3D-artist workload on the production folder

Status: design + scaffold. `cmd/audit` implements `backup`, `restore-check`,
`seed`, `snapshot`, `check` and `plan`; the remaining phases land one per pass.

## Why an audit rather than more unit tests

Every defect of the last two days was invisible at small scale and obvious at
1.06M files:

| Symptom | Cause | Only at scale because |
| --- | --- | --- |
| "0 pending" while 730 MB moved | pending is a snapshot taken at plan time; the refresher is skipped during a round | a round runs for hours |
| round never finished | 5 s status refresher counted open events by scanning 1.38M rows, holding the events lock | the log grows with file count |
| 30 s per file | each applied file tripped a watcher pass, which listed the whole index to find deletions | the index is 1M rows |
| full index re-sent per retry | delta marker only advanced when a session completed | the index is 2.1M change records |

So the audit runs on the **production daemons and the production index**, and
asserts on *time*, not only on final equality.

## Correction to the first draft

The first draft proposed a second sandbox daemon with its own database. That was
wrong for this case: the defects live in paths whose cost is the row count of the
real index, and a fresh database has none of the real history behind it. The
audit runs against the live pair.

Safety comes from **where the audit is allowed to write**, not from a different
database. The daemon already has the primitive:

- `POST /api/folders/{id}/testdata` writes only under `<root>/testdata/`
  (`testgen.resolve` refuses anything else), needs `"confirm": true`, and is
  capped at 200,000 files / 8 GiB per call.
- Generation is deterministic (`seed`, `mtime`, `gap_seconds`), so the same spec
  produces byte- and mtime-identical corpora.

So: a new top-level folder in the share — `testdata/audit-*` — and every mutation
of this audit happens inside it. Nothing else is written, renamed or deleted.

## Safety model

1. **Database backup first, both nodes.** `GET /api/backup` streams a tar.gz with
   `config.yaml`, `cert.pem`, `key.pem`, and a **consistent per-folder index
   snapshot** taken with `VACUUM INTO` (`index/<folder>.db`), plus a MANIFEST
   that documents restore. P0 downloads it, records the sha256, and verifies the
   members. `audit restore-check` verifies an archive is complete and its index
   snapshots carry a valid SQLite header before anyone replaces a live file.
2. **Writes are confined to `testdata/`.** The generator refuses to leave that
   subtree; the harness refuses to run a phase whose dir does not start with
   `testdata/`.
3. **No mass-delete phase.** Removed on request. The audit never deletes user
   data and does not test the deletion guard by deleting half a folder. Teardown
   removes only the `testdata/audit-*` subtree it created, as an explicit last
   step.
4. **Outside-the-sandbox invariants**, asserted every phase:
   - `files` and `size` change by exactly the sandbox's own delta;
   - `drift_missing`/`drift_unknown` stay 0;
   - no path outside `testdata/` appears in the operations the harness issued.

If an invariant fails, the run stops and reports; nothing else is touched.

## Corpus (inside `testdata/`, built through the daemon)

| what | how | why |
| --- | --- | --- |
| 300k small files (≈1 KB) | two `testdata` calls (`files: 150000`) | row-count work: plan/scan/lock paths all run O(index) |
| 40 large files, 2–8 GiB | `testdata` calls with `size`, 4 per call (8 GiB cap) | throughput and detection latency at artist sizes |
| 3D naming | generator names carry spaces, parentheses, mixed case | path handling differs from synthetic tests |
| byte-identical twins | same `seed` on both nodes | "in sync" must mean identical content, not similar |

Disk: ≈290 GB of the 9.6 TB free. Rows added: 300k on top of 1.06M — that is the
point: every O(index) path now runs on ~1.36M rows.

## Phases and gates

Each phase records `/metrics` before/after, samples `/api/status` every 2 s and
goroutines every 10 s. **A phase fails on its numbers.** The sampler fails the run
if a sync-path goroutine is blocked > 30 s in a lock or a DB call, or if
`/api/status` p99 > 1 s — the detector for every stall found so far.

### P0 — Backup and baseline
- `audit backup` both nodes; verify members; record sha256 and versions.
- Record `files/size/drift/last_sync`; confirm the pair is healthy before
  anything is written.
- Measure raw throughput on the same link/disk (plain copy over the same path) —
  every later MB/s is a percentage of this.

### P1 — Seed and converge at scale
Two `testdata` calls on Tower (300k files) + 40 large files; NAS pulls.
- Gate: identical `files`/`size` on both nodes; convergence < 60 min; p95
  per-file latency < 5 s after the first 10k; round tail (last commit → round
  end) < 60 s; zero watcher-triggered full index scans.

### P2 — Large files
2 / 4 / 8 GiB, sequential, then two concurrently.
- Gate: time from generator close to visible+hashed on the peer; MB/s ≥ **60% of
  the P0 baseline**; `bytes_down` monotonic; no round restart; no conflict copy.

### P3 — Small-file latency, idle system
10 calls of 10 files, 10 s apart.
- Gate: p95 detect→visible < 5 s, p99 < 10 s. (Baseline before the watcher fix:
  ~30 s per item.)

### P4 — Concurrent edits (the safety mechanism)
The artist case: Tower creates `scene.max`; NAS `modify`s the same paths with a
different seed; Tower `modify`s again while NAS's version is in flight. 20×.
- Gate: exactly one live file per path; its content equals one of the two later
  saves; the other survives as `.sync-conflict`; no tombstone; both versions
  recoverable.

### P5 — Save-and-rename
Write-then-rename over the live file, 50× each side — how Max and Maya save.
- Gate: one live file on the peer; no `.tmp` residue; no duplicate versions; no
  spurious conflict.

### P6 — Move economy
20 directory renames inside the sandbox (≈500 files moved).
- Gate: `bytes_up` grows by < 1% of the moved bytes (a move must not
  re-transfer); peer ends byte-identical.

### P7 — Walk vs watcher
Start a full walk on NAS, then add a file on Tower 10 s in.
- Gate: visible on NAS < 30 s **while the walk runs**; the walk completes without
  tombstoning it.

### P8 — Crash mid-transfer
Restart the NAS daemon during an 8 GiB transfer.
- Gate: after restart the file completes, hash matches, no partial file at the
  final path, no duplicate index rows, `integrity_check` ok.

### P9 — Integrity and invariants
- `PRAGMA integrity_check` on both index DBs, run against the backup snapshot so
  the live file is never opened for writing.
- `drift_missing/unknown` = 0; counts equal; conflict count equals P4's.
- Outside-the-sandbox invariants hold.

### P10 — Teardown (explicit, last)
`testgen cleanup` of `testdata/audit-*` on one side; the peer follows.
- Gate: both indexes return to their P0 counts; drift 0; backups still on disk.

## Report

`audit-report.json` + a one-page summary: convergence time, p50/p95/p99 per-file
latency, large-file MB/s vs baseline, round tail, API p99, every failed gate with
its measured value, and the sha256 of both backups.

## What must be true before the audit means anything

- Both boxes on the same binary (recorded in the report).
- Nothing else saturating the array during P1–P3 (a busy Immich/Resilio run makes
  throughput numbers meaningless — measure the baseline in the same window).
- `testdata/` is not excluded by an ignore rule on either side.

## Open decisions

1. Sandbox dir name: `testdata/audit-2026-11` (default) — inside the folder, so it
   syncs like any other content.
2. Corpus size now: 300k files / ≈290 GB (≈40 min to seed through the API). A full
   1.06M-file sandbox is possible (six calls) but triples every phase; recommend
   300k first, then one overnight run at full size.
3. Where the harness runs: this Windows box over the control APIs. Only P0's raw
   baseline wants a mapped share; everything else runs through the daemon.
