# Battle-test audit: 3D-artist workload at production scale

Status: design + scaffold. `cmd/audit` implements `plan`, `gen` and `check` today;
the mutating phases are specified here and land one per pass.

## Why an audit rather than more unit tests

Every defect of the last two days was invisible at small scale and obvious at
1.06M files:

| Symptom | Cause | Only at scale because |
| --- | --- | --- |
| "0 pending" while 730 MB moved | pending is a snapshot taken at plan time; the refresher is skipped during a round | a round runs for hours |
| round never finished | 5 s status refresher counted open events by scanning 1.38M rows, holding the events lock | the log grows with file count |
| 30 s per file | each applied file tripped a watcher pass, which listed the whole index to find deletions | the index is 1M rows |
| full index re-sent per retry | delta marker only advanced when a session completed | the index is 2.1M change records |

So the audit runs against a folder with **the same row count**, not a toy corpus,
and asserts on *time*, not just on final equality.

## Safety model: the production database is never the subject

The audit runs on **two sandbox daemons**, one per box, alongside production:

- Tower: share `/mnt/user/audit`, meta `/config-audit`, API `:55656`
- NAS-02: share `/mnt/user/audit`, meta `/config-audit`, API `:55656`
- Same binary as production (that is the point — you audit what you ship).

Nothing under `/mnt/user/Assets` or its index is opened by the harness. The
production row count is reproduced by *generating that many entries*, not by
borrowing the real database:

- 300,000 small files (worst case for row-count work: one row per file, and the
  plan/scan/lock paths all run their O(index) code)
- 40 large files at 2–8 GB (worst case for throughput)
- directory depth and naming that matches 3D work: `Shot_010_final v3.max`,
  `textures/wood_diffuse.1001.exr`, spaces, parentheses, unicode

Disk cost ≈ 250 GB of the 9.6 TB free. Time: corpus generation ~5 min, full audit
~90 min.

**Production integrity is still asserted**, read-only, either side of the audit:
`PRAGMA integrity_check` on a *copy* of the production index (never the live
file), plus frozen counters (`files`, `size`, `tombstones`) and that
`last_sync` keeps advancing during the window. Any deviation aborts the audit.

If you want the audit pointed at the real 1M-row database instead, the only safe
form is a third daemon on a *copy* of the share (copy-on-write or a snapshot),
because phases 5–7 deliberately delete and restore content.

## Phases and gates

Every phase records `/metrics` before and after, samples `/api/status` every 2 s,
and dumps goroutines every 10 s. A phase FAILS on its gates; it does not "note
and continue". The sampler also fails the phase if any sync-path goroutine is
blocked > 30 s in a lock or a database call, or if `/api/status` p99 > 1 s —
that is the detector for the class of defect we keep finding.

### P0 — Baseline and integrity
- `check` both daemons, both sandbox folders empty, production untouched.
- Gate: `PRAGMA integrity_check` = ok on all sandbox DBs; production counters
  unchanged.

### P1 — First convergence at scale
Seed 300k files + 40 large files on Tower; do not touch NAS.
- Gate: both indexes reach the same `files`/`size` counts; wall clock recorded;
  p95 per-file latency < 5 s for small files; large files ≥ 60% of the raw
  `dd`/SMB baseline measured in P0 on the same link; round tail (last file
  committed → round end) < 60 s.

### P2 — Large-file throughput and detection latency
Write 2 / 4 / 8 GB files, one at a time then two concurrently.
- Gate: time from `close()` to visible+hashed on the peer; MB/s vs baseline;
  no round restart; `bytes_down` monotonic.

### P3 — Small-file latency under an idle system
Create 100 files 10 s apart on Tower.
- Gate: p95 detect→visible < 5 s, p99 < 10 s, zero full-index scans triggered
  by the watcher (asserted from `renameListHook` counters exposed in metrics,
  or by goroutine sampling).

### P4 — Concurrent edits (the safety mechanism)
The 3D-artist case, in order:
1. Tower creates `scene.max` (v1).
2. NAS edits it → v2 propagates.
3. Tower edits it while v2 is still in flight → v3.
- Gate: exactly one live file; its content is one of the two later saves; the
  other survives as a `.sync-conflict` copy; no tombstone; nothing silently
  overwritten. Repeat 20× to catch a race, not a lucky ordering.

### P5 — Save-and-rename churn (how Max/Maya actually write)
Write to `scene.max.tmp`, then rename over `scene.max`, 50× on each side.
- Gate: peer sees one live file, no `.tmp` residue, no duplicate versions, no
  conflict copies (a same-size rewrite is not a concurrent edit).

### P6 — Rename/move economy
Rename 500 files and 20 directories on Tower.
- Gate: `bytes_up` on Tower grows by < 1% of the moved bytes (moves must not
  re-transfer); peer ends byte-identical.

### P7 — Deletion safety and the guard
Delete 0.3% (guard below threshold) then 50% (guard trips).
- Gate: below threshold, peers delete; above, nothing is unlinked, hold copies
  exist and `pending_deletions` is visible; restore from hold returns the exact
  bytes.

### P8 — Walk vs watcher (the feature just built)
Start a full walk on NAS, then create a file on Tower 10 s in.
- Gate: the file is visible on NAS within 30 s *while the walk runs*; the walk
  completes without tombstoning it; no index scan per watcher pass.

### P9 — Crash mid-transfer
Restart the NAS daemon during an 8 GB transfer.
- Gate: after restart the file completes, hash matches, no partial file is
  visible at the final path, `integrity_check` ok, no duplicate index rows.

### P10 — Final integrity
- Gate: `integrity_check` ok both sides; `drift_missing/unknown` = 0; counts
  equal; conflict count equals what P4 created; production untouched.

## Report

`cmd/audit` writes `audit-report.json` (per-phase: gates, measured values,
metrics deltas) and a one-page markdown summary with the numbers that matter:
convergence time, p50/p95/p99 per-file latency, large-file MB/s vs baseline,
round tail, API p99, and every failed gate with its measured value.

## What must be true before the audit means anything

- Both boxes on the same binary (record `version` in the report).
- Nothing else saturating the array during P1–P3 (a busy Immich/Resilio run makes
  throughput numbers meaningless — measure the baseline in the same window).
- The sandbox folders are not shared with production peers (separate daemon
  instance, separate peer config).

## Open decisions

1. Sandbox share paths and ports (`/mnt/user/audit`, `:55656` proposed).
2. Corpus size: 300k files / 250 GB (proposed) vs the full 1.06M / 8 TB. The row
   count is what breaks us; 300k reproduces every O(index) path in ~90 min
   instead of ~2 days.
3. Where the harness runs: Windows here with the sandbox shares mapped, or on a
   box inside a container.
