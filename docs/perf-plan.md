# Performance plan — "fastest possible"

Committed roadmap. Every phase has an exit criterion measured by the instrument
built in Phase 0, not by an argument. After each checkpoint the work in progress
and the remainder are reported.

Guiding constraint from the operator: **files are needed soon, not eventually.**
There is no bandwidth-cap, scheduling or "off-hours" work in this plan; speed is
the product. Recency beats size in every prioritisation decision.

## Phase 0 — the instrument (in progress)

`cmd/audit perf` measures, on the live pair, into one report:

| Metric | How |
|---|---|
| commit latency p50/p99 | daemon counter around every index write (Put, PutBatch) |
| walk rate | `scans.walked` delta over a sampling window, versus a `find` floor |
| detection: single file | SMB write → folder file count changes |
| detection: 100 files | bulk write → count changes |
| detection: directory delete | delete → count falls |
| transfer throughput | big-file seed → peer `bytes_down` delta ÷ time, MB/s and % of link |
| edit cost | 1-byte edit of the big file → bytes re-sent (target <1% of file) |
| small-file batch | 10k files → end-to-end files/s |

Exit: a single command produces that table, and it is the regression gate for
every later phase.

## Phase 1 — kill the commit tax

Measured: **8–11 s per commit** on the live index. WAL + `synchronous=NORMAL` on
SSD should be single-digit milliseconds. Every subsystem is multiplied by this.

- Confirm the cause (BTRFS CoW on the cache pool vs WAL checkpoint pressure on a
  2.5 GB file); `chattr +C` the index directory where applicable.
- Tune `wal_autocheckpoint`, `journal_size_limit`, `mmap_size`, and run
  `checkpoint(TRUNCATE)` at pass end.
- EXIT: commit p99 < 20 ms; a 64-entry batch < 100 ms.

## Phase 2 — sub-second detection

- Rename detection off the hot path: an incrementally maintained map of recent
  tombstones keyed by (size, mtime), plus a small persisted "vanished" journal,
  replacing the full index scan any pass-with-changes currently performs.
- Deletes from absent scope roots: feed the subtree into the existing
  confirmation gate instead of waiting for a walk.
- Orphan repair with a stat guard (a blind tombstone can lose a file).
- EXIT: change visible < 2 s; delete < 5 s; scoped pass < 50 ms CPU per 100 paths.

## Phase 3 — line-rate large files

- Remote delta: both sides hold per-file block hashes; request only mismatching
  block ranges instead of the whole file.
- Parallel block streams per file (4–8), adaptive block size for large files,
  zero-copy send on the sender.
- Hot lane: newest-first pull order plus a reserved lane so a just-saved file
  jumps a large backlog. (Today's `pull_order` is `smallest`, which is wrong for
  this workload.)
- EXIT: ≥90% of a 10GbE link with 4 streams; 5 GB in < 60 s; a 1-byte edit
  re-sends < 1% of the file.

## Phase 4 — scale to 10M entries

- Parallel walking (8 walkers → the filesystem stat floor instead of 304 s).
- Sharded or per-directory index so no hot path scans the whole table.
- Directory-budgeted watching (108k watches today; 10M files ≈ 1M dirs).
- EXIT: 10M entries, full walk < 5 min, detection < 2 s, RSS < 2 GB.

## Phase 5 — prove it continuously

Nightly on a staging pair: the audit phases plus chaos — `kill -9` mid-transfer,
disk full, network flap, SMB drop, clock jump — asserting convergence and zero
loss, with history. The four defects the audit found came from one afternoon of
realistic use; this makes that continuous.

## Ordering rationale

Phase 1 before Phase 3: at 10 s per commit, a perfect transfer pipeline starves
on index writes. Phase 0 before everything: two wrong diagnoses in the session
that produced this plan were both inferences that a measurement would have
settled in minutes.
