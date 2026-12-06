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

## Phase 1 — the commit tax: MEASURED, TARGET ALREADY MET

The plan opened with "8–11 s per commit". That figure was wall-clock between log
events while the index had a SINGLE connection held by a full scan: it was
queueing, not committing, and the WAL read pool (0.1.173) already removed it.

Measured with the Phase 0 instrument on 0.1.187:

| Operation | Transactions | Mean | Worst |
|---|---|---|---|
| 5-file seed batch | 1 | 1.27 ms | 1.27 ms |
| 500-file batch | 2 | 6.09 ms | 10.92 ms |

EXIT p99 < 20 ms is met. Remaining work here is only verification under a live
walk (a batch landing while a pass applies) and, if it regresses, the CoW /
checkpoint tuning below — kept for that case:

- `chattr +C` on the index directory (BTRFS CoW on the cache pool).
- `wal_autocheckpoint`, `journal_size_limit`, `mmap_size`, `checkpoint(TRUNCATE)`
  at pass end.

## Phase 2 — sub-second detection (IN PROGRESS)

STATUS: item 1 shipped in 0.1.189. A scoped pass no longer lists every live row
to find rename sources; it asks for tombstones, its own scope, and entries whose
(size, mtime) matches an added path (files_meta, schema 2). The first attempt at
this listed only the scope and the suite caught it turning a cross-directory
rename into add + delete + a full peer re-upload — the meta query exists because
of that test, not in spite of it.

- Rename detection off the hot path: an incrementally maintained map of recent
  tombstones keyed by (size, mtime), plus a small persisted "vanished" journal,
  replacing the full index scan any pass-with-changes currently performs.
- Deletes from absent scope roots: feed the subtree into the existing
  confirmation gate instead of waiting for a walk.
- Orphan repair with a stat guard (a blind tombstone can lose a file).
- EXIT: change visible < 2 s; delete < 5 s; scoped pass < 50 ms CPU per 100 paths.

### Phase 2 findings so far (measured on the live pair)

| Stage | Cost before | Status |
|---|---|---|
| rename prefilter (full table list) | ~60-80 s per change-carrying scoped pass | fixed: tombstones + scope + `(size, mtime)` lookups via `files_meta` |
| case-collision check (full table list) | 35+ s per scoped pass with an add | fixed: full walks only |
| `Index.Stats()` (6-way aggregate, 2 LIKEs) | **2.9 s**, called every 5 s | open — a permanent background tax |
| pass start, `walking` with walked=0 | ~29 s | open — waits on the sync planner's index work |

Also learned: the walk itself is 304 s for a tree the filesystem stats in 36.5 s,
because it does one index lookup per entry. That is Phase 4's headline (bulk
per-directory reads first, then parallel walkers).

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

Phase 1 is closed by measurement: commits are milliseconds, so nothing is
starving on them. The remaining multiplier is O(index) WORK per round (full
scans in rename detection and deletion planning), which is Phase 2. Phase 0 before everything: two wrong diagnoses in the session
that produced this plan were both inferences that a measurement would have
settled in minutes.

## Working mode (from the 0.1.203 cycle)

Deploying per change costs a Tower restart plus a ~13-minute startup walk of
1.17M entries, and that wait has been the bottleneck in this programme, not the
code. From here: implement and verify locally (unit tests, `go test ./internal/...`,
lint), commit to the branch, and push/deploy ONE batch when several items are
green. No per-change deploys.

The stage timings shipped in 0.1.203 publish themselves on the next natural
scoped pass, so the data for the next decision arrives without a deploy at all.

### Next batch

1. **Stage-led fix** — read `scoped.stages` from a real pass and fix whichever
   stage owns the 12 s (settle read, walk, rename, delete, publish). Instrument
   before changing anything; three earlier guesses at the deletion rule were
   wrong and each cost a test cycle.
2. **Phase 3 — remote block delta for large files.** Today a modified multi-GB
   .max/.blend is re-sent whole. Plan: a rolling block index (content-defined
   chunks) stored beside the file hash, a request/response pair on the sync
   protocol, and the receiver assembling into the temp file it already uses. The
   settle gate is untouched: a delta still lands as a temp file and is renamed
   into place.
3. **Phase 4 — parallel walking.** The walk is one goroutine over shfs at
   ~1,354 entries/s. Split the tree at a shallow depth into N subtrees walked
   concurrently, with per-directory reads batched (single `Readdir` per
   directory rather than a stat per entry). Both changes are local to the
   scanner; the settle gate, rename detection and deletion confirmation are
   unchanged because they operate on the resulting change set.
4. **Phase 5 — nightly chaos** on the pair, scoped to `testdata/`, with the
   guard rails already in `cmd/audit`.
