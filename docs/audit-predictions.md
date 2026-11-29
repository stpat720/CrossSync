# Audit predictions: ideal vs what the code says will happen

Written before running P1–P9, so a mismatch later is evidence rather than
hindsight. Every "predicted" line cites the code that decides it.

## P1 — Seed 300k files + 40 large, converge

**Ideal:** both indexes identical in under an hour; per-file latency a few ms;
the pair reaches steady state and stays there.

**Predicted by the code:**

- Seeding goes through `POST /api/folders/{id}/testdata`, which takes the folder
  lock for the whole call (`GenerateTestData` → `f.mu.Lock`), capped at 200k
  files/call. 300k = two calls, ~2–5 min on the array.
- The next scan sees 300k new files. Walk cost is stat-bound: measured ~1.2–1.5k
  entries/s on this share under contention → **+4 min** for the walk, plus hashing
  1 KB files (fast, but 300k × open/read/close is still minutes).
- Publishing is gated by the **stability gate**: `settle_scans 2` +
  `settle_seconds 10` (config.go `SettleThreshold`/`SettleQuietSeconds`). Nothing
  is offered to the peer until a file has been quiet for 10 s and seen twice.
  This is a safety feature (don't sync half-written files), and it is the reason
  P3's original "<5 s" gate was wrong.
- The peer pulls with K=4 files in flight, 4 MiB runs, 8-run window
  (`DefaultPullConcurrency`, `pull_run_kb`), bounded per folder per round by
  **64 MiB or 30 s** (`pullFolderTurnBytes/Seconds`). Small files therefore move
  at the per-file commit rate (fsync + batched index write, `pull_fsync` default
  on), not at link speed. At the ~10–30 ms/file the instrument measured once the
  watcher stall was removed, that is **roughly 2,000–6,000 files per 30 s turn**.
- Each round re-plans: the FIRST round rebuilds pending over the whole index
  (~2–3 min at 1.36M rows, `rebuildPendingLocked`); later rounds are deltas
  (protocol rev 3 ack) and update incrementally (`pending_incremental.go`), so
  the rebuild is paid once, not per round.

**Prediction:** 300k files converge in **1.5–2.5 h**, not 60 min. Large files add
their own transfer time (below). **Gate must be ≤3 h**, else the audit fails on a
correct system.

## P2 — Large files (2/4/8 GiB)

**Ideal:** link-rate transfer, detection within one settle window of the write
finishing.

**Predicted:** throughput is the Tailscale link, not the code: the pull path is a
4 MiB run window with 8 outstanding, which saturates a few MB/s but cannot create
bandwidth. Earlier measured 20.17 GB moved over this pair; a single 8 GiB file
should take **~30–90 min** depending on the path (direct vs relayed). Detection
adds the 10 s quiet window (a file being written is not offered, by design).
**Gate:** ≥60% of a baseline `dd` copy measured in the same window — a fixed MB/s
target would encode the link, not the software.

## P3 — Small-file latency

**Ideal:** a saved file appears on the peer "immediately".

**Predicted by the code:** impossible under 10 s, and that is correct behaviour:
`SettleQuietSeconds` default 10 means a file is only published after it stops
changing. Add one round (seconds) and the peer's apply: **p50 ≈ 11–13 s,
p95 ≈ 20 s**.
**Gate:** p95 < 20 s, p99 < 30 s, and the report must show the settle share, so a
regression in the watcher/round path is distinguishable from the gate doing its
job. If you want faster "new file" visibility, the lever is `settle_seconds`
(a safety trade, per folder) — not code.

## P4 — Concurrent edits (20×)

**Ideal:** one live file, one `.sync-conflict` copy, no lost update.

**Predicted:** the conflict policy default is `conflict-copy`; a concurrent
modify (neither vector dominates) produces a conflict copy beside the winner.
**Risk:** if the two `modify` calls land in different rounds, the second is a
normal update and **no conflict is created** — the test would pass vacuously. The
harness must fire both within one round window and verify the versions were
concurrent (both vectors advanced), not just that a conflict exists.
**Gate:** 20/20 pairs with both-advanced vectors; exactly 1 conflict copy each;
live content equals one of the two saves.

## P5 — Save-then-rename (50× per side)

**Ideal:** the peer sees one file, moved, no `.tmp`, no conflict.

**Predicted:** the tmp write is held by the settle gate (it changes twice within
10 s), the rename is paired by `detectRenames` (targeted stat + content match),
and the peer applies a move (`PlanMoves`/`ApplyMove`) with no transfer.
**Risk:** if the tmp file is scanned *between* write and rename and settles (slow
writer), it becomes an add+delete pair instead of a pure rename — correct, but it
costs one spurious version. **Gate:** 0 conflicts, 0 `.tmp` residue, and ≤1
version entry per file per 50 cycles.

## P6 — Move economy (20 dirs, ~500 files)

**Ideal:** peer bytes ≈ 0.

**Predicted:** directory renames arrive as per-file path changes; `PlanMoves`
pairs them by content and applies local moves. **Gate:** bytes_up < 1% of moved
bytes (a directory rename of 500 × 1 KB is ~500 KB; <5 KB is the bar).

## P7 — File created during a full walk

**Ideal:** visible on the peer < 30 s while the walk runs, never tombstoned.

**Predicted:** this is what `0.1.151` fixed (two scan slots, targeted-ENOENT
deletion confirmation) and `0.1.156` extended (a no-change watcher pass no longer
lists the whole index). **Gate unchanged:** < 30 s, walk completes, file present
afterwards.

## P8 — Restart mid-8 GiB transfer

**Ideal:** completes after restart, hash equal, no partial at the final path.

**Predicted:** the staged `.sfx-tmp` survives (resume), the round restarts, and
the *index marker is invalidated by the reconnect* (session id changes) so the
peer re-sends its index — at 1.36M rows that is minutes, not seconds. **Gate:**
file completes and hashes equal; **plus a measured "re-index time"** so a future
regression there is visible rather than blamed on the file.

## P9 — Integrity

**Ideal:** `integrity_check` ok, drift 0/0, counts equal, conflicts = P4's count.

**Predicted:** passes, provided every phase ran only inside `testdata/` (the
outside-delta invariant `cmd/audit diff` enforces).

## Gaps this analysis changes in the plan

1. **P1 gate 60 min → 3 h** (predicted 1.5–2.5 h). A 60-minute gate would fail a
   correct system and teach us nothing.
2. **P3 gate 5 s → 20 s p95**, with the settle share reported. The original gate
   contradicted the stability gate by design.
3. **P4 must prove concurrency**, not just the existence of a conflict file.
4. **P8 must measure re-index time** as its own number.
5. **Corpus for the first run: 100k files, not 300k** — same O(index) behaviour
   (index is already 1.06M rows), ~1 h instead of ~3 h, so a defect is found
   sooner. Full 300k is a second run once this is green.

No code gap was found in the transfer path by this reading; the gaps were in the
**gates**, which is exactly what this exercise was for.
