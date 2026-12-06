# Phase 3–5 implementation plans

Draft designs so implementation can move without re-deriving the shape. Written to
be edited as the code teaches us more; the only parts meant to be binding are the
**Invariants** sections, because those are the things a later optimisation must not
quietly trade away.

---

## Phase 3 — remote block delta for large files

### The problem, measured

A modified multi-GB `.max`/`.blend` is re-sent whole. The audit's P6 pinned the
current honest behaviour: an untouched file costs **0 bytes** (hash equality), but a
one-byte change costs the entire file. For a 4 GB `.max` on a 2 MB/s uplink that is
~33 minutes of link time for a save that changed four blocks.

### Design: receiver-driven chunk index (rsync shape, not sender-driven)

The receiver — the side that **has** an older copy — is the one that knows what it
can reuse, so it drives:

1. **Sender** offers `(path, size, mtime, fullHash)` for a candidate.
2. **Receiver** looks up its own copy of that path. If it has one, and the size
   ratio is within bounds (`oldSize/newSize >= 0.6`), it builds a chunk index of its
   copy and sends `MsgDeltaIndex{path, baseHash, chunkHashes[]}`.
3. **Sender** chunks its new copy with the same content-defined algorithm, matches
   chunk hashes against the receiver's list, and sends only the runs it must:
   `MsgDeltaChunk{path, index, bytes}` for the missing chunks plus the placement
   list (`MsgDeltaPlan{orderedChunkIDs[]}`).
4. **Receiver** assembles into its **existing temp file**, verifies the whole-file
   hash, then renames into place — exactly as a full transfer does.
5. Any mismatch at step 4 (hash, size, missing chunk) ⇒ **fall back to a full send**
   for that file. A delta is an optimisation, never a correctness dependency.

### Content-defined chunking

- Rolling-hash (FastCDC-style) chunking, target **1 MiB**, min 256 KiB, max 4 MiB.
- Rationale: an insertion/removal in a large binary shifts all downstream bytes, so
  fixed-size blocks would match almost nothing after the edit point. CDC bounds the
  damage to the chunk containing the edit plus one.
- CPU ~200–400 MB/s single-core; memory per file is the index only
  (4 GB / 1 MiB = 4096 entries × 24 B ≈ 96 KiB). No whole-file buffering.

### Cached index

`blocks(file_version, idx, offset, len, hash)` keyed by the **file's content hash**,
not the path — so a renamed file keeps its index and the cache is invalidated by
identity, not by name. New table, `schemaVersion = 3`; rows are dropped with the
version they describe (a GC pass, not a foreign-key cascade, since versions are
immutable). Building an index is lazy: only when a delta is proposed for that file.

### Protocol additions

Append-only, following the existing rule that new `MsgType`s go at the end:

```
MsgDeltaIndex  // receiver -> sender: base hash + chunk hash list
MsgDeltaPlan   // sender -> receiver: ordered placement (chunk IDs / raw byte runs)
MsgDeltaChunk  // sender -> receiver: one chunk's bytes
MsgDeltaEnd    // sender -> receiver: total bytes, chunk count, sanity totals
```

Each carries the transfer's existing session/transfer ID so one connection can
carry a delta for a different file than the one before it.

### Where it plugs in

`internal/transfer` already owns temp-file creation, hashing and rename; the delta
path is a second **source** for the same sink. `internal/sync` decides *whether* a
file is a delta candidate (size threshold `sync.delta_min_bytes`, default 64 MiB,
and an unchanged path on the receiver).

### Invariants (must survive review)

- A delta **never** bypasses the settle gate: bytes land in a temp file, the file is
  renamed only after a full-content hash matches the announced hash.
- A peer that has no index, a short index, or a corrupt base **must** still receive
  the file whole. Delta failure degrades to full transfer, never to a partial file.
- No partial write is ever visible under the real name — the same guarantee P6 and
  P4 already assert.

### Tests

| Test | Asserts |
| --- | --- |
| `TestCDCChunkBoundaries` | insertion at head/middle/tail re-chunks O(1) regions, not all |
| `TestDeltaRoundTrip` | random base + random edit → assembled bytes == new file, byte-exact |
| `TestDeltaFallsBackOnCorruptBase` | wrong base ⇒ full send path taken, file correct |
| `TestDeltaNeverPublishesPartial` | kill mid-delta ⇒ no final-named file, temp cleaned |
| `TestDeltaIndexCacheByHash` | rename keeps the index; content change invalidates |
| P6 extension | 512 MB file, 1 MB edit ⇒ bytes transferred < 5% of file size |

### Acceptance

- A 1 MB edit in a 512 MB file transfers **< 5%** of the file size and completes in
  under 10 s on the LAN pair.
- Zero behavioural change for files under the threshold.
- Full-transfer fallback rate is measurable (counter on the folder status).

### Effort and risk

Largest item in the programme: chunker + index table + 4 message types + engine
wiring. The in-repo `hash` package already produces whole-file digests, so the
chunker is the only new algorithm. Main risks are CDC CPU on an already busy node
(run it on the sender, bounded to one worker per transfer) and shfs read
amplification (mitigate with 1 MiB reads, matching the existing block size).

---

## Phase 4 — parallel walking and batched directory reads

### The problem, measured

Tower walks at **1,354 entries/s** (1.17M entries ≈ 14 min); NAS at **4,068/s**.
The walk is single-goroutine and shfs metadata-latency bound, so most of that time
is waiting on a FUSE round trip, not on CPU.

### Design: bounded worker pool over a directory queue

- One producer seeds the queue with the walk roots; **N workers** (`scan.walk_workers`,
  default 4, tuned by measurement) each pop a directory, read it in **one**
  `os.ReadDir` call, emit its entries, and push subdirectories back.
- Entries go through the existing change stream; the consumer (hashing, rename
  detection, deletion confirmation) already operates on the completed change set, so
  ordering is irrelevant to correctness — the pass still fully walks before deciding.
- Bounded queue (e.g. 4×N) for backpressure; a worker pool that outruns the index
  writer must block, not buffer the tree in memory.

### Why this is safe to do after the fact

`detectRenames` and `confirmDeletions` run **after** the walk returns, on a complete
`seen` set. Parallelism changes only how that set is produced — the same property
that makes scoped passes safe today.

### Targets and tuning

- Target **4–8×** on Tower (metadata-parallel), accepted only if measured.
- Tune N against r_await/queue depth rather than picking a number: on shfs with
  spinning disks, too many concurrent directory reads can move the bottleneck to the
  platter. Record the sweep in `docs/audit-results.md` the way the hash-worker sweep
  was recorded.

### Tests

| Test | Asserts |
| --- | --- |
| `TestParallelWalkMatchesSequential` | same tree ⇒ identical change set |
| `TestParallelWalkBackpressure` | bounded memory: queue never exceeds cap |
| `TestParallelWalkIgnoresAndScope` | ignore matcher and scope rules unchanged |
| `TestParallelWalkSurvivesVanishedDir` | a directory removed mid-walk does not fail the pass |

### Acceptance

- Same change set as the sequential walker on the audit corpus (property test, not
  eyeballed).
- Measured ≥ 3× entries/s on Tower with the walk still completing before decisions.

---

## Phase 5 — nightly chaos

### What it is for

Every defect found so far came from a human-shaped scenario run by hand: a deletion
backlog, a rename during settle, a conflict copy on both nodes. Chaos makes those
scenarios run **unattended every night**, so a regression from a later optimisation
shows up as a failed nightly rather than a user complaint in three weeks.

### Design

`cmd/audit chaos`, cron at 03:00 on Tower, scoped to `testdata/chaos-<date>/`:

1. Seed a corpus (1,000 files, mixed sizes, some > threshold for Phase 3 paths).
2. For N minutes, two independent drivers (one per node) perform random operations
   at a controlled rate: create, append, truncate, rename, move between directories,
   delete, replace-with-same-size, create-then-delete, and edit-during-sync.
3. Record a manifest of every intended final state per node (path → content hash).
4. Converge: wait for both indexes to agree and for `drift` to be 0/0.
5. **Verify content**, not just counts: every final path exists on both nodes with
   the expected hash, and no path is missing on either side.
6. Emit `audit-runs/chaos-<date>.json` and raise a `chaos` event on failure.

### Guard rails

- Sandbox-only: the existing `guardSandbox` refuses any path outside
  `testdata/chaos-<date>/`; the cleanup step removes only that subtree.
- Bounded: rate and duration capped by flags; a run that overruns is cancelled, not
  allowed to eat the night.
- Never deletes real data: the manifest is additive, and a verification failure
  reports rather than repairs.

### Failure injection (later, optional)

Kill the daemon mid-transfer (container restart), drop the peer connection
mid-round, and skew one node's clock. All three are already reproducible by hand;
automating them is what turns "it worked when I tried it" into a guarantee.

### Acceptance

- 10 consecutive nightly runs green before the programme is called done.
- Any single seeded operation class can be replayed alone (`--only=rename`) for
  debugging, mirroring the `-phases` flag the existing audit runner already has.
