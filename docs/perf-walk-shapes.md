# Restating the walk

The current walk is one `lstat` per entry, 1.17M of them, at the share's ~0.6 ms
round trip — ~11 minutes, and measured as such (1,354 → 1,782 entries/s across every
optimisation; concurrency saturates at 4, index shapes do nothing). Treating that as
a floor was wrong: the floor is one **metadata round trip per DIRECTORY**, and there
are 108,391 directories, not 1.17M entries.

## The four shapes, with their arithmetic

Cost basis from measurement: a metadata round trip on this share is ~0.6 ms, and shfs
serves ~4 concurrently (8 workers measured slower than 4).

### Shape A — readdir only, compare name sets (~10× fewer round trips)

`ReadDir` returns every entry's name and `d_type` in one call. That is one round trip
per directory. Compare the returned name set against the index's known children of
that directory:

- **same names, same dirent types** → nothing was added, removed, renamed or
  type-changed. No per-entry stat needed.
- **any difference** → stat only the entries that differ (usually a handful).

Cost: 108,391 round trips ÷ ~4 concurrent × 0.6 ms ≈ **16 s** for the structural check,
against ~11 minutes today. That is the 4× and then some, and it is derived from the
observed directory count rather than hoped for.

What it does NOT catch: a file whose CONTENT changed with its name and size unchanged.
That is the case the stat was buying, and it is exactly what a watcher exists for.

### Shape B — directory mtime as the pruning signal

A directory's mtime moves when an entry is created, removed or renamed inside it; it
does not move when a file's contents change. So:

- dir mtime unchanged **and** name set unchanged → skip the subtree entirely, without
  even reading it (one stat per directory instead of one readdir per directory).
- dir mtime changed → readdir that directory and stat what moved.

Cost: 108,391 stats ≈ **65 s serialised, ~16 s at 4-way**. Strictly better than A when
most of the tree is cold, which for an asset library it is — but it trusts the
filesystem's mtime, so it needs A as the fallback whenever the mtime cannot be trusted
(mover moving files between disks, shfs merging, clock changes).

Needs: directory mtimes stored in the index (schema), which we do not track today.

### Shape C — rotating deep verify (the backstop for content changes)

Neither A nor B sees a content-only change. The watcher catches most, but the watcher
has been observed blind to some SMB writes, so something has to re-read the truth on a
schedule:

- stat a rotating slice of the tree each pass (e.g. 5% chosen by hash of the path), so
  every file is verified once every ~20 passes;
- at Shape A speed (16 s/pass) that is a **full deep verification roughly every 5–6
  minutes**, versus one every 11 minutes today — better coverage AND cheaper.

The rotator is deterministic (hash of path), so coverage is even rather than
probabilistic.

### Shape D — fewer calls at the kernel level

`readdirplus` with a non-zero `attr_timeout`: the kernel caches attributes as it
returns directory entries, so the follow-up `lstat` is a cache hit. If the shfs mount
already has it, Shapes A and C get cheaper still with no code change. Unverified — I
have not been able to read the mount options on the box.

### Shape E — scan the disks, not the share (scan-only, verified)

Read `/mnt/disk*/<share>` and merge in memory to reach native XFS/Btrfs metadata speed.
Constraints, per the operator: **file reads and writes stay on `/mnt/user`**; this is a
scanning path only. Needs a verifier — the merged per-disk tree must equal a fuse walk
(count and a sampled set of paths) before it is trusted, plus handling for a share
split across disks. Highest payoff, highest proof burden; last.

## What gets built

1. **Shape A + C** — name-set comparison with a rotating deep verify. No schema change,
   no trust in any new signal, and the structural check is already 40× cheaper by the
   directory count. Tests: a changed name set is detected; a content-only change is
   caught by the rotator within K passes; an unchanged tree reports nothing.
2. **Shape B** — add directory mtimes and prune cold subtrees, keeping A as the
   fallback when an mtime is missing or the directory is on a different disk.
3. **Shape D** — mount options, once verified.
4. **Shape E** — only after A–C are measured and the verifier exists.

## Invariants

- The walk must never report a deletion it did not observe: a directory it could not
  read is an error, not an empty directory.
- A skipped subtree must be recorded as "verified at T", never as "absent", so the
  deletion rule keeps its two-observation gate.
- Content-only changes must still be caught within a bounded number of passes; the
  rotator's coverage period is part of the contract, not an implementation detail.
