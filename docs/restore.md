# Restore from a CrossSync backup

`GET /api/backup` (and `audit backup -url … -out …`) produce a tar.gz of the
node's restore-critical state:

| member | what it is |
| --- | --- |
| `config.yaml` | topology: folders, peers, settings |
| `cert.pem`, `key.pem` | the node's TLS identity (treat like a password) |
| `index/<folder-id>.db` | per-folder index, snapshotted with `VACUUM INTO` (consistent while running) |
| `MANIFEST.txt` | the same list, with what is *not* included |

File content is not in the backup: the share itself is the data. The index is
derived state, but restoring it avoids a full re-walk of a million files.

## Verify an archive before you use it

    audit restore-check -archive backup.tar.gz

It must report at least one valid `index/*.db` (checked by SQLite file header),
`config.yaml` and `MANIFEST.txt`. If it does not, do not restore: re-take it.

## Restore procedure (per node)

1. Stop the daemon (container or service). The index must not be open while it is
   replaced; copying a live SQLite file corrupts it.
2. Keep the current state in case this restore is the mistake:

       cd /config && tar czf /config/pre-restore-$(date +%s).tgz config.yaml *.db

3. Extract the archive to a scratch directory and check the identity files:

       mkdir -p /config/restore && tar xzf backup.tar.gz -C /config/restore
       ls -l /config/restore

4. Put the files in place (paths are the daemon's defaults; `meta_dir` may differ
   if the config sets it):

       cp /config/restore/config.yaml /config/config.yaml
       cp /config/restore/cert.pem /config/cert.pem
       cp /config/restore/key.pem  /config/key.pem
       cp /config/restore/index/<folder-id>.db /config/<folder-id>.db

   `events.db` is history and is intentionally not restored — it is rebuilt
   empty, which is also why an event log can never be the reason a restore fails.

5. Start the daemon and verify before trusting it:

       curl -s localhost:55556/healthz
       curl -s localhost:55556/api/status | jq '{version, folders: [.folders[] | {id, files, size, pending_files, drift_missing, drift_unknown}]}'

   Counts must match the pre-incident numbers; `drift_*` should be 0. The daemon
   runs `PRAGMA quick_check` on the index at startup and refuses to serve a
   structurally broken one rather than "repairing" it silently.

6. Let one sync round complete (`last_sync` advances, pending drains). If the
   index restored is older than the disk, the walk reconciles it — differences
   show up as drift first, never as deletions (a deletion needs an absent path
   confirmed by a targeted stat and a settled scan).

## What this does not cover

- **File content.** Restoring the index does not restore files. CrossSync is not
  a backup of the share; the array's own snapshots are.
- **Peer identity.** Restoring `config.yaml` on a *different* machine makes it
  claim the original's device id. Restore a node's identity only onto itself.
- **A restore is the last resort.** For "I want yesterday's version of one file",
  use the folder's `.sfx-versions` archive or the peer itself — not this.
