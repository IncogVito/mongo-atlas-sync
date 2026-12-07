# mongo-atlas-sync

One-way, near-real-time copy of a **local MongoDB database (primary)** to a
**remote MongoDB, e.g. Atlas (replica)**. Applications read and write the fast
local database; the remote copy is kept in sync in the background.

```
app ──► local MongoDB (replica set) ──change stream──► mongo-atlas-sync ──► Atlas
```

## How it works

| Situation on start | What happens |
|---|---|
| Saved resume token | Change stream resumes exactly where it stopped (no data loss across restarts) |
| No token, **local DB empty** | Bootstrap: remote → local copy (documents + indexes), then stream |
| No token, local DB has data | Reconcile, **local wins**: remote becomes an exact copy (upsert all, delete extras), then stream |
| Token no longer in the oplog | Same as above (reconcile, local wins) |

- The resume token is stored in the local database (`_atlas_sync_state`, never synced)
  **after** each event is applied → at-least-once delivery; all writes are idempotent.
- Events already waiting are drained in batches (up to `BATCH_SIZE`) and sent as ordered
  bulk writes — a burst of N local writes costs about one round trip to the remote, not N.
- After a bootstrap the stream starts at the end of the copy (the copy itself is not replayed).
- A failed write to the remote is retried with backoff **forever** — events are
  never skipped, so the copies cannot silently diverge.
- Propagated: insert, update, replace, delete, collection create/drop/rename,
  index create/drop. **`dropDatabase` is never propagated.**
- Local MongoDB must be a replica set (single-node `rs0` is fine) — change streams need the oplog.

## Configuration

Every setting can also be read from a file via `NAME_FILE` (Kubernetes / Docker secrets).

| Variable | Required | Default | |
|---|---|---|---|
| `LOCAL_URI` | yes | | Local MongoDB (primary) |
| `REMOTE_URI` | yes | | Remote MongoDB / Atlas |
| `DB_NAME` | yes | | Database synced on both sides |
| `STATE_COLLECTION` | | `_atlas_sync_state` | Where the resume token lives (local) |
| `BATCH_SIZE` | | `500` | Documents per bulk write in full copies |
| `STATUS_INTERVAL_MS` | | `300000` | Status log interval |
| `LOG_LEVEL` | | `info` | `debug` / `info` / `warn` / `error` |

Required permissions: local user — `readWrite` on `DB_NAME`; remote user — `readWrite` on `DB_NAME`.

Run **one instance per database** (one writer; in Kubernetes use `replicas: 1` with `strategy: Recreate`).

## Image

`ghcr.io/incogvito/mongo-atlas-sync:<version>` — built on every push to `main` (semver tag bump).
