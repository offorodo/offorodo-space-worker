# Checkpoints and recovery

## Where state lives

| Place | Holds | Authority |
| --- | --- | --- |
| API (`checkpoint_json`) | small JSON: `schema, job_id, seq, phase, counters, cursors, hashes` | **source of truth** |
| `<work_dir>/jobs/<id>/checkpoint.json` | the same JSON, written first (temp file + fsync + atomic rename) | write-ahead mirror |
| `<work_dir>/jobs/<id>/index.sqlite` | one row per file: path, size, SHA-256, status, error | local working state |
| `tree/`, `staging/`, `source.zip`, `archive.zip` | extracted files / downloaded files / archives | local working data |

On start the worker adopts whichever checkpoint (API or local) has the higher `seq`, ignoring
copies with the wrong job id, schema or corrupt JSON. Checkpoints are capped at 64 KiB and never
hold per-file state.

Per-file status moves `pending → uploaded → verified` (or `skipped`, `failed`; `staged` for
exports). The index is **not** trusted blindly: on resume, an import's extracted tree is
re-walked and compared with the index (file count, folder count, total bytes); on any mismatch
the tree is discarded and re-extracted.

## What a restart does, by failure

| Failure | Result |
| --- | --- |
| **Codespace stopped/deleted, process killed** | Lease expires; the API requeues. If the disk survived: the index is reused and only unfinished files are uploaded. If not: source is re-downloaded, the archive re-extracted, and the API's `plan` answers `skip_unchanged` for what it already stores, so nothing is uploaded twice. |
| **Process crash mid-upload** | Files whose result was not recorded are `pending`; the plan skips those the API already has. Tested: no path is uploaded twice. |
| **Network failure / API timeout** | Per-call retries with capped exponential backoff (default 6 attempts, cap 120 s). Lost heartbeats are tolerated until the lease runs out. |
| **Telegram / API rate limit** | Waits the provider's `Retry-After` exactly, all threads together; a wait over 15 min releases the job instead. |
| **Partial upload** | The API must make `PUT /files` idempotent per (path, sha256). The worker compares the checksum the API computed with its own and retries on mismatch. |
| **Corrupt or truncated download** | Size/SHA-256 mismatch → retried; after retries the item fails and the job is reported incomplete. |
| **Disk or memory too low** | Checked before extraction/staging (needed bytes + `OFORODO_MIN_FREE_DISK_BYTES`); job fails with a clear message. A disk filling mid-run surfaces as a retryable failure. |
| **SIGTERM / SIGINT** | The in-flight operation finishes (no half-written uploads), a checkpoint is committed, the job is released, exit `75`. |

## Honest limits

* Extraction is not resumable mid-archive; an interrupted extraction restarts from scratch.
* Export/backup **assembly** (building the ZIP from staged files) is local and restarts from
  scratch; the expensive part (downloading) is resumable per file. Needs about 2× the vault size
  free on disk (staged files + archive).
* Downloads restart from zero per file (no HTTP `Range` resume).
* On re-run, exports/backups re-list the vault: unchanged entries keep their staged state,
  changed entries are fetched again, vanished entries are dropped.
* `zipfile` keeps the ZIP directory in memory (hundreds of bytes per entry), so the default
  `OFORODO_MAX_FILES=500000` bounds memory; everything else streams or lives in SQLite.
