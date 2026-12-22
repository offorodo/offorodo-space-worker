# Worker protocol — PROPOSAL `proposed-v0`

> **Status: proposal, not an agreed contract.**
> At the time of writing, `offorodo-space-api` has **no worker protocol**. Every `/api/*` route
> returns `501 NOT_IMPLEMENTED`; only `GET /health` and `GET /api/v1/status` exist. Its `jobs`
> table has the kinds `vault_import | vault_export | backup | reindex` and the statuses
> `queued | running | paused | completed | failed | cancelled`, with no lease, claim, retry or
> counter columns, and there is no storage adapter yet.
>
> This document is what the worker's `HttpApiClient` (`src/offorodo_worker/api.py`) already
> speaks. It exists so the API owner can accept, change or reject it **before** either side is
> deployed. The worker never edits the API repository; every change below is for the API owner.
> If the API's real protocol differs, only `api.py` (and this document) must change; the
> handlers talk to the abstract `ApiClient`.

## 1. Conventions

* Base path: `/api/v1/worker`. HTTPS only (the worker refuses `http://` except for `localhost`).
* Auth: `Authorization: Bearer <worker credential>`. The credential must be a **dedicated
  worker credential**, separate from user sessions, valid for these routes only.
* Every request carries `X-Offorodo-Worker: <worker id>` and `X-Offorodo-Protocol: proposed-v0`.
* Job-scoped requests also carry `X-Offorodo-Lease: <lease token>` (the fencing token).
* Errors use the API's existing shape: `{"error": {"code": "...", "message": "..."}}`.
* The worker never sends a user id. The API derives the owner from the job; no request body
  can select another user's data.

| HTTP | `error.code` | Worker behaviour |
| --- | --- | --- |
| 401 / 403 | any | `AuthError`: stop, exit code 2, no retry |
| 409 | `LEASE_LOST` | stop at once, report nothing (another worker owns the job) |
| 409 | `JOB_CANCELLED` | stop, discard local files, report nothing |
| 429 | any | rate limited; waits `Retry-After` seconds (see §5) |
| 408, 425, 5xx (except 501) | any | transient, retried with capped exponential backoff |
| 501 | any | permanent: "the API does not implement this yet" |
| other 4xx | any | permanent for that operation (a failed *item* if it concerns one file) |

## 2. Job state machine (API-owned)

```
queued ──claim──▶ claimed ──first progress──▶ running ──complete(accepted)──▶ completed
   ▲                 │                          │ │ └──fail(retryable=false)──▶ failed
   │                 └────────── lease expires ─┤ └──fail(retryable=true)──▶ retrying ─┐
   └────────── release / retry_after elapsed ◀──┘                                     │
paused  = set by the user or API; the worker is told via cancel_requested / lease 409  │
cancelled = user request; worker learns through `cancel_requested` or 409 JOB_CANCELLED│
retrying ──claim──▶ claimed (retry_count + 1) ◀────────────────────────────────────────┘
```

Required additions to the data model (append-only migration `0002_...`; SQLite cannot alter a
`CHECK`, so the table must be rebuilt and copied):

* `jobs.kind` gains `restore`; `jobs.status` gains `claimed` and `retrying`.
* New columns: `config_json`, `retry_count`, `worker_id`, `lease_token_hash`, `lease_expires_at`,
  `claimed_at`, `started_at`, `finished_at`, `not_before` (for deferral), `cancel_requested`,
  `phase`, `current_operation`, `total_items`, `completed_items`, `failed_items`,
  `bytes_processed`, `bytes_uploaded`, `result_json`, `error_json`.
* The existing `progress_current/progress_total` and `checkpoint_json` columns map directly.
* An expired lease is treated as an interrupted worker: the API moves the job to `retrying`
  (retry_count + 1) the next time anyone looks, subject to its own retry ceiling.

## 3. Endpoints

All bodies are JSON unless stated. `{id}` is the job id (`[A-Za-z0-9_-]{1,128}`).

### Claiming and leases

**`POST /jobs/claim`** — `{"worker_id": str, "kinds": [str]}`
Atomically claim one `queued`/`retrying` job (`not_before <= now`) of a listed kind.
`204` if none. Otherwise `200`:
```json
{"job": {"id": "...", "kind": "vault_import", "config": {}, "checkpoint": {}, "retry_count": 0},
 "lease": {"token": "...", "duration_seconds": 300}}
```
The worker validates this response strictly (id format, types, positive lease) and rejects
unknown config keys per job kind (§4).

**`POST /jobs/{id}/lease`** `{}` → `{"lease": {"token", "duration_seconds"}, "cancel_requested": bool}`
Renewal. The worker renews when less than half the lease remains. `cancel_requested: true`
makes the worker stop.

**`POST /jobs/{id}/progress`** — body is the worker's progress object:
`phase, current_operation, total_items, completed_items, failed_items, files_discovered,
files_processed, files_uploaded, files_skipped, files_failed, bytes_processed, bytes_uploaded,
percent, eta_seconds, retry_state`. `percent`/`eta_seconds` are `null` unless they can be computed
honestly. → `{"cancel_requested": bool}`

**`PUT /jobs/{id}/checkpoint`** — opaque JSON (< 64 KiB, contains `schema`, `job_id`, `seq`).
The API stores it as `checkpoint_json` and returns it in the next claim.

**`POST /jobs/{id}/complete`** — the result summary (§6). → `{"accepted": bool, "reason": str}`
The API **must verify** the result (counts, artifacts present, checksums) before answering
`accepted: true`. On `false` the job is *not* completed.

**`POST /jobs/{id}/fail`** — `{"error": str, "retryable": bool, "details": {...}}`
**`POST /jobs/{id}/release`** — `{"reason": str, "retry_after": number|null}`; give the job back
(interrupt, unsupported kind, long provider rate limit). The API sets `not_before` accordingly.

### Source and artifacts

**`GET /jobs/{id}/source`** → `{"size": int, "sha256": hex}` and
**`GET /jobs/{id}/source/content`** → the ZIP bytes (streamed). The worker verifies both.

**`PUT /jobs/{id}/artifacts/{role}`** (`role` = `archive` | `manifest`; body = bytes; headers
`X-Offorodo-Sha256`, `X-Offorodo-Name`) → `{"id": str, "size": int, "sha256": hex}`. The API must
hash what it stored. The worker rejects a response that does not match what it sent.
**`GET /jobs/{id}/artifacts/{artifact_id}`** → bytes. Used by `restore`. Artifacts are the
"approved download mechanism": the API decides who may download them and for how long.

### Files (import, restore)

**`POST /jobs/{id}/files/plan`** — `{"entries": [{"path","kind","size","sha256"}]}` (≤ one batch)
→ `{"decisions": {"<path>": {"action": "upload|skip_unchanged|skip_duplicate|conflict", "reason": str}}}`
The API owns incremental processing, de-duplication and overwrite policy:
* `upload` — new or changed content (and the job is authorised to write it).
* `skip_unchanged` / `skip_duplicate` — the API already holds identical content.
* `conflict` — the path exists with different content and **overwrite is not authorised**. The
  worker records a failed item and does not upload. A decision is required for every path.

**`PUT /jobs/{id}/files`** — body = file bytes (empty for folders); headers `X-Offorodo-Path`
(percent-encoded UTF-8), `X-Offorodo-Kind` (`file|folder`), `X-Offorodo-Size`, `X-Offorodo-Sha256`
→ `{"size": int, "sha256": hex|null, "file_ref": str}`. `file_ref` is an opaque API handle; it
must not reveal Telegram identifiers. The API must verify the received bytes against the header
and return the hash **it computed**. Writes must be idempotent for the same (path, sha256) so a
retry after a partial failure cannot create duplicates.

**`POST /jobs/{id}/files/verify`** — `{"paths": [...]}` → `{"results": {"<path>": {"ok", "size",
"sha256", "message"}}}`. Server-side confirmation that each path is stored and readable.
`verify_mode: "download"` additionally re-reads the bytes via `GET .../files/content?ref=`.

**`GET /jobs/{id}/files/content?ref=<file_ref>`** → streamed bytes.

### Entries (export, backup)

**`GET /jobs/{id}/export/entries?cursor=&limit=`** →
`{"entries": [{"path","kind","size","sha256","file_ref","include","version","mtime"}], "next_cursor": str|null}`
Pages are stable and sorted. For a subset export the API applies the job's selection. For an
incremental backup the API marks `include: false` for files unchanged since the base backup.
Entries the worker will fetch (`kind=file`, `include=true`) need `sha256` and `file_ref`.

## 4. Job configuration (strictly validated)

Unknown keys fail the job (non-retryable). `limits` may only *tighten* the worker's own limits.

| kind | allowed keys |
| --- | --- |
| `vault_import` | `vault_id`, `incremental`, `limits`, `verify_mode` |
| `vault_export` | `vault_id`, `paths`, `limits` |
| `backup` | `vault_id`, `mode` (`full`\|`incremental`), `base_backup_id` (required if incremental), `limits` |
| `restore` | `vault_id`, `target_vault_id`, `target_exists`, `overwrite_authorized`, `manifest_artifact`, `manifest_sha256`, `archives` (`[{id, sha256, size}]`, base first), `limits`, `verify_mode` |

`verify_mode`: `api` (default) or `download`. A restore with `target_exists` and no
`overwrite_authorized` is refused outright.

## 5. Rate limits and the free tier

* On Telegram FloodWait (or any throttling) the API should answer `429` with `Retry-After`.
  The worker waits **exactly** that long (not less), all threads together. If the wait exceeds
  `OFORODO_MAX_INLINE_WAIT` (default 900 s) the worker does **not** sleep: it checkpoints and
  `release`s the job with `retry_after`, so Codespaces hours are not burned idling. The API should
  then hold the job (`not_before`) and start a worker again later.
* **Cloudflare Workers (Free) limits** (Cloudflare docs, fetched 2026-12-21): request body
  100 MB, 10 ms CPU per request, 50 subrequests per invocation. Consequences the API owner must
  decide on: (a) a single-request `PUT /files` cannot carry files larger than 100 MB, so v0 has
  no answer for very large attachments (the worker marks such a file as a failed item; it does
  not truncate or skip silently). A chunked/multipart upload extension is needed if vaults contain
  larger files; (b) every request that talks to Telegram uses subrequests, which bounds
  per-request fan-out; (c) hashing must stream (for example `crypto.DigestStream`).
* Telegram's real file-size and throughput limits depend on which API the adapter uses (Bot API
  vs MTProto). Nothing in this repository assumes a number; the API should return what it
  enforces. Defaults here (`batch_files=200`, `batch_bytes=64 MiB`, `max_concurrency=2`) are
  conservative placeholders, **not tuned against the real adapter**.

## 6. Results the worker sends to `complete`

| kind | fields |
| --- | --- |
| `vault_import` | `files, folders, bytes, duplicates, verified, skipped, failed (=0), manifest_sha256, manifest_artifact, source_sha256` |
| `vault_export` / `backup` | `archive_artifact, archive_sha256, archive_bytes, manifest_artifact, manifest_sha256, files_in_archive, folders_in_archive, files_total, bytes_total, duplicates` |
| `restore` | `files, folders, bytes, verified, skipped, failed (=0), restored_from_manifest_sha256, report_artifact, report_sha256` |

The worker only calls `complete` when nothing failed and every item was verified. The API
should still re-check against its own records, because it is the source of truth.

## 7. Starting a worker on demand (open question for the API owner)

The API cannot start a Codespace without a GitHub credential. Options, all free:

1. **Manual**: the owner taps "Start" on the Codespace from GitHub (web or mobile) when the UI
   shows pending jobs. No secret is stored anywhere. *Recommended first step.*
2. **API-triggered**: the API calls `POST /repos/{owner}/offorodo-space-worker/codespaces`
   (GitHub docs: needs a fine-grained token with *Codespaces* repository **write**; body accepts
   `idle_timeout_minutes` and `retention_period_minutes`). This puts a powerful GitHub token in a
   Cloudflare secret. Use a fine-grained token scoped to the worker repository only. Restarting an
   existing codespace uses `/user/codespaces/{name}/start`; confirm the exact method in GitHub's
   docs before relying on it, because it could not be confirmed while writing this.
