# Job lifecycle

The **API owns job state**. The worker only asks for transitions (claim, progress, complete, fail,
release) and the API decides what they mean. Statuses used by the protocol:
`queued → running → succeeded`, with `awaiting_input`, `paused`, `cancelling`, `cancelled`, `failed` as
side states (see [api-protocol-proposal.md](api-protocol-proposal.md) for the contract; a retryable failure returns to `queued`).

## What the worker does with one job

```
claim ──▶ validate payload + config ──▶ handler.run() ──▶ complete ──▶ API verdict
            │                              │                              │
            │ invalid: fail (permanent)    │ exceptions → see table       └ accepted=false: job is NOT
            ▼                              ▼                                completed; exit code 1
       lease heartbeat + progress + checkpoints run throughout
```

| Situation | Worker reports | Local data | Exit code |
| --- | --- | --- | --- |
| All items done and verified, API accepts | `complete` | deleted (log kept) | 0 |
| API answers `accepted: false` | nothing more | kept | 1 |
| Some items failed after retries | `fail(retryable=true, details.failures)` | kept (resume) | 1 |
| Permanent error (unsafe archive, bad config, unknown key) | `fail(retryable=false)` | deleted (log kept) | 1 |
| Unexpected exception (bug, disk full) | `fail(retryable=true)`, generic message | kept | 1 |
| Provider rate limit longer than the inline wait | `release(retry_after)` | kept | 75 |
| SIGTERM / SIGINT | `release("worker interrupted")` | kept | 75 |
| Lease lost / expired locally | nothing (job is not ours) | kept | 1 |
| Cancelled by the API | nothing | deleted (log kept) | 0 |
| Credential rejected | nothing | kept | 2 |

A job is only completed when `failed == 0`, nothing is pending or unverified, the local tree
matches the manifest, and (for exports/backups) the archive was re-read and matched file by file.

## Fields the worker reports

`phase`, `current_operation`, `total_items`, `completed_items`, `failed_items`, `files_discovered`,
`files_processed`, `files_uploaded`, `files_skipped`, `files_failed`, `bytes_processed`,
`bytes_uploaded`, `percent`, `eta_seconds`, `retry_state`.

* Counters count *entries* (files and folders). For exports and backups, "uploaded" means
  "downloaded and verified into local staging".
* `percent` is `null` until the total is known. `eta_seconds` is `null` for the first 5 s of a
  session, whenever the worker is waiting (`retry_state` set), and when nothing has been done in
  this session. It is computed from this session's rate only, never from checkpointed totals.
* A new phase is reported immediately; within a phase, progress is reported every
  `OFORODO_PROGRESS_INTERVAL` seconds (and at each batch boundary).
* Job id, type, configuration, retry count, timestamps and error information are API-side
  fields. The worker supplies the id/type/config/retry count it was handed and the error text
  it reports on failure (secrets redacted).

## Leases

Each claim returns a lease. The worker renews when less than half remains (measured on the
worker's monotonic clock, so clock skew does not matter). Heartbeat failures are tolerated until
the lease would actually have expired; then the worker stops, because the API may have given the
job to someone else.

## Adding a job type

Subclass `Handler` in `src/offorodo_worker/handlers/`, set `kind` and a strict `schema`, implement
`run(ctx)`, and register it in `default_handlers()`. `ctx` provides retries, heartbeats,
checkpoints, progress and bounded concurrency; return a result dict or raise `IncompleteJob`.
