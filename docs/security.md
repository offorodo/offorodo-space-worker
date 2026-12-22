# Security notes

## Threat model

Imported ZIPs and job payloads are **untrusted**. The API is trusted for authorisation and as the
source of truth, but its responses are still validated. The worker runs on a disposable machine
and holds one secret: its worker credential.

## Controls (most are covered by tests; umask, permission bits on the work dir and TLS verification are by design but not asserted by tests)

| Area | Control |
| --- | --- |
| Archive paths | Normalised and validated per member: no `..`, absolute or drive-letter paths, backslashes, NUL/control characters; length/depth limits |
| Symlinks & specials | Any symlink, device, FIFO or socket member rejects the whole archive; extraction uses `O_EXCL \| O_NOFOLLOW` and refuses to traverse non-directories |
| ZIP bombs | Entry count read from the EOCD record before parsing the directory (ZIP64-aware); declared per-file and total size caps; overall compression-ratio cap; *actual* bytes written are capped too, since declared sizes can lie; free-disk check before extraction |
| Encrypted/corrupt | Encrypted members rejected; CRC failures remove the partial file and fail the job |
| Execution | Archive contents are never executed, imported or interpreted. The only subprocess is `gh codespace stop -c <validated name>` with a fixed argv and no shell |
| Permissions | Work dir, job dirs, indexes `0700`/`0600`; extracted files `0600`, folders `0700`; process `umask 077`; no exec bits are carried over |
| Job payloads | Job ids must match `[A-Za-z0-9_-]{1,128}` (they become directory names); strict per-kind config allow-lists with type checks; job `limits` can only tighten the worker's limits |
| Transport | HTTPS required (HTTP only for `localhost`); certificate verification stays on; redirects are not followed, so the bearer token cannot be forwarded elsewhere |
| Secrets | Token only from the environment; excluded from `repr()`; registered with a redaction filter applied to console and per-job logs, to API error text, and to `fail`/`release` bodies (pattern matching for `Bearer …` and `*TOKEN=…` as a second line of defence). *Redaction is best effort*: do not deliberately log request headers |
| Storage | No Telegram credentials, sessions or message IDs exist in this repository; storage is reached only through the API |
| Destructive actions | `ApiClient` has no delete/overwrite operation (tested). Overwrites happen only if the API's plan says `upload` for an existing path |
| Git hygiene | `.gitignore` excludes `.env*` (except `.env.example`), `*.session*`, keys and `.worker-data/` (tested) |

## Residual risks and gaps

* The worker **trusts the API's plan and verify answers** as the authority on what exists and
  what may be overwritten. A compromised or buggy API could cause overwrites; the worker only adds
  its own end-to-end checksums to detect corruption.
* A single stolen worker credential can claim jobs and read/write whatever the API lets a worker
  touch. The API should scope it to worker routes, make it rotatable, and audit its use.
* Decompression has size, ratio and entry limits but no wall-clock timeout.
* `zipfile` holds the ZIP directory in memory; `OFORODO_MAX_FILES` bounds this.
* Extraction assumes a single-user machine: a hostile local process that can write to the work
  directory could race path checks. (Codespaces is single-user.)
* Log redaction only knows the registered token and common patterns.
* Dependency pinning/auditing (`requests`, `pytest`, `ruff`) is not set up; there is no CI yet.
