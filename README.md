# offorodo-space-worker

Temporary Python background runner for Offorodo Space. It runs in a GitHub Codespace, claims
authorized jobs from the API, executes them, verifies the result, reports to the API and exits.
It is not a daemon and has no keepalive.

**Status:** worker side is mock-tested only. The API now implements owner authentication and basic private vault/note routes, but the `/api/v1/worker/*` protocol is still unimplemented. No background job has run against the real API or storage.
See the authoritative contract in `offorodo-space-api/contract/openapi.json` and `docs/api-protocol-proposal.md` for worker-specific details.

## Implemented (mock-tested)
Vault import, vault export, full/incremental backup, restore from a backup chain, safe ZIP
handling, SHA-256 + content-based duplicate detection, manifests, checkpoints and resume,
retries/backoff/rate-limit deferral, offline
backup verification and recovery, lease renewal, progress reporting, API-side and
download-based verification, per-job redacted logs, optional Codespace stop.

## Not implemented
Bulk indexing (`reindex`), large-migration job, standalone storage-verification job, chunked
upload for files over ~100 MB, HTTP range resume, real-API / real-Codespace / real-Telegram
testing, CI.

## API contract and what the API still needs
Contract: `offorodo-space-api/contract/openapi.json` (copy in `tests/contract/`).
`tests/test_contract_requests.py` checks every worker request against it.

Before any job can run end to end, the API needs:
- `/api/v1/jobs` (list, status, cancel) and all `/api/v1/worker/*` routes. All are in the contract
  and marked `x-implemented: false`.
- A way to **create** jobs and worker credentials. Contract 1.0.0 lists no route for either.
- File-byte storage for artifacts and imports. No provider is implemented, and Telegram storage
  has not been verified.

## Offline verify and recover
These need no API or token. Pass archives oldest (full backup) first.
```bash
offorodo-worker verify-backup --manifest manifest.jsonl --archive full.zip --archive incr.zip
offorodo-worker recover --manifest manifest.jsonl --archive full.zip --out ./restored
```
Add `--manifest-sha256 <hex>` to check the manifest against the value recorded with the backup.
Without it, the check proves only that the files agree with each other.

## Quick start
```bash
pip install --require-hashes -r requirements-dev.lock
pip install --no-deps -e .
cp .env.example .env   # local only; use Codespaces secrets in a Codespace
offorodo-worker doctor
offorodo-worker run
ruff format --check . && ruff check . && pytest
```

Docs: `docs/codespaces.md`, `configuration.md`, `api-protocol-proposal.md`, `job-lifecycle.md`,
`checkpoints-and-recovery.md`, `import-export.md`, `backup-restore.md`, `security.md`,
`troubleshooting.md`.
