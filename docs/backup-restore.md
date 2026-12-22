# Backup and restore guide

## Backup (`backup`)

A backup is an export (see [import-export.md](import-export.md)) with a richer manifest. It
counts as successful only after, in order: every file was downloaded and checksum-verified, the
archive was assembled and **re-read and matched file by file**, the manifest was written and
hashed, and the API reported the same size and SHA-256 for both artifacts.

* `mode: "full"` stores every file.
* `mode: "incremental"` requires `base_backup_id`. The **API** decides what changed (version
  metadata and its own manifests) by returning `include: false` for unchanged entries. The worker
  stores only `include: true` entries in the archive but lists *all* entries, with SHA-256 and
  `version`, in the manifest (`"include": false` marks files that live in an earlier archive).
* The manifest header records `kind`, `mode`, `base_backup_id`, counts and `generated_at`.
* The worker cannot delete or replace a backup: `ApiClient` has no delete operation (a test
  asserts this), and artifacts are only ever added.

## Restore (`restore`)

Config: `manifest_artifact` + `manifest_sha256`, and `archives` (base first, then each
incremental, each with `id`, `sha256`, `size`), plus `target_exists` / `overwrite_authorized`.

1. Refuse immediately if `target_exists` and not `overwrite_authorized`.
2. Download and checksum the manifest and every archive (mismatch → retried → failed).
3. Extract each archive with the full untrusted-archive protections; later archives overwrite
   earlier ones, so the chain composes to the state at the time of the last backup.
4. Require the merged tree to match the manifest exactly: same number of files, every manifest
   file present with the same size and SHA-256, every folder present. A missing base archive
   or a tampered archive fails the restore before anything is uploaded.
5. Upload through the normal plan/upload/verify pipeline (the API still returns `conflict` for
   existing different content unless overwrite is authorised).
6. Publish a restore report (a manifest of what was restored) and call `complete`.

"Version-aware" means a restore reproduces **exactly the state a particular backup captured**,
verified by checksums. It does not pick individual historical versions of single files, and it
never deletes files that exist in the target but not in the backup.

## Before a migration

The brief asks that a backup is confirmed to exist before any migration and that the original
vault (`obs-web`) is never deleted or overwritten. The worker enforces the second part (no delete
capability; no overwrite without the API's say-so). Confirming that a *verified backup exists*
is a policy gate that belongs to the API, which owns backup records; there is no migration job
kind yet, so nothing here performs that check.

## Chains with deletions and renames
Restore extracts only what the target manifest lists, so files deleted, renamed or turned into
folders after the base backup stay out. The newest archive must not contain anything unlisted.

## Offline recovery
`offorodo-worker verify-backup` and `offorodo-worker recover` check and rebuild a downloaded backup
without the API. `recover` writes only to a new or empty directory, and only after every check passes.
