# Import and export guide

## Vault import (`vault_import`)

1. Claim → validate config (strict allow-list; see the protocol doc §4).
2. `GET source` → declared size and SHA-256 → stream the ZIP to disk → verify both. A mismatch is
   retried, then the job fails.
3. **Preflight** the whole archive without extracting: entry count (read from the end-of-central-
   directory record before the directory is parsed), every path, member types, declared sizes,
   total size, compression ratio. Any violation rejects the entire archive: nothing is imported
   partially.
4. Check free disk, then extract into a `0700` working directory while hashing every file.
5. Re-walk the tree and require exact agreement (files, folders, bytes) with the index.
6. Flag duplicates (same size **and** SHA-256, non-empty), write the manifest, then upload in
   batches: per batch ask the API for a **plan**, create folders (parents first), upload files with
   bounded concurrency, record results, checkpoint.
7. Verify uploaded entries with the API (`verify_mode: api`) or by re-reading the bytes
   (`verify_mode: download`).
8. Upload the manifest as an artifact and call `complete`.

### What is preserved

Bytes exactly (Markdown is never rewritten, CRLF stays CRLF), relative paths and names (including
Unicode), hidden files, `.obsidian/`, attachments, empty folders, and folder hierarchy (parent
folders that the ZIP only implies are recorded as folders too).

### What is rejected (whole archive) or not carried

* Rejected: `..`/absolute/drive-letter paths, backslashes, control characters or NUL in names,
  names over 255 bytes, paths over 1024 bytes or 64 levels, **any symlink**, devices/FIFOs,
  encrypted members, duplicate entries, a file and folder with the same name, corrupt members,
  archives over the size/entry/ratio limits.
* Not carried: file modification times and permission bits. Case-insensitive name collisions
  (`A.md` vs `a.md`) are kept distinct because the work area is case-sensitive.

### Existing data

The worker never deletes anything and has no API call that could. It never decides to overwrite:
the API's plan returns `conflict` for a path that exists with different content unless the job
is authorised to overwrite, and a conflict is a *failed item*, so the job is reported incomplete.
Incremental imports work through the same plan (`skip_unchanged`).

### Duplicates

Detection uses content, never names: same name with different content is **not** a duplicate and
different names with the same content are. The manifest records `duplicate_of`; whether storage
is shared is the API's decision (`skip_duplicate` in the plan). The worker never drops a file by
itself.

## Vault export (`vault_export`)

1. Page the API's entry listing into the local index (validating every path again, so a stored
   path like `../x` fails the job rather than becoming an archive member).
2. Download each included file into staging, checking size and SHA-256 (retries on mismatch).
3. Assemble the ZIP (sorted, explicit folder entries, `0644`/`0755` modes, no absolute paths,
   deterministic timestamps unless the API supplies `mtime`).
4. **Re-read the finished ZIP**: member order, names, types, sizes and the SHA-256 of every file
   must equal the expected entries; otherwise the job fails and nothing is published.
5. Write the manifest, upload the archive and manifest as artifacts, require the API's reported
   size/SHA-256 to match, call `complete` with archive size, file count and checksums.

The Codespace disk is scratch space only: the result is handed to the API, which serves the
download. Selecting a subset is the API's job (it returns only those entries).
