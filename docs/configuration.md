# Environment variable reference

Copy `.env.example` for local use only. In Codespaces use **Codespaces secrets** for the two
required variables. Never commit values.

| Variable | Default | Meaning |
| --- | --- | --- |
| `OFORODO_API_URL` | *required* | API base URL, `https://` (`http://` only for localhost) |
| `OFORODO_WORKER_TOKEN` | *required* | Dedicated worker credential (secret) |
| `OFORODO_WORKER_ID` | `$CODESPACE_NAME`, else hostname | Name reported to the API |
| `OFORODO_WORK_DIR` | `.worker-data` | Job working directories (`0700`) |
| `OFORODO_LOG_LEVEL` | `INFO` | Python log level |
| `OFORODO_BATCH_FILES` | `200` | Max entries per plan/upload/verify batch |
| `OFORODO_BATCH_BYTES` | `67108864` | Max bytes per batch (a single larger file still forms its own batch) |
| `OFORODO_MAX_CONCURRENCY` | `2` | Parallel uploads/downloads |
| `OFORODO_PROGRESS_INTERVAL` | `10` | Seconds between routine progress reports |
| `OFORODO_MAX_JOBS_PER_RUN` | unlimited | Stop after N jobs |
| `OFORODO_MAX_TOTAL_BYTES` | `10737418240` | Max expanded size of an archive |
| `OFORODO_MAX_FILES` | `500000` | Max entries in an archive |
| `OFORODO_MAX_FILE_BYTES` | `2147483648` | Max size of one file |
| `OFORODO_MAX_RATIO` | `200` | Max overall compression ratio (applies above 10 MiB expanded) |
| `OFORODO_MIN_FREE_DISK_BYTES` | `536870912` | Disk that must stay free on top of what a job needs |
| `OFORODO_MIN_FREE_MEMORY_BYTES` | `268435456` | `MemAvailable` required at job start (Linux) |
| `OFORODO_RETRY_MAX_ATTEMPTS` | `6` | Attempts per operation for transient errors |
| `OFORODO_RETRY_MAX_DELAY` | `120` | Backoff cap in seconds (provider `Retry-After` is honoured beyond it) |
| `OFORODO_MAX_INLINE_WAIT` | `900` | Longest provider wait slept through; longer → job is released |
| `OFORODO_STOP_CODESPACE` | `1` in Codespaces, else `0` | Run `gh codespace stop` after the run |
| `OFORODO_AUTORUN` | `0` | Codespaces: start the worker automatically on codespace start |
| `OFORODO_INTEGRATION_API_URL` | unset | Enables the real-API smoke test (`/health`, `/api/v1/status` only) |

Batch sizes, concurrency and the 2 GiB file cap are conservative placeholders, not values tuned
against the real Telegram adapter (which does not exist yet).
