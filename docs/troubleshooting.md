# Troubleshooting

Every job writes a redacted log to `<work_dir>/jobs/<job id>/job.log` (kept after the job ends).
The last 50 lines are also attached to failure reports.

| Symptom | Likely cause | What to do |
| --- | --- | --- |
| `configuration error: OFORODO_API_URL is required` (exit 2) | Codespaces secrets missing or not shared with this repo | GitHub → Settings → Codespaces → Secrets; restart the codespace so they load |
| `... must be https://` | URL typo or plain `http://` | Use `https://…` (HTTP only for `localhost`) |
| `the API rejected the worker credential` (exit 2) | Wrong, expired or revoked token | Issue/rotate the worker credential in the API; update the secret |
| `... (the API does not implement this worker endpoint yet)` | The API has no worker protocol yet (true today) | Agree on [api-protocol-proposal.md](api-protocol-proposal.md) and implement it API-side |
| Exit 75, "API unreachable while claiming" | Network or API outage after retries | Run again later; nothing was claimed |
| Exit 75, job "released … provider rate limit" | The storage provider asked for a wait longer than `OFORODO_MAX_INLINE_WAIT` | Normal. The API should hold the job (`retry_after`) and start a worker later |
| Job `failed`, details list files with `conflict:` | Paths exist with different content and overwrite is not authorised | Intentional protection. Authorise overwrite in the job (API-side) or resolve the clash |
| Job `failed`, `UnsafeArchive` | The ZIP broke a safety rule (message names the member) | Re-create the ZIP without symlinks/odd names; or raise a limit via the *worker's* env if it is merely large |
| `not enough free disk` | Vault larger than the free disk | Free space, use a larger machine, or delete old `<work_dir>/jobs/*` of finished jobs |
| Job `failed`, "N item(s) failed" | Per-file errors persisted after retries | Read `details.failures`; the next run only retries those |
| `lease lost … stopping without reporting` | Lease expired (long outage) and the API gave the job away | Nothing to do; another run will pick it up |
| Codespace stopped mid-job | Idle timeout (30 min default), 12 h cap or quota | Start it again; the job resumes from its checkpoint |
| `could not stop the Codespace` | Token lacks the `codespace` scope | Ignore (idle timeout stops it) or set `OFORODO_STOP_CODESPACE=0` |
| Codespace won't start / quota blocked | Free hours or storage used up | Wait for renewal; the site keeps working, jobs stay queued. Delete old codespaces to free storage |
| Large file fails with a 4xx on upload | A single request is capped (100 MB on the Cloudflare Free plan) | Needs a chunked-upload extension on the API; see the protocol doc §5 |

Useful commands: `offorodo-worker doctor`, `OFORODO_LOG_LEVEL=DEBUG offorodo-worker run --max-jobs 1`.
