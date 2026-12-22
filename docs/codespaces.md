# Running the worker in GitHub Codespaces

The worker is a short-lived batch process: it starts, claims jobs until the API has none left,
reports the results and exits (optionally stopping the Codespace). It is never a daemon, and it
contains no keepalive of any kind.

## What the free tier allows (verify before relying on it)

From GitHub's documentation (pages retrieved 2026-11/12; limits change, so re-check
[billing](https://docs.github.com/en/billing/concepts/product-billing/github-codespaces)):

| Item | Free personal account |
| --- | --- |
| Included compute | **120 core-hours / month**; a 2-core machine uses 2 core-hours per hour, i.e. **60 hours** |
| Included storage | **15 GB-month**, shared with every codespace you keep |
| Quota exhausted | With **no payment method on file, usage is blocked** until the quota renews (you can still export changes to a branch). Nothing here needs a card. |
| Idle timeout | default **30 min**, configurable **5–240 min**; terminal input *or output* resets it |
| Maximum lifetime | **12 hours** per running codespace |
| Retention | stopped codespaces are deleted after **30 days** by default |

Design consequences:

* **Codespaces may not be available** (quota used, GitHub outage). Jobs simply stay queued in the
  API; the website keeps working. Nothing in the worker assumes a Codespace will start.
* A job can outlast the idle timeout or the 12 h limit. GitHub's docs do not say whether a quiet
  background process prevents the idle stop, so assume it does not. The worker therefore treats
  being killed as normal: state is checkpointed and the next run resumes (see
  [checkpoints-and-recovery.md](checkpoints-and-recovery.md)). The worker does not print or ping
  to stay awake; whatever its normal logging does to the idle timer is incidental, not relied on.
* Compute is budgeted by waiting too: a provider rate-limit wait longer than
  `OFORODO_MAX_INLINE_WAIT` (15 min) makes the worker release the job and exit instead of sleeping.
* Kept job data (after a retryable failure or interruption) uses storage quota. Completed and
  permanently failed jobs delete their working files.
* Throughput against the real storage adapter is unmeasured; there is no tested estimate of how
  many files fit in a month's hours.

## One-time setup

1. Open this repository on GitHub → **Code → Codespaces → Create codespace** (choose the
   **2-core** machine; `.devcontainer/devcontainer.json` requests it).
2. GitHub → **Settings → Codespaces → Secrets**: add `OFORODO_API_URL` and
   `OFORODO_WORKER_TOKEN`, with repository access limited to `offorodo-space-worker`. Never put
   them in a file or in the repository.
3. Optional: lower the idle timeout (Settings → Codespaces → Default idle timeout) so an idle
   machine stops sooner.
4. In the codespace terminal: `offorodo-worker doctor` (checks configuration, disk, memory and
   `GET /health`; it does not test the worker protocol).

## Running

```bash
offorodo-worker run              # claim and process jobs until none are left
offorodo-worker run --max-jobs 1 # process one job and stop
```

Exit codes: `0` done (or nothing to do), `1` at least one job failed, `2` configuration or
credential error, `75` interrupted, deferred, or the API was unreachable (safe to run again).

**Starting automatically (opt-in).** Set the Codespaces secret `OFORODO_AUTORUN=1`; then
`scripts/codespace-start.sh` launches `offorodo-worker run` in the background each time the
codespace starts (log: `.worker-data/run.log`). Without it, nothing runs on start.

**Stopping.** Inside a Codespace the worker runs `gh codespace stop -c $CODESPACE_NAME` once
after the run (disable with `OFORODO_STOP_CODESPACE=0`). The default in-Codespace token often
lacks permission for this; if the call fails the worker just logs a warning and the idle
timeout stops the machine. This stop step has **not been exercised in a real Codespace**.

**Starting on demand.** That requires a GitHub credential on the API side; see §7 of
the API repo's `docs/worker-protocol.md` (section 13) for the options. The simplest free option
is to start the codespace by hand when the UI shows pending jobs.

## Signals

`SIGTERM`/`SIGINT`: the worker finishes the operation in flight, writes a checkpoint, releases
the job to the API and exits `75`. A second signal exits immediately (`130`); the lease then
expires and the job is retried.
