"""API client.

`ApiClient` is the only way the worker talks to Offorodo Space. It deliberately has NO delete
operations: the worker can never remove files, vaults or backups.

`HttpApiClient` implements PROPOSED worker protocol v0 (docs/api-protocol-proposal.md). The API
repository does not define a worker protocol yet (every /api/* route returns 501 as of this
writing), so these endpoints are a proposal awaiting agreement with the API owner, not an
existing contract. Nothing here assumes a Telegram detail: storage is whatever the API exposes.
"""

from __future__ import annotations

import re
import threading
from abc import ABC, abstractmethod
from collections.abc import Iterator
from pathlib import Path
from typing import Any
from urllib.parse import quote

import requests

from . import __version__
from .config import validate_api_url
from .errors import (
    AuthError,
    IntegrityError,
    JobCancelled,
    LeaseLost,
    PermanentError,
    RateLimited,
    RetryableError,
)
from .hashing import is_sha256_hex
from .models import (
    ArtifactRef,
    Job,
    Lease,
    ManifestEntry,
    PlanDecision,
    Progress,
    ProgressAck,
    SourceInfo,
    StoredFile,
    Verdict,
    VerifyResult,
)
from .redact import redact, register_secret

PROTOCOL = "proposed-v0"
_JOB_ID = re.compile(r"^[A-Za-z0-9_-]{1,128}$")
CHUNK = 1024 * 1024


class ApiClient(ABC):
    """Everything a handler or the runner may ask of the API."""

    @abstractmethod
    def claim_job(self, kinds: list[str]) -> Job | None: ...

    @abstractmethod
    def renew_lease(self, job: Job) -> Lease: ...

    @abstractmethod
    def report_progress(self, job: Job, progress: Progress) -> ProgressAck: ...

    @abstractmethod
    def save_checkpoint(self, job: Job, checkpoint: dict[str, Any]) -> None: ...

    @abstractmethod
    def source_info(self, job: Job) -> SourceInfo: ...

    @abstractmethod
    def download_source(self, job: Job, dest: Path) -> None: ...

    @abstractmethod
    def plan_files(self, job: Job, entries: list[ManifestEntry]) -> dict[str, PlanDecision]: ...

    @abstractmethod
    def upload_file(self, job: Job, entry: ManifestEntry, path: Path | None) -> StoredFile: ...

    @abstractmethod
    def verify_files(self, job: Job, paths: list[str]) -> dict[str, VerifyResult]: ...

    @abstractmethod
    def iter_file(self, job: Job, file_ref: str) -> Iterator[bytes]: ...

    @abstractmethod
    def list_export_entries(
        self, job: Job, cursor: str | None
    ) -> tuple[list[ManifestEntry], str | None]: ...

    @abstractmethod
    def upload_artifact(
        self, job: Job, role: str, path: Path, sha256: str, name: str
    ) -> ArtifactRef: ...

    @abstractmethod
    def download_artifact(self, job: Job, artifact_id: str, dest: Path) -> None: ...

    @abstractmethod
    def complete_job(self, job: Job, result: dict[str, Any]) -> Verdict: ...

    @abstractmethod
    def fail_job(
        self, job: Job, error: str, *, retryable: bool, details: dict[str, Any] | None = None
    ) -> None: ...

    @abstractmethod
    def release_job(self, job: Job, reason: str, retry_after: float | None = None) -> None: ...


def parse_job(payload: Any) -> Job:
    """Validate a claim response. Nothing from the API is trusted blindly."""
    try:
        job = payload["job"]
        lease = payload["lease"]
        job_id = job["id"]
        kind = job["kind"]
        config = job.get("config", {})
        checkpoint = job.get("checkpoint", {})
        token = lease["token"]
        duration = float(lease["duration_seconds"])
    except (KeyError, TypeError, ValueError) as exc:
        raise PermanentError("malformed job payload from API") from exc
    config = {} if config is None else config
    checkpoint = {} if checkpoint is None else checkpoint
    if not isinstance(job_id, str) or not _JOB_ID.match(job_id):
        raise PermanentError("job id has an unsafe format")
    if (
        not isinstance(kind, str)
        or not isinstance(config, dict)
        or not isinstance(checkpoint, dict)
    ):
        raise PermanentError("malformed job payload from API")
    if not isinstance(token, str) or not token or duration <= 0:
        raise PermanentError("malformed lease from API")
    retry = job.get("retry_count", 0)
    return Job(job_id, kind, config, checkpoint, Lease(token, duration), int(retry or 0))


def _error_fields(resp: requests.Response) -> tuple[str, str]:
    try:
        err = resp.json().get("error", {})
        return str(err.get("code", "")), redact(str(err.get("message", "")))[:300]
    except (ValueError, AttributeError):
        return "", ""


def _entry_from_json(item: dict[str, Any]) -> ManifestEntry:
    try:
        return ManifestEntry(
            path=item["path"],
            kind=item["kind"],
            size=int(item.get("size", 0)),
            sha256=item.get("sha256"),
            file_ref=item.get("file_ref"),
            include=bool(item.get("include", True)),
            version=item.get("version"),
            mtime=item.get("mtime"),
        )
    except (KeyError, TypeError, ValueError) as exc:
        raise PermanentError("malformed entry from API") from exc


class HttpApiClient(ApiClient):
    def __init__(
        self,
        base_url: str,
        token: str,
        worker_id: str,
        *,
        timeout: tuple[float, float] = (10.0, 120.0),
    ):
        validate_api_url(base_url)
        register_secret(token)
        self._base = base_url.rstrip("/") + "/api/v1/worker"
        self._token = token
        self._worker_id = worker_id
        self._timeout = timeout
        self._local = threading.local()

    def __repr__(self) -> str:
        return f"HttpApiClient(base={self._base!r}, worker_id={self._worker_id!r})"

    # -- transport ----------------------------------------------------------------------------
    def _session(self) -> requests.Session:
        session = getattr(self._local, "session", None)
        if session is None:
            session = requests.Session()
            session.headers["Authorization"] = f"Bearer {self._token}"
            session.headers["User-Agent"] = f"offorodo-space-worker/{__version__}"
            session.headers["X-Offorodo-Worker"] = self._worker_id
            session.headers["X-Offorodo-Protocol"] = PROTOCOL
            self._local.session = session
        return session

    def _request(
        self,
        method: str,
        path: str,
        *,
        job: Job | None = None,
        json: Any = None,
        data: Any = None,
        headers: dict[str, str] | None = None,
        params: dict[str, Any] | None = None,
        stream: bool = False,
        accept: tuple[int, ...] = (200,),
    ) -> requests.Response:
        hdrs = dict(headers or {})
        if job is not None:
            hdrs["X-Offorodo-Lease"] = job.lease.token
        try:
            resp = self._session().request(
                method,
                self._base + path,
                json=json,
                data=data,
                headers=hdrs,
                params=params,
                stream=stream,
                timeout=self._timeout,
                allow_redirects=False,
            )
        except (
            requests.Timeout,
            requests.ConnectionError,
            requests.exceptions.ChunkedEncodingError,
        ) as exc:
            raise RetryableError(f"network error: {type(exc).__name__}") from exc
        if resp.status_code in accept:
            return resp
        code, message = _error_fields(resp)
        status = resp.status_code
        resp.close()
        text = f"API {status} {code}: {message}".strip()
        if status in (401, 403):
            raise AuthError(text)
        if status == 429:
            retry_after = None
            raw = resp.headers.get("Retry-After")
            if raw and raw.replace(".", "", 1).isdigit():
                retry_after = float(raw)
            raise RateLimited(text, retry_after)
        if status == 409 and code == "LEASE_LOST":
            raise LeaseLost(text)
        if status == 409 and code == "JOB_CANCELLED":
            raise JobCancelled(text)
        if status == 501:
            raise PermanentError(f"{text} (the API does not implement this worker endpoint yet)")
        if status in (408, 425) or status >= 500:
            raise RetryableError(text)
        raise PermanentError(text)

    def _json(self, resp: requests.Response) -> dict[str, Any]:
        try:
            body = resp.json()
        except ValueError as exc:
            raise RetryableError("API returned a non-JSON body") from exc
        if not isinstance(body, dict):
            raise PermanentError("API returned an unexpected JSON shape")
        return body

    # -- lifecycle ----------------------------------------------------------------------------
    def claim_job(self, kinds: list[str]) -> Job | None:
        resp = self._request(
            "POST",
            "/jobs/claim",
            json={"worker_id": self._worker_id, "kinds": kinds},
            accept=(200, 204),
        )
        if resp.status_code == 204:
            return None
        return parse_job(self._json(resp))

    def renew_lease(self, job: Job) -> Lease:
        body = self._json(self._request("POST", f"/jobs/{job.id}/lease", job=job, json={}))
        try:
            lease = Lease(body["lease"]["token"], float(body["lease"]["duration_seconds"]))
        except (KeyError, TypeError, ValueError) as exc:
            raise PermanentError("malformed lease from API") from exc
        if body.get("cancel_requested"):
            raise JobCancelled("cancel requested")
        return lease

    def report_progress(self, job: Job, progress: Progress) -> ProgressAck:
        body = self._json(
            self._request("POST", f"/jobs/{job.id}/progress", job=job, json=progress.as_dict())
        )
        return ProgressAck(bool(body.get("cancel_requested")))

    def save_checkpoint(self, job: Job, checkpoint: dict[str, Any]) -> None:
        self._request("PUT", f"/jobs/{job.id}/checkpoint", job=job, json=checkpoint).close()

    def complete_job(self, job: Job, result: dict[str, Any]) -> Verdict:
        body = self._json(self._request("POST", f"/jobs/{job.id}/complete", job=job, json=result))
        return Verdict(bool(body.get("accepted")), redact(str(body.get("reason", "")))[:300])

    def fail_job(
        self, job: Job, error: str, *, retryable: bool, details: dict[str, Any] | None = None
    ) -> None:
        payload = {"error": redact(error)[:1000], "retryable": retryable, "details": details or {}}
        self._request("POST", f"/jobs/{job.id}/fail", job=job, json=payload).close()

    def release_job(self, job: Job, reason: str, retry_after: float | None = None) -> None:
        payload = {"reason": redact(reason)[:300], "retry_after": retry_after}
        self._request("POST", f"/jobs/{job.id}/release", job=job, json=payload).close()

    # -- source / artifacts -------------------------------------------------------------------
    def source_info(self, job: Job) -> SourceInfo:
        body = self._json(self._request("GET", f"/jobs/{job.id}/source", job=job))
        sha = body.get("sha256")
        size = body.get("size")
        if not is_sha256_hex(sha) or not isinstance(size, int) or size < 0:
            raise PermanentError("API did not supply a valid source size and sha256")
        return SourceInfo(size, sha)

    def _download(
        self, path: str, job: Job, dest: Path, params: dict[str, Any] | None = None
    ) -> None:
        part = dest.with_name(dest.name + ".part")
        try:
            resp = self._request("GET", path, job=job, params=params, stream=True)
            try:
                with open(part, "wb") as out:
                    for block in resp.iter_content(CHUNK):
                        out.write(block)
            except (requests.RequestException, OSError) as exc:
                raise RetryableError(f"download interrupted: {type(exc).__name__}") from exc
            finally:
                resp.close()
            expected = resp.headers.get("Content-Length")
            if expected and expected.isdigit() and part.stat().st_size != int(expected):
                raise IntegrityError("download size does not match Content-Length")
            part.replace(dest)
        finally:
            part.unlink(missing_ok=True)

    def download_source(self, job: Job, dest: Path) -> None:
        self._download(f"/jobs/{job.id}/source/content", job, dest)

    def download_artifact(self, job: Job, artifact_id: str, dest: Path) -> None:
        if not _JOB_ID.match(artifact_id):
            raise PermanentError("artifact id has an unsafe format")
        self._download(f"/jobs/{job.id}/artifacts/{artifact_id}", job, dest)

    def upload_artifact(
        self, job: Job, role: str, path: Path, sha256: str, name: str
    ) -> ArtifactRef:
        headers = {
            "X-Offorodo-Sha256": sha256,
            "X-Offorodo-Name": quote(name, safe=""),
            "Content-Type": "application/octet-stream",
        }
        with open(path, "rb") as handle:
            body = self._json(
                self._request(
                    "PUT", f"/jobs/{job.id}/artifacts/{role}", job=job, data=handle, headers=headers
                )
            )
        return ArtifactRef(str(body.get("id", "")), body.get("size"), body.get("sha256"))

    # -- files --------------------------------------------------------------------------------
    def plan_files(self, job: Job, entries: list[ManifestEntry]) -> dict[str, PlanDecision]:
        payload = {
            "entries": [
                {"path": e.path, "kind": e.kind, "size": e.size, "sha256": e.sha256}
                for e in entries
            ]
        }
        body = self._json(
            self._request("POST", f"/jobs/{job.id}/files/plan", job=job, json=payload)
        )
        decisions = body.get("decisions")
        if not isinstance(decisions, dict):
            raise PermanentError("malformed plan from API")
        result: dict[str, PlanDecision] = {}
        for entry in entries:
            item = decisions.get(entry.path)
            if not isinstance(item, dict) or "action" not in item:
                raise PermanentError("API plan is missing a decision for a requested path")
            result[entry.path] = PlanDecision(str(item["action"]), str(item.get("reason", "")))
        return result

    def upload_file(self, job: Job, entry: ManifestEntry, path: Path | None) -> StoredFile:
        headers = {
            "X-Offorodo-Path": quote(entry.path, safe="/"),
            "X-Offorodo-Kind": entry.kind,
            "X-Offorodo-Size": str(entry.size),
            "Content-Type": "application/octet-stream",
        }
        if entry.sha256:
            headers["X-Offorodo-Sha256"] = entry.sha256
        if path is None:
            body = self._json(
                self._request("PUT", f"/jobs/{job.id}/files", job=job, data=b"", headers=headers)
            )
        else:
            with open(path, "rb") as handle:
                body = self._json(
                    self._request(
                        "PUT", f"/jobs/{job.id}/files", job=job, data=handle, headers=headers
                    )
                )
        return StoredFile(
            entry.path, int(body.get("size", 0)), body.get("sha256"), body.get("file_ref")
        )

    def verify_files(self, job: Job, paths: list[str]) -> dict[str, VerifyResult]:
        body = self._json(
            self._request("POST", f"/jobs/{job.id}/files/verify", job=job, json={"paths": paths})
        )
        raw = body.get("results")
        if not isinstance(raw, dict):
            raise PermanentError("malformed verify response from API")
        out: dict[str, VerifyResult] = {}
        for path in paths:
            item = raw.get(path)
            if not isinstance(item, dict):
                out[path] = VerifyResult(False, message="no verification result from API")
            else:
                out[path] = VerifyResult(
                    bool(item.get("ok")),
                    item.get("size"),
                    item.get("sha256"),
                    redact(str(item.get("message", "")))[:200],
                )
        return out

    def iter_file(self, job: Job, file_ref: str) -> Iterator[bytes]:
        resp = self._request(
            "GET", f"/jobs/{job.id}/files/content", job=job, params={"ref": file_ref}, stream=True
        )
        try:
            yield from resp.iter_content(CHUNK)
        except requests.RequestException as exc:
            raise RetryableError(f"download interrupted: {type(exc).__name__}") from exc
        finally:
            resp.close()

    def list_export_entries(
        self, job: Job, cursor: str | None
    ) -> tuple[list[ManifestEntry], str | None]:
        params: dict[str, Any] = {"limit": 1000}
        if cursor:
            params["cursor"] = cursor
        body = self._json(
            self._request("GET", f"/jobs/{job.id}/export/entries", job=job, params=params)
        )
        items = body.get("entries")
        if not isinstance(items, list):
            raise PermanentError("malformed export listing from API")
        next_cursor = body.get("next_cursor")
        return [_entry_from_json(i) for i in items], (str(next_cursor) if next_cursor else None)
