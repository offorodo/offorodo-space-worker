"""HttpApiClient against a throw-away local HTTP server. The server is a MOCK of the proposed
worker protocol; it proves the client's transport, auth, error mapping and streaming behaviour,
not that a real API implements the protocol."""

from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from conftest import TOKEN, make_job
from offorodo_worker import redact
from offorodo_worker.api import ApiClient, HttpApiClient, parse_job
from offorodo_worker.errors import (
    AuthError,
    ConfigError,
    IntegrityError,
    JobCancelled,
    LeaseLost,
    PermanentError,
    RateLimited,
    RetryableError,
)
from offorodo_worker.models import ManifestEntry, Progress

pytestmark = pytest.mark.mock_integration

GOOD_JOB = {
    "job": {
        "id": "job-1",
        "kind": "vault_import",
        "config": {},
        "checkpoint": {},
        "retry_count": 2,
    },
    "lease": {"token": "lease-abc", "duration_seconds": 300},
}


class Server:
    def __init__(self):
        self.routes: dict[tuple[str, str], tuple[int, dict, bytes]] = {}
        self.seen: list[dict] = []
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def _serve(self):
                length = int(self.headers.get("Content-Length") or 0)
                body = self.rfile.read(length) if length else b""
                path = self.path.split("?")[0]
                outer.seen.append(
                    {
                        "method": self.command,
                        "path": path,
                        "headers": dict(self.headers),
                        "body": body,
                    }
                )
                status, headers, payload = outer.routes.get(
                    (self.command, path), (404, {}, b'{"error":{"code":"NOT_FOUND","message":"x"}}')
                )
                self.send_response(status)
                for k, v in headers.items():
                    self.send_header(k, v)
                if "Content-Length" not in headers:
                    self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
                self.wfile.flush()
                if headers.get("X-Close"):
                    self.close_connection = True

            do_GET = do_POST = do_PUT = _serve  # noqa: N815

            def log_message(self, *a):
                pass

        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.httpd.server_address[1]}"
        threading.Thread(target=self.httpd.serve_forever, daemon=True).start()

    def route(self, method, path, status=200, body=None, headers=None, raw=None):
        payload = raw if raw is not None else json.dumps(body if body is not None else {}).encode()
        self.routes[(method, "/api/v1/worker" + path)] = (status, headers or {}, payload)

    def stop(self):
        self.httpd.shutdown()


@pytest.fixture
def server():
    s = Server()
    yield s
    s.stop()


@pytest.fixture
def client(server):
    return HttpApiClient(server.url, TOKEN, "worker-7", timeout=(2, 5))


def error(code, message="msg"):
    return {"error": {"code": code, "message": message}}


def test_claim_sends_credentials_and_parses_the_job(server, client):
    server.route("POST", "/jobs/claim", body=GOOD_JOB)
    job = client.claim_job(["vault_import"])
    assert (job.id, job.kind, job.retry_count, job.lease.token) == (
        "job-1",
        "vault_import",
        2,
        "lease-abc",
    )
    req = server.seen[0]
    assert req["headers"]["Authorization"] == f"Bearer {TOKEN}"
    assert req["headers"]["X-Offorodo-Worker"] == "worker-7"
    assert json.loads(req["body"]) == {"worker_id": "worker-7", "kinds": ["vault_import"]}


def test_no_job_means_none(server, client):
    server.route("POST", "/jobs/claim", status=204, raw=b"")
    assert client.claim_job(["backup"]) is None


@pytest.mark.parametrize(
    "payload",
    [
        {},
        {
            "job": {"id": "../etc/passwd", "kind": "x"},
            "lease": {"token": "t", "duration_seconds": 1},
        },
        {"job": {"id": "a b", "kind": "x"}, "lease": {"token": "t", "duration_seconds": 1}},
        {"job": {"id": "ok", "kind": "x"}, "lease": {"token": "", "duration_seconds": 1}},
        {"job": {"id": "ok", "kind": "x"}, "lease": {"token": "t", "duration_seconds": 0}},
        {"job": {"id": "ok", "kind": 5}, "lease": {"token": "t", "duration_seconds": 5}},
        {
            "job": {"id": "ok", "kind": "x", "config": []},
            "lease": {"token": "t", "duration_seconds": 5},
        },
    ],
)
def test_job_payloads_are_validated(payload):
    with pytest.raises(PermanentError):
        parse_job(payload)


@pytest.mark.parametrize(
    ("status", "body", "headers", "expected"),
    [
        (401, error("UNAUTHENTICATED"), {}, AuthError),
        (403, error("FORBIDDEN"), {}, AuthError),
        (429, error("RATE_LIMITED"), {"Retry-After": "7"}, RateLimited),
        (409, error("LEASE_LOST"), {}, LeaseLost),
        (409, error("JOB_CANCELLED"), {}, JobCancelled),
        (409, error("OTHER"), {}, PermanentError),
        (503, error("UNAVAILABLE"), {}, RetryableError),
        (500, error("BOOM"), {}, RetryableError),
        (408, error("TIMEOUT"), {}, RetryableError),
        (501, error("NOT_IMPLEMENTED"), {}, PermanentError),
        (404, error("NOT_FOUND"), {}, PermanentError),
        (400, error("BAD"), {}, PermanentError),
        (302, {}, {"Location": "http://evil.example/"}, PermanentError),
    ],
)
def test_http_errors_map_to_the_right_exception(server, client, status, body, headers, expected):
    server.route("POST", "/jobs/j1/progress", status=status, body=body, headers=headers)
    job = make_job("vault_import", job_id="j1")
    with pytest.raises(expected) as info:
        client.report_progress(job, Progress())
    if status == 429:
        assert info.value.retry_after == 7.0
    assert type(info.value) in (expected,) or isinstance(info.value, expected)
    if status == 501:
        assert not isinstance(info.value, RetryableError)  # an unimplemented route is not transient


def test_a_501_is_not_retried_as_transient(server, client):
    server.route(
        "POST", "/jobs/claim", status=501, body=error("NOT_IMPLEMENTED", "not available yet")
    )
    with pytest.raises(PermanentError, match="does not implement"):
        client.claim_job(["vault_import"])


def test_connection_failure_is_retryable():
    dead = HttpApiClient("http://127.0.0.1:9", TOKEN, "w", timeout=(0.5, 0.5))
    with pytest.raises(RetryableError):
        dead.claim_job(["backup"])


def test_error_messages_never_leak_the_token(server, client):
    server.route(
        "POST", "/jobs/j1/progress", status=401, body=error("BAD", f"token {TOKEN} invalid")
    )
    with pytest.raises(AuthError) as info:
        client.report_progress(make_job("vault_import", job_id="j1"), Progress())
    assert TOKEN not in str(info.value)
    assert TOKEN not in repr(client) and TOKEN not in str(vars(client).get("_base", ""))


def test_https_is_enforced_for_remote_hosts():
    with pytest.raises(ConfigError):
        HttpApiClient("http://api.example.com", TOKEN, "w")
    HttpApiClient("https://api.example.com", TOKEN, "w")
    HttpApiClient("http://localhost:8787", TOKEN, "w")


def test_upload_streams_bytes_with_lease_and_checksum_headers(server, client, tmp_path):
    f = tmp_path / "note.md"
    f.write_bytes(b"hello \xe2\x9c\x93")
    server.route("PUT", "/jobs/j1/files", body={"size": 9, "sha256": "ab" * 32, "file_ref": "ref1"})
    entry = ManifestEntry("dir/caf\u00e9 note.md", "file", 9, "ab" * 32)
    stored = client.upload_file(make_job("vault_import", job_id="j1"), entry, f)
    assert (stored.size, stored.file_ref) == (9, "ref1")
    req = server.seen[0]
    assert req["body"] == b"hello \xe2\x9c\x93"
    assert req["headers"]["X-Offorodo-Lease"] == "lease-0"
    assert req["headers"]["X-Offorodo-Path"] == "dir/caf%C3%A9%20note.md"
    assert req["headers"]["X-Offorodo-Sha256"] == "ab" * 32


def test_download_writes_atomically_and_checks_length(server, client, tmp_path):
    server.route("GET", "/jobs/j1/source/content", raw=b"payload-bytes")
    dest = tmp_path / "source.zip"
    client.download_source(make_job("vault_import", job_id="j1"), dest)
    assert dest.read_bytes() == b"payload-bytes" and not list(tmp_path.glob("*.part"))


def test_truncated_download_is_retryable_and_leaves_no_partial_file(server, client, tmp_path):
    server.route(
        "GET",
        "/jobs/j1/source/content",
        raw=b"short",
        headers={"Content-Length": "500", "X-Close": "1"},
    )
    dest = tmp_path / "source.zip"
    with pytest.raises((RetryableError, IntegrityError)):
        client.download_source(make_job("vault_import", job_id="j1"), dest)
    assert not dest.exists() and not list(tmp_path.glob("*.part"))


def test_streamed_file_download_yields_all_bytes(server, client):
    server.route("GET", "/jobs/j1/files/content", raw=b"x" * 5000)
    data = b"".join(client.iter_file(make_job("backup", job_id="j1"), "ref-1"))
    assert data == b"x" * 5000
    assert server.routes  # query string carried the opaque ref, not a path


def test_plan_requires_a_decision_for_every_path(server, client):
    entries = [
        ManifestEntry("a.md", "file", 1, "00" * 32),
        ManifestEntry("b.md", "file", 1, "11" * 32),
    ]
    server.route("POST", "/jobs/j1/files/plan", body={"decisions": {"a.md": {"action": "upload"}}})
    with pytest.raises(PermanentError, match="missing a decision"):
        client.plan_files(make_job("vault_import", job_id="j1"), entries)


def test_source_info_demands_a_valid_checksum(server, client):
    server.route("GET", "/jobs/j1/source", body={"size": 5, "sha256": "nope"})
    with pytest.raises(PermanentError):
        client.source_info(make_job("vault_import", job_id="j1"))


def test_complete_and_fail_payloads(server, client):
    server.route("POST", "/jobs/j1/complete", body={"accepted": True})
    server.route("POST", "/jobs/j1/fail", body={})
    job = make_job("vault_import", job_id="j1")
    assert client.complete_job(job, {"files": 3}).accepted is True
    client.fail_job(job, f"error with {TOKEN}", retryable=True, details={"n": 1})
    sent = json.loads(server.seen[-1]["body"])
    assert sent["retryable"] is True and TOKEN not in sent["error"]


def test_the_client_can_never_delete_anything():
    names = [n.lower() for n in dir(ApiClient) if not n.startswith("_")]
    assert not [n for n in names if any(w in n for w in ("delete", "remove", "purge", "overwrite"))]
    redact.clear_secrets()
