"""Every request HttpApiClient sends must match a route and body in the contract copy."""

from __future__ import annotations

import contextlib
import json
import re
from pathlib import Path

from conftest import make_job
from offorodo_worker.api import HttpApiClient
from offorodo_worker.models import ManifestEntry, Progress

SPEC = json.loads((Path(__file__).parent / "contract" / "openapi.json").read_text())


class Sent(Exception):
    pass


def check(value, schema, where):
    if "$ref" in schema:
        schema = SPEC["components"]["schemas"][schema["$ref"].rsplit("/", 1)[1]]
    if "anyOf" in schema:
        errors = []
        for option in schema["anyOf"]:
            try:
                return check(value, option, where)
            except AssertionError as exc:
                errors.append(str(exc))
        raise AssertionError(errors)
    kinds = {
        "object": dict,
        "array": list,
        "string": str,
        "integer": int,
        "number": (int, float),
        "boolean": bool,
        "null": type(None),
    }
    if kind := schema.get("type"):
        assert isinstance(value, kinds[kind]), f"{where}: expected {kind}, got {value!r}"
    if "enum" in schema:
        assert value in schema["enum"], f"{where}: {value!r} not allowed"
    if "maxLength" in schema:
        assert len(value) <= schema["maxLength"], f"{where}: too long"
    if isinstance(value, dict):
        props = schema.get("properties", {})
        assert set(schema.get("required", [])) <= set(value), f"{where}: missing field"
        if schema.get("additionalProperties") is False:
            assert set(value) <= set(props), f"{where}: extra {set(value) - set(props)}"
        for key, item in value.items():
            if key in props:
                check(item, props[key], f"{where}.{key}")
    if isinstance(value, list) and "items" in schema:
        for item in value:
            check(item, schema["items"], where)


def test_requests_match_the_contract(tmp_path, monkeypatch):
    client = HttpApiClient("http://127.0.0.1:9", "wk_a.b", "worker-7")
    sent = []

    def capture(method, path, **kw):
        sent.append((method, "/api/v1/worker" + path, kw.get("json")))
        raise Sent

    monkeypatch.setattr(client, "_request", capture)
    job = make_job("backup", job_id="j1")
    blob = tmp_path / "f"
    blob.write_bytes(b"x")
    entry = ManifestEntry(path="a.md", kind="file", size=1, sha256="0" * 64)
    calls = [
        lambda: client.claim_job(["backup", "restore"]),
        lambda: client.renew_lease(job),
        lambda: client.report_progress(job, Progress()),
        lambda: client.save_checkpoint(job, {"seq": 1}),
        lambda: client.release_job(job, "busy", 5.0),
        lambda: client.complete_job(job, {}),
        lambda: client.fail_job(job, "boom", retryable=True),
        lambda: client.acknowledge_cancel(job),
        lambda: client.source_info(job),
        lambda: client.download_source(job, tmp_path / "s"),
        lambda: client.upload_artifact(job, "archive", blob, "0" * 64, "v.zip"),
        lambda: client.download_artifact(job, "art1", tmp_path / "d"),
        lambda: client.plan_files(job, [entry]),
        lambda: client.upload_file(job, entry, blob),
        lambda: client.verify_files(job, ["a.md"]),
        lambda: list(client.iter_file(job, "ref")),
        lambda: client.list_export_entries(job, None),
    ]
    for call in calls:
        with contextlib.suppress(Sent):
            call()
    assert len(sent) == len(calls)
    for method, path, body in sent:
        matches = [
            ops[method.lower()]
            for template, ops in SPEC["paths"].items()
            if re.fullmatch(re.sub(r"\{\w+\}", "[^/]+", template), path) and method.lower() in ops
        ]
        assert matches, f"{method} {path} is not in the contract"
        content = matches[0].get("requestBody", {}).get("content", {})
        if body is not None:
            check(body, content["application/json"]["schema"], f"{method} {path}")
