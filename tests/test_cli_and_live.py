from __future__ import annotations

import os
import urllib.request

import pytest

from offorodo_worker.cli import main

LIVE = os.environ.get("OFORODO_INTEGRATION_API_URL")


@pytest.mark.unit
def test_cli_reports_config_errors_with_exit_code_2(monkeypatch, capsys):
    monkeypatch.delenv("OFORODO_API_URL", raising=False)
    monkeypatch.delenv("OFORODO_WORKER_TOKEN", raising=False)
    assert main(["run"]) == 2
    assert "OFORODO_API_URL" in capsys.readouterr().err


@pytest.mark.unit
def test_cli_version(capsys):
    assert main(["version"]) == 0
    assert capsys.readouterr().out.strip() == "0.1.0"


@pytest.mark.unit
def test_cli_rejects_plain_http_to_remote_hosts(monkeypatch, capsys):
    monkeypatch.setenv("OFORODO_API_URL", "http://api.example.com")
    monkeypatch.setenv("OFORODO_WORKER_TOKEN", "x" * 20)
    assert main(["run"]) == 2
    assert "https" in capsys.readouterr().err


@pytest.mark.integration
@pytest.mark.skipif(not LIVE, reason="set OFORODO_INTEGRATION_API_URL to run against a REAL API")
def test_live_api_health_and_status_endpoints():
    """REAL integration test: only the two endpoints that exist today in offorodo-space-api."""
    base = LIVE.rstrip("/")
    assert base.startswith("https://") or base.startswith("http://localhost")
    with urllib.request.urlopen(base + "/health", timeout=15) as resp:  # noqa: S310
        assert resp.status == 200
    with urllib.request.urlopen(base + "/api/v1/status", timeout=15) as resp:  # noqa: S310
        assert resp.status in (200, 503)
