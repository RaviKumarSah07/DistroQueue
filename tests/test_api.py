from __future__ import annotations

import importlib

import pytest
from fastapi.testclient import TestClient


@pytest.fixture()
def client(monkeypatch, r):
    """Import distroqueue.api fresh, pointed at the test Redis DB, so the
    module-level `_redis` client in api.py talks to DB 15 instead of
    whatever DISTROQUEUE_REDIS_URL points at.
    """
    monkeypatch.setenv("DISTROQUEUE_REDIS_URL", "redis://localhost:6391/15")
    from distroqueue import api as api_module

    importlib.reload(api_module)
    return TestClient(api_module.app)


def test_healthz(client):
    resp = client.get("/healthz")
    assert resp.status_code == 200
    assert resp.json() == {"status": "ok"}


def test_submit_and_fetch_job(client):
    resp = client.post(
        "/jobs", json={"task_name": "add", "args": [1, 2], "kwargs": {}}
    )
    assert resp.status_code == 202
    body = resp.json()
    assert body["state"] == "pending"
    job_id = body["id"]

    resp = client.get(f"/jobs/{job_id}")
    assert resp.status_code == 200
    fetched = resp.json()
    assert fetched["id"] == job_id
    assert fetched["task_name"] == "add"
    assert fetched["args"] == [1, 2]


def test_fetch_unknown_job_404s(client):
    resp = client.get("/jobs/does-not-exist")
    assert resp.status_code == 404
