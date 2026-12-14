from concurrent.futures import ThreadPoolExecutor
import pytest
from fastapi.testclient import TestClient
from queue_service import Queue, Conflict
from api import create_app
from worker import run_once


@pytest.fixture
def env(tmp_path):
    now = [1000.0]
    return Queue(tmp_path / "jobs.db", lambda: now[0]), now


def submit(q, **kw):
    return q.submit("word_count", {"text": "hello world"}, **kw)[0]


def test_lifecycle(env):
    q, _ = env
    j = submit(q)
    assert q.get(j)["status"] == "queued"
    assert run_once(q)
    assert q.get(j)["result"] == {"words": 2, "characters": 11}
    assert not run_once(q)


def test_idempotency(env):
    q, _ = env
    j = submit(q, key="abc")
    assert q.submit("word_count", {"text": "hello world"}, "abc") == (j, False)
    with pytest.raises(Conflict):
        q.submit("checksum", {"text": "different"}, "abc")


def test_retry_and_exhaustion(env):
    q, now = env
    j = submit(q, max_attempts=2)
    assert q.finish(q.claim(), error="TestError")
    assert q.claim() is None
    now[0] += 2
    assert q.finish(q.claim(), error="TestError")
    assert q.get(j)["status"] == "failed"


def test_expired_lease(env):
    q, now = env
    j = submit(q)
    old = q.claim(lease_seconds=5)
    now[0] += 5
    new = q.claim()
    assert old["lease_token"] != new["lease_token"]
    assert not q.finish(old, result={"stale": True})
    assert q.finish(new, result={"ok": True})
    assert q.get(j)["attempts"] == 2


def test_final_lease_expiry(env):
    q, now = env
    j = submit(q, max_attempts=1)
    q.claim(lease_seconds=5)
    now[0] += 5
    assert q.claim() is None
    assert q.get(j)["status"] == "failed"


def test_concurrent_claims(env):
    q, _ = env
    ids = {submit(q) for _ in range(12)}
    with ThreadPoolExecutor(max_workers=8) as pool:
        claims = list(pool.map(lambda _: q.claim(), range(16)))
    actual = [j["id"] for j in claims if j]
    assert len(actual) == len(set(actual)) == 12
    assert set(actual) == ids


def test_api(tmp_path):
    path = tmp_path / "api.db"
    client = TestClient(create_app(path))
    body = {"kind": "checksum", "text": "abc"}
    res = client.post("/jobs", json=body, headers={"Idempotency-Key": "test"})
    assert res.status_code == 202
    job = res.json()["id"]
    assert (
        client.post("/jobs", json=body, headers={"Idempotency-Key": "test"}).status_code
        == 200
    )
    assert (
        client.post(
            "/jobs", json={**body, "text": "new"}, headers={"Idempotency-Key": "test"}
        ).status_code
        == 409
    )
    assert (
        client.post("/jobs", json={"kind": "unknown", "text": "a"}).status_code == 422
    )
    assert client.get("/jobs/missing").status_code == 404
    assert run_once(Queue(path))
    assert client.get("/jobs/" + job).json()["status"] == "succeeded"
    assert client.get("/health").json()["queue"]["succeeded"] == 1


def test_process_restart_recovers_same_job(tmp_path):
    """Kill the claimant between its committed claim and handling, then start a fresh worker."""
    import json
    import os
    from pathlib import Path
    import subprocess
    import sys

    path = tmp_path / "persistent.db"
    root = Path(__file__).resolve().parents[1]
    given = Queue(path)
    job = submit(given)
    frozen = given.get(job)["created_at"] + 1
    env = {**os.environ, "QUEUE_DB": str(path), "FROZEN_CLOCK": str(frozen)}

    claimant = """
import json, os, time
from queue_service import Queue
queue = Queue(os.environ["QUEUE_DB"], clock=lambda: float(os.environ["FROZEN_CLOCK"]))
claim = queue.claim(lease_seconds=5)
print(json.dumps(claim), flush=True)
time.sleep(60)
"""
    with subprocess.Popen(
        [sys.executable, "-c", claimant],
        cwd=root,
        env=env,
        stdout=subprocess.PIPE,
        text=True,
    ) as proc:
        try:
            assert json.loads(proc.stdout.readline())["id"] == job
            assert given.get(job)["status"] == "running"
            assert Queue(path, clock=lambda: frozen + 4).claim() is None
        finally:
            proc.kill()
            proc.communicate(timeout=5)

    replacement = """
import os
from queue_service import Queue
from worker import run_once
queue = Queue(os.environ["QUEUE_DB"], clock=lambda: float(os.environ["FROZEN_CLOCK"]) + 5)
assert run_once(queue)
"""
    subprocess.run(
        [sys.executable, "-c", replacement], cwd=root, env=env, check=True, timeout=5
    )
    with TestClient(create_app(path)) as client:
        final = client.get(f"/jobs/{job}").json()
    assert final["status"] == "succeeded"
    assert final["attempts"] == 2
    assert final["result"] == {"words": 2, "characters": 11}


def test_finish_checks_expiry_after_lock(env, monkeypatch):
    """A queued write must not acknowledge a job using a pre-lock timestamp."""
    from contextlib import contextmanager

    q, now = env
    job = submit(q)
    claim = q.claim(lease_seconds=5)
    connect = q.connect

    class Connection:
        def __init__(self, db):
            self.db = db

        def execute(self, statement, *args):
            if statement == "BEGIN IMMEDIATE":
                # Model time passing while SQLite grants the write lock.
                now[0] += 5
            return self.db.execute(statement, *args)

        def __getattr__(self, name):
            return getattr(self.db, name)

    @contextmanager
    def connector():
        with connect() as db:
            yield Connection(db)

    with monkeypatch.context() as patch:
        patch.setattr(q, "connect", connector)
        assert not q.finish(claim, result={"should_not_commit": True})

    retry = q.claim()
    assert retry["id"] == job
    assert retry["attempts"] == 2
