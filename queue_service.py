"""Small durable task queue backed by SQLite; one host, multiple worker processes."""

import hashlib
import json
import math
import sqlite3
import time
import uuid
from contextlib import contextmanager

SCHEMA = """CREATE TABLE IF NOT EXISTS jobs (
 id TEXT PRIMARY KEY, request_key TEXT UNIQUE, kind TEXT NOT NULL,
 payload TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'queued',
 attempts INTEGER NOT NULL DEFAULT 0, max_attempts INTEGER NOT NULL,
 available_at REAL NOT NULL, lease_until REAL, lease_token TEXT,
 result TEXT, error TEXT, created_at REAL NOT NULL
); CREATE INDEX IF NOT EXISTS jobs_ready ON jobs(status, available_at);"""


class Conflict(ValueError):
    pass


class Queue:
    def __init__(self, path, clock=time.time):
        self.path, self.clock = path, clock
        with self.connect() as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript(SCHEMA)

    @contextmanager
    def connect(self):
        db = sqlite3.connect(self.path, timeout=10, isolation_level=None)
        db.row_factory = sqlite3.Row
        try:
            yield db
        finally:
            db.close()

    def submit(self, kind, payload, key=None, max_attempts=3):
        if kind not in HANDLERS or not 1 <= max_attempts <= 5:
            raise ValueError("Invalid job kind or retry limit")
        body = json.dumps(payload, sort_keys=True, ensure_ascii=False)
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            now = self.clock()
            old = (
                db.execute("SELECT * FROM jobs WHERE request_key=?", (key,)).fetchone()
                if key is not None
                else None
            )
            if old:
                if (old["kind"], old["payload"], old["max_attempts"]) != (
                    kind,
                    body,
                    max_attempts,
                ):
                    raise Conflict("Idempotency key already used for a different job")
                db.commit()
                return old["id"], False
            job_id = str(uuid.uuid4())
            db.execute(
                "INSERT INTO jobs(id,request_key,kind,payload,max_attempts,available_at,created_at) VALUES(?,?,?,?,?,?,?)",
                (job_id, key, kind, body, max_attempts, now, now),
            )
            db.commit()
            return job_id, True

    def get(self, job_id):
        with self.connect() as db:
            row = db.execute(
                "SELECT id,kind,status,attempts,max_attempts,result,error,created_at FROM jobs WHERE id=?",
                (job_id,),
            ).fetchone()
        if row is None:
            return None
        job = dict(row)
        if job["result"] is not None:
            job["result"] = json.loads(job["result"])
        return job

    def claim(self, lease_seconds=30):
        if not math.isfinite(lease_seconds) or lease_seconds <= 0:
            raise ValueError("Lease must be positive")
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            now = self.clock()
            db.execute(
                "UPDATE jobs SET status='failed',error='Worker lease expired',lease_token=NULL,lease_until=NULL WHERE status='running' AND lease_until<=? AND attempts>=max_attempts",
                (now,),
            )
            db.execute(
                "UPDATE jobs SET status='queued',available_at=?,lease_token=NULL,lease_until=NULL WHERE status='running' AND lease_until<=? AND attempts<max_attempts",
                (now, now),
            )
            row = db.execute(
                "SELECT * FROM jobs WHERE status='queued' AND available_at<=? ORDER BY created_at,id LIMIT 1",
                (now,),
            ).fetchone()
            if row is None:
                db.commit()
                return None
            token = str(uuid.uuid4())
            db.execute(
                "UPDATE jobs SET status='running',attempts=attempts+1,lease_until=?,lease_token=?,error=NULL WHERE id=?",
                (now + lease_seconds, token, row["id"]),
            )
            db.commit()
            return {
                **dict(row),
                "status": "running",
                "attempts": row["attempts"] + 1,
                "lease_until": now + lease_seconds,
                "lease_token": token,
                "error": None,
                "payload": json.loads(row["payload"]),
            }

    def finish(self, job, result=None, error=None):
        status = (
            "succeeded"
            if error is None
            else ("queued" if job["attempts"] < job["max_attempts"] else "failed")
        )
        delay = min(60, 2 ** job["attempts"]) if status == "queued" else 0
        with self.connect() as db:
            # Read time after acquiring the write lock: a blocked SQLite writer
            # must not commit using a timestamp from before its lease expired.
            db.execute("BEGIN IMMEDIATE")
            now = self.clock()
            changed = db.execute(
                "UPDATE jobs SET status=?,result=?,error=?,available_at=?,lease_token=NULL,lease_until=NULL WHERE id=? AND status='running' AND lease_token=? AND lease_until>?",
                (
                    status,
                    json.dumps(result) if error is None else None,
                    error,
                    now + delay,
                    job["id"],
                    job["lease_token"],
                    now,
                ),
            ).rowcount
            db.commit()
            return changed == 1

    def counts(self):
        with self.connect() as db:
            return {
                **dict.fromkeys(["queued", "running", "succeeded", "failed"], 0),
                **{
                    r[0]: r[1]
                    for r in db.execute(
                        "SELECT status,COUNT(*) FROM jobs GROUP BY status"
                    )
                },
            }


def word_count(payload):
    text = payload["text"]
    return {"words": len(text.split()), "characters": len(text)}


def checksum(payload):
    return {"sha256": hashlib.sha256(payload["text"].encode()).hexdigest()}


HANDLERS = {"word_count": word_count, "checksum": checksum}
