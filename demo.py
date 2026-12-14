"""Demonstrate recovery after a worker dies. Runs only against a temporary database."""

from __future__ import annotations

import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
from urllib.error import URLError
from urllib.request import Request, urlopen

WORKER_PAUSE = """
import os, sys, time
from queue_service import Queue
queue = Queue(os.environ["QUEUE_DB"])
job = queue.claim(lease_seconds=1.25)
if job is None:
    sys.exit("No queued job to claim")
print(job["id"], flush=True)
time.sleep(60)
"""


def request(url, data=None):
    headers = (
        {"Content-Type": "application/json", "Idempotency-Key": "restart-demo"}
        if data
        else {}
    )
    body = json.dumps(data).encode() if data else None
    with urlopen(Request(url, data=body, headers=headers), timeout=2) as res:
        return json.load(res)


def main():
    root = Path(__file__).resolve().parent
    with tempfile.TemporaryDirectory(prefix="taskqueue-demo-") as temp:
        env = {**os.environ, "QUEUE_DB": str(Path(temp) / "jobs.sqlite3")}
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            sock.listen()
            base = f"http://127.0.0.1:{sock.getsockname()[1]}"
            server = subprocess.Popen(
                [
                    sys.executable,
                    "-m",
                    "uvicorn",
                    "api:create_app",
                    "--factory",
                    "--fd",
                    str(sock.fileno()),
                    "--log-level",
                    "warning",
                ],
                cwd=root,
                env=env,
                pass_fds=(sock.fileno(),),
            )
        try:
            for _ in range(50):
                if server.poll() is not None:
                    raise RuntimeError("API stopped before becoming ready")
                try:
                    request(base + "/health")
                    break
                except (URLError, TimeoutError, ConnectionError):
                    time.sleep(0.05)
            else:
                raise RuntimeError("API failed to become ready")
            job = request(
                base + "/jobs",
                {"kind": "word_count", "text": "durable background jobs"},
            )
            url = base + "/jobs/" + job["id"]
            print("1. API accepted the job: queued", flush=True)
            claiming = subprocess.Popen(
                [sys.executable, "-u", "-c", WORKER_PAUSE],
                cwd=root,
                env=env,
                stdout=subprocess.PIPE,
                text=True,
            )
            try:
                claimed_id = claiming.stdout.readline().strip()
                assert claimed_id == job["id"]
                before = request(url)
                assert (before["status"], before["attempts"]) == ("running", 1)
                print(
                    "2. First worker claimed the job: running (attempt 1)", flush=True
                )
            finally:
                claiming.kill()
                claiming.communicate(timeout=5)
            print(
                "3. First worker was killed; starting a real replacement worker",
                flush=True,
            )
            worker = subprocess.Popen([sys.executable, "worker.py"], cwd=root, env=env)
            try:
                for _ in range(80):
                    after = request(url)
                    if after["status"] == "succeeded":
                        break
                    time.sleep(0.05)
                assert (after["status"], after["attempts"]) == ("succeeded", 2), after
                assert after["result"] == {"words": 3, "characters": 23}, after
                print(
                    f'4. The same job succeeded on attempt 2: {after["result"]}',
                    flush=True,
                )
            finally:
                worker.terminate()
                worker.wait(timeout=5)
        finally:
            server.terminate()
            server.wait(timeout=5)


if __name__ == "__main__":
    main()
