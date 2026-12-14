# TaskQueue

A single-host background job queue with an HTTP API, independent workers and a durable SQLite database. The main demo kills a worker just after it claims a job, then shows the **same job ID** succeeding on the replacement worker.

```text
API accepted the job: queued
First worker claimed the job: running (attempt 1)
First worker was killed; starting a real replacement worker
The same job succeeded on attempt 2: {'words': 3, 'characters': 23}
```

## Run the failure demo

On Linux or macOS, with Python 3.11+:

```sh
python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python demo.py
```

The demo starts Uvicorn and two successive worker processes on a temporary database, submits work over HTTP and verifies the resulting job state. It does not touch an existing database.

## Run the service

```sh
python -m uvicorn api:create_app --factory
```

In a second terminal, activate the same virtual environment and run `python worker.py`. Both processes must use the same working directory or the same absolute `QUEUE_DB` path. Inspect the API at [localhost:8000/docs](http://127.0.0.1:8000/docs).

| Endpoint | Behavior |
| --- | --- |
| `POST /jobs` | Enqueue a `word_count` or `checksum` job. Returns `202` and a `Location` header. |
| `GET /jobs/{id}` | Read job status, attempt count and result or error. |
| `GET /health` | Check database access and read counts for each status. |

```sh
curl -i -X POST http://127.0.0.1:8000/jobs \
  -H 'Content-Type: application/json' -H 'Idempotency-Key: example-1' \
  -d '{"kind":"word_count","text":"hello world"}'
```

Repeat the same request and key to get the same job ID with `200`. Reuse that key with a different payload and the API returns `409`.

A Compose configuration is included for a shared local volume: `docker compose up --build --scale worker=2`. The demo and tests were run without containers; the Compose path was not verified in the development environment.

## Why it works

```mermaid
flowchart LR
    Client --> API[FastAPI]
    API --> DB[(SQLite WAL)]
    Worker1[Worker 1] <--> DB
    Worker2[Worker 2] <--> DB
```

- **Claim:** SQLite grants only one write transaction at a time. A `BEGIN IMMEDIATE` transaction selects an eligible row, increments its attempt count and assigns a unique lease token before releasing the lock.
- **Recover:** the next claim sweep requeues expired attempts or marks the job failed if its retry budget is exhausted. Ordinary handler errors retry with backoff.
- **Commit:** completion checks the token and expiry against the current row, and reads time only after taking the write lock. An expired or superseded attempt cannot overwrite the result of its replacement.
- **Deduplicate:** an idempotency key prevents duplicate *submissions*. It does not prevent duplicate *executions* after a crash.

The included handlers are deterministic and have no external side effects. This is not an exactly-once system: if a worker has changed an external system and dies before acknowledging, a retry may repeat that change. Use a downstream idempotency key or another explicit coordination mechanism before adding such handlers.

### Scope

SQLite is used on one host with one shared local database. The demo has no authentication, quota enforcement, heartbeat, cancellation or distributed storage. Keep the HTTP service on localhost. A job can remain `running` past lease expiry until another worker performs a claim sweep.

## Verification

```sh
python -m pip install -r requirements-dev.txt
python -m pytest -q
```

Tests cover submission idempotency, concurrent claims, stale outcomes, retry exhaustion, HTTP behavior and deterministic process restart recovery. The restart test uses a controlled clock rather than waiting for a timeout. GitHub Actions runs the suite and real HTTP demo.
