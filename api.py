import os
from typing import Literal
from fastapi import FastAPI, HTTPException, Header, Response
from pydantic import BaseModel, Field
from queue_service import Queue, Conflict


class JobRequest(BaseModel):
    kind: Literal["word_count", "checksum"]
    text: str = Field(max_length=100_000)
    max_attempts: int = Field(default=3, ge=1, le=5)


def create_app(path=None):
    app = FastAPI(title="TaskQueue", version="0.2.0")
    queue = Queue(path or os.getenv("QUEUE_DB", "jobs.db"))

    @app.post("/jobs", status_code=202)
    def submit(
        body: JobRequest,
        response: Response,
        idempotency_key: str | None = Header(
            default=None, min_length=1, max_length=128
        ),
    ):
        try:
            job_id, created = queue.submit(
                body.kind, {"text": body.text}, idempotency_key, body.max_attempts
            )
        except Conflict as exc:
            raise HTTPException(409, str(exc)) from exc
        if not created:
            response.status_code = 200
        response.headers["Location"] = f"/jobs/{job_id}"
        return {"id": job_id, "created": created}

    @app.get("/jobs/{job_id}")
    def get(job_id: str):
        job = queue.get(job_id)
        if job is None:
            raise HTTPException(404, "Job not found")
        return job

    @app.get("/health")
    def health():
        return {"status": "ok", "queue": queue.counts()}

    return app
