"""Run a worker alongside the HTTP service."""

import argparse
import logging
import os
import time

from queue_service import HANDLERS, Queue

log = logging.getLogger(__name__)


def run_once(queue: Queue, lease_seconds: float = 30) -> bool:
    job = queue.claim(lease_seconds)
    if job is None:
        return False

    try:
        result = HANDLERS[job["kind"]](job["payload"])
    except Exception as exc:
        log.warning(
            "job=%s attempt=%d failed: %s",
            job["id"],
            job["attempts"],
            type(exc).__name__,
        )
        committed = queue.finish(job, error=type(exc).__name__)
    else:
        committed = queue.finish(job, result=result)
        if committed:
            log.info("job=%s attempt=%d succeeded", job["id"], job["attempts"])

    if not committed:
        log.warning("job=%s obsolete lease; discarded outcome", job["id"])
    return True


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--once", action="store_true", help="Process at most one ready job and exit"
    )
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    queue = Queue(os.getenv("QUEUE_DB", "jobs.db"))
    if args.once:
        run_once(queue)
        return
    try:
        while True:
            if not run_once(queue):
                time.sleep(0.25)
    except KeyboardInterrupt:
        log.info("Worker stopped")


if __name__ == "__main__":
    main()
