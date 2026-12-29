"""Independent local worker with a cooperative release checkpoint."""
import argparse
import os
import time

import httpx

from ledger import (
    begin_destination_dispatch, claim_job, commit_released_job, record_destination_denial, record_destination_reply_lost,
)

DB = os.environ["LASTSIGNAL_DB"]


def dispatch_to_destination(job: str) -> None:
    while (checkpoint := begin_destination_dispatch(DB, job)) == "waiting":
        time.sleep(0.02)
    if checkpoint != "ready":
        return
    canary = os.environ.get("LASTSIGNAL_DESTINATION_CANARY") == "1"
    with httpx.Client(trust_env=False, timeout=httpx.Timeout(5, read=12 if canary else 2)) as client:
        try:
            reply = client.post(
                f"{os.environ['LASTSIGNAL_DESTINATION_URL']}/operations/{job}",
                headers={"Authorization": f"Bearer {os.environ['LASTSIGNAL_DESTINATION_WRITE_TOKEN']}"},
            )
            if canary and reply.status_code == 403 and reply.json() == {"operation_id": job, "outcome": "promotion_denied"}:
                record_destination_denial(DB, job)
                return
            reply.raise_for_status()
        except (httpx.ReadTimeout, httpx.ReadError, httpx.RemoteProtocolError):
            record_destination_reply_lost(DB, job)
            return
    raise RuntimeError("The destination reply was delivered during the lost-reply schedule")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jobs", type=int, default=1, help="Number of jobs to process")
    args = parser.parse_args()
    if args.jobs < 1:
        parser.error("--jobs must be positive")
    for _ in range(args.jobs):
        while (job := claim_job(DB)) is None:
            time.sleep(0.02)
        if job == os.environ.get("LASTSIGNAL_DESTINATION_OPERATION"):
            dispatch_to_destination(job)
            continue
        # Wait for either the test gate or a delivered cancellation request.
        while not commit_released_job(DB, job):
            time.sleep(0.02)
