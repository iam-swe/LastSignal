"""Independent local worker with a cooperative release checkpoint."""
import argparse
import asyncio
import os
import time

import httpx

from ledger import (
    acknowledge_destination_cancellation, begin_destination_dispatch, claim_job, commit_released_job,
    destination_cancel_delivered, record_destination_denial, record_destination_reply_lost,
)

DB = os.environ["LASTSIGNAL_DB"]


async def send_destination_request(job: str, *, canary: bool) -> httpx.Response | None:
    async with httpx.AsyncClient(trust_env=False, timeout=httpx.Timeout(5, read=12 if canary else 2)) as client:
        request = asyncio.create_task(client.post(
            f"{os.environ['LASTSIGNAL_DESTINATION_URL']}/operations/{job}",
            headers={"Authorization": f"Bearer {os.environ['LASTSIGNAL_DESTINATION_WRITE_TOKEN']}"},
        ))
        try:
            while True:
                done, _ = await asyncio.wait({request}, timeout=0.05)
                if done:
                    return request.result()
                if destination_cancel_delivered(DB, job):
                    # End the local wait. Only the destination can confirm its effect.
                    return None
        finally:
            if not request.done():
                request.cancel()
            await asyncio.gather(request, return_exceptions=True)


def dispatch_to_destination(job: str) -> None:
    while (checkpoint := begin_destination_dispatch(DB, job)) == "waiting":
        time.sleep(0.02)
    if checkpoint != "ready":
        return
    canary = os.environ.get("LASTSIGNAL_DESTINATION_CANARY") == "1"
    try:
        reply = asyncio.run(send_destination_request(job, canary=canary))
        if reply is None:
            acknowledge_destination_cancellation(DB, job)
            return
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
