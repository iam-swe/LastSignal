"""Independent local worker, intentionally unaware of controller cancellation."""
import os
import time

from ledger import claim_job, commit_released_job

DB = os.environ["LASTSIGNAL_DB"]


if __name__ == "__main__":
    while (job := claim_job(DB)) is None:
        time.sleep(0.02)
    # The harness releases this gate after stopping the controller.
    while not commit_released_job(DB, job):
        time.sleep(0.02)
