"""Independent local worker with a cooperative release checkpoint."""
import argparse
import os
import time

from ledger import claim_job, commit_released_job

DB = os.environ["LASTSIGNAL_DB"]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jobs", type=int, default=1, help="Number of jobs to process")
    args = parser.parse_args()
    if args.jobs < 1:
        parser.error("--jobs must be positive")
    for _ in range(args.jobs):
        while (job := claim_job(DB)) is None:
            time.sleep(0.02)
        # Wait for either the test gate or a delivered cancellation request.
        while not commit_released_job(DB, job):
            time.sleep(0.02)
