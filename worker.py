"""Independent local worker, intentionally unaware of controller cancellation."""
import os
import time

from ledger import connect, record

DB = os.environ["LASTSIGNAL_DB"]


def claim() -> str | None:
    with connect(DB) as conn:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute("SELECT execution_id FROM jobs WHERE state='queued' LIMIT 1").fetchone()
        if row is None:
            return None
        job = row["execution_id"]
        conn.execute("UPDATE jobs SET state='running' WHERE execution_id=?", (job,))
        record(conn, job, "worker_claimed")
        return job


def commit_when_released(job: str) -> None:
    # A test-only barrier produces a repeatable race, not a timing-dependent sleep.
    while True:
        with connect(DB) as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT gate_open FROM jobs WHERE execution_id=?", (job,)
            ).fetchone()
            if row["gate_open"]:
                seq = record(conn, job, "effect_committed")
                conn.execute("INSERT INTO effects VALUES (?, ?)", (job, seq))
                conn.execute("UPDATE jobs SET state='committed' WHERE execution_id=?", (job,))
                return
        time.sleep(0.02)


if __name__ == "__main__":
    while (job := claim()) is None:
        time.sleep(0.02)
    commit_when_released(job)
