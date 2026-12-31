"""SQLite execution registry and test oracle for jobs and effects."""
from __future__ import annotations

from contextlib import closing
from dataclasses import dataclass, field
from hashlib import sha256
import secrets
import sqlite3
from pathlib import Path
from time import time
from uuid import uuid4


@dataclass(frozen=True, slots=True)
class Execution:
    execution_id: str
    parent_id: str | None
    root_id: str
    kind: str
    state: str


@dataclass(frozen=True, slots=True)
class ExecutionGrant:
    epoch: int
    token: str = field(repr=False)


@dataclass(frozen=True, slots=True)
class AuthorizedExecution:
    execution: Execution
    grant: ExecutionGrant
    control_token: str = field(repr=False)


@dataclass(frozen=True, slots=True)
class Revocation:
    epoch: int
    seq: int


@dataclass(frozen=True, slots=True)
class WorkflowStop:
    root_id: str
    request_seq: int
    revoked_seq: int
    native_settled_seq: int | None


@dataclass(frozen=True, slots=True)
class OperationSnapshot:
    execution: Execution
    request_seq: int | None
    release_delivery_seq: int | None
    acknowledgement_seq: int | None
    job_state: str | None
    effect_seq: int | None
    commit_event_seq: int | None
    denial_seq: int | None
    destination_dispatched: bool = False


@dataclass(frozen=True, slots=True)
class StopSnapshot:
    operations: list[OperationSnapshot]
    local_stop_seq: int | None
    request_seq: int | None
    authority_epoch: int | None
    revoked_seq: int | None
    ledger_seq: int


class AuthorityDenied(ValueError):
    """An operation lacks valid authority for its execution."""


class DelegationCancelled(ValueError):
    """An ancestor has already requested cancellation."""


class NativeReleaseStopped(ValueError):
    """The owner has closed this release to native task admission."""


RELEASE_JOB_KIND = "mcp_release"
ACTIVE_STATES = {"queued", "running"}
TRANSITIONS = {
    "queued": {"running", "cancelled"},
    "running": {"succeeded", "failed", "cancelled"},
    "succeeded": set(),
    "failed": set(),
    "cancelled": set(),
}

SCHEMA = """
CREATE TABLE IF NOT EXISTS executions (
    execution_id TEXT PRIMARY KEY NOT NULL,
    parent_id TEXT REFERENCES executions(execution_id),
    root_id TEXT NOT NULL REFERENCES executions(execution_id),
    kind TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('queued', 'running', 'succeeded', 'failed', 'cancelled'))
);
CREATE INDEX IF NOT EXISTS executions_by_parent ON executions(parent_id);
CREATE TABLE IF NOT EXISTS jobs (
    execution_id TEXT PRIMARY KEY,
    state TEXT NOT NULL,
    gate_open INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS events (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    execution_id TEXT NOT NULL,
    kind TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS events_by_execution_and_kind ON events(execution_id, kind, seq);
CREATE TABLE IF NOT EXISTS effects (
    execution_id TEXT PRIMARY KEY,
    commit_seq INTEGER NOT NULL REFERENCES events(seq)
);
CREATE TABLE IF NOT EXISTS cancellation_requests (
    execution_id TEXT PRIMARY KEY NOT NULL REFERENCES executions(execution_id),
    request_seq INTEGER NOT NULL REFERENCES events(seq),
    release_delivery_seq INTEGER REFERENCES events(seq)
);
CREATE TABLE IF NOT EXISTS execution_authorities (
    root_id TEXT PRIMARY KEY NOT NULL REFERENCES executions(execution_id),
    epoch INTEGER NOT NULL CHECK (epoch > 0),
    grant_digest BLOB NOT NULL,
    control_digest BLOB NOT NULL,
    expires_at REAL NOT NULL,
    revoked_seq INTEGER REFERENCES events(seq)
);
CREATE TABLE IF NOT EXISTS workflow_stops (
    root_id TEXT PRIMARY KEY NOT NULL REFERENCES execution_authorities(root_id),
    request_seq INTEGER NOT NULL REFERENCES events(seq),
    revoked_seq INTEGER NOT NULL REFERENCES events(seq),
    native_settled_seq INTEGER REFERENCES events(seq)
);
CREATE TABLE IF NOT EXISTS release_grants (
    execution_id TEXT PRIMARY KEY NOT NULL REFERENCES executions(execution_id),
    epoch INTEGER NOT NULL CHECK (epoch > 0)
);
CREATE TABLE IF NOT EXISTS native_release_tasks (
    execution_id TEXT PRIMARY KEY NOT NULL REFERENCES jobs(execution_id),
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    cancel_received_seq INTEGER REFERENCES events(seq)
);
CREATE TABLE IF NOT EXISTS native_task_handles (
    task_id TEXT PRIMARY KEY NOT NULL,
    execution_id TEXT UNIQUE NOT NULL REFERENCES native_release_tasks(execution_id)
);
CREATE TABLE IF NOT EXISTS native_release_stops (
    root_id TEXT NOT NULL REFERENCES execution_authorities(root_id),
    execution_id TEXT NOT NULL,
    stop_seq INTEGER NOT NULL REFERENCES events(seq),
    PRIMARY KEY (root_id, execution_id)
);
"""

SUBTREE_CTE = """
WITH RECURSIVE subtree(execution_id, depth) AS (
    SELECT execution_id, 0 FROM executions WHERE execution_id = ?
    UNION ALL
    SELECT child.execution_id, subtree.depth + 1
    FROM executions AS child JOIN subtree ON child.parent_id = subtree.execution_id
)
"""


def connect(db: str | Path) -> sqlite3.Connection:
    conn = sqlite3.connect(db, timeout=5)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys=ON")
    return conn


def init_db(db: str | Path) -> None:
    with closing(connect(db)) as conn, conn:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.executescript(SCHEMA)
        # Phase 1 jobs were standalone executions and used "committed" for success.
        conn.execute(
            """
            INSERT INTO executions (execution_id, parent_id, root_id, kind, state)
            SELECT execution_id, NULL, execution_id, ?,
                   CASE state WHEN 'committed' THEN 'succeeded' ELSE state END
            FROM jobs
            WHERE NOT EXISTS (
                SELECT 1 FROM executions WHERE executions.execution_id = jobs.execution_id
            )
            """,
            (RELEASE_JOB_KIND,),
        )


def _token_digest(token: str) -> bytes:
    return sha256(token.encode()).digest()


def _check_control(digest: bytes | None, token: str | None, *, required: bool = False) -> None:
    if digest is None and token is None and not required:
        return
    if digest is None or token is None or not secrets.compare_digest(digest, _token_digest(token)):
        raise AuthorityDenied("Valid control authority required")


def _check_execution_grant(
    conn: sqlite3.Connection, root_id: str, grant: ExecutionGrant | None
) -> None:
    authority = conn.execute(
        "SELECT epoch, grant_digest, expires_at, revoked_seq FROM execution_authorities WHERE root_id = ?",
        (root_id,),
    ).fetchone()
    if authority is None and grant is None:
        return
    if (authority is None or grant is None or grant.epoch != authority["epoch"]
            or authority["revoked_seq"] is not None or time() >= authority["expires_at"]
            or not secrets.compare_digest(authority["grant_digest"], _token_digest(grant.token))):
        raise AuthorityDenied("Valid execution grant required")


def check_release_grant(db: str | Path, parent_id: str, grant: ExecutionGrant) -> None:
    """Check gateway admission. Job creation repeats the check in its write transaction."""
    with closing(connect(db)) as conn:
        parent = conn.execute(
            "SELECT root_id FROM executions WHERE execution_id = ?", (parent_id,)
        ).fetchone()
        if parent is None:
            raise AuthorityDenied("Valid execution grant required")
        _check_execution_grant(conn, parent["root_id"], grant)


def _insert_execution(
    conn: sqlite3.Connection,
    execution_id: str,
    parent_id: str | None,
    kind: str,
    grant: ExecutionGrant | None = None,
) -> Execution:
    root_id = execution_id
    if parent_id is not None:
        parent = conn.execute(
            "SELECT root_id FROM executions WHERE execution_id = ?", (parent_id,)
        ).fetchone()
        if parent is None:
            raise ValueError(f"Unknown parent execution: {parent_id}")
        root_id = parent["root_id"]
        _check_execution_grant(conn, root_id, grant)
        stopped_ancestor = conn.execute(
            """
            WITH RECURSIVE ancestors(execution_id, parent_id) AS (
                SELECT execution_id, parent_id FROM executions WHERE execution_id = ?
                UNION ALL
                SELECT parent.execution_id, parent.parent_id
                FROM executions AS parent JOIN ancestors ON parent.execution_id = ancestors.parent_id
            )
            SELECT 1 FROM ancestors JOIN cancellation_requests USING (execution_id)
            LIMIT 1
            """,
            (parent_id,),
        ).fetchone()
        if stopped_ancestor is not None:
            raise DelegationCancelled(f"Cancellation requested in ancestry of execution: {parent_id}")
    elif grant is not None:
        raise AuthorityDenied("Execution grant requires a registered parent")

    execution = Execution(execution_id, parent_id, root_id, kind, "queued")
    conn.execute(
        """
        INSERT INTO executions (execution_id, parent_id, root_id, kind, state)
        VALUES (?, ?, ?, ?, ?)
        """,
        (execution.execution_id, execution.parent_id, execution.root_id, execution.kind,
         execution.state),
    )
    return execution


def create_execution(
    db: str | Path, *, kind: str, parent_id: str | None = None, grant: ExecutionGrant | None = None
) -> Execution:
    """Register a new queued execution and inherit the parent's root."""
    if kind == RELEASE_JOB_KIND:
        raise ValueError("Register release jobs with create_job")
    with closing(connect(db)) as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        return _insert_execution(conn, str(uuid4()), parent_id, kind, grant)


def create_authorized_execution(
    db: str | Path, *, kind: str = "controller", ttl_seconds: int = 300
) -> AuthorizedExecution:
    """Create a protected root and issue its execution and control credentials."""
    if kind == RELEASE_JOB_KIND:
        raise ValueError("Register release jobs with create_job")
    if type(ttl_seconds) is not int or ttl_seconds <= 0:
        raise ValueError("Grant lifetime must be a positive number of seconds")
    grant = ExecutionGrant(epoch=1, token=secrets.token_urlsafe(32))
    control_token = secrets.token_urlsafe(32)
    with closing(connect(db)) as conn, conn:
        execution = _insert_execution(conn, str(uuid4()), None, kind)
        conn.execute(
            """
            INSERT INTO execution_authorities (root_id, epoch, grant_digest, control_digest, expires_at)
            VALUES (?, ?, ?, ?, ?)
            """,
            (execution.execution_id, grant.epoch, _token_digest(grant.token),
             _token_digest(control_token), time() + ttl_seconds),
        )
        return AuthorizedExecution(execution, grant, control_token)


def revoke_authority(db: str | Path, root_id: str, *, control_token: str) -> Revocation:
    """Retire the root grant and return the durable revocation event."""
    with closing(connect(db)) as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        return _revoke_root(conn, root_id, _controlled_root(conn, root_id, control_token))


def _controlled_root(conn: sqlite3.Connection, root_id: str, control_token: str) -> sqlite3.Row:
    authority = conn.execute(
        "SELECT epoch, control_digest, revoked_seq FROM execution_authorities WHERE root_id = ?", (root_id,),
    ).fetchone()
    if authority is None:
        raise AuthorityDenied("Valid control authority required for a protected root")
    _check_control(authority["control_digest"], control_token, required=True)
    return authority


def _revoke_root(conn: sqlite3.Connection, root_id: str, authority: sqlite3.Row) -> Revocation:
    if authority["revoked_seq"] is not None:
        return Revocation(authority["epoch"], authority["revoked_seq"])
    epoch = authority["epoch"] + 1
    seq = record(conn, root_id, "authority_revoked")
    conn.execute("UPDATE execution_authorities SET epoch = ?, revoked_seq = ? WHERE root_id = ?", (epoch, seq, root_id))
    return Revocation(epoch, seq)


def _read_workflow_stop(conn: sqlite3.Connection, root_id: str) -> WorkflowStop | None:
    stop = conn.execute("SELECT * FROM workflow_stops WHERE root_id = ?", (root_id,)).fetchone()
    return WorkflowStop(**stop) if stop is not None else None


def accept_workflow_stop(db: str | Path, root_id: str, *, control_token: str) -> WorkflowStop:
    """Atomically accept one root Stop and fence effects in this ledger."""
    with closing(connect(db)) as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        authority = _controlled_root(conn, root_id, control_token)
        stop = _read_workflow_stop(conn, root_id)
        if stop is not None:
            return stop
        _request_scope_cancellation(conn, root_id)
        request_seq = conn.execute("SELECT request_seq FROM cancellation_requests WHERE execution_id = ?", (root_id,)).fetchone()[0]
        revocation = _revoke_root(conn, root_id, authority)
        conn.execute("INSERT INTO workflow_stops VALUES (?, ?, ?, NULL)", (root_id, request_seq, revocation.seq))
        return WorkflowStop(root_id, request_seq, revocation.seq, None)


def read_workflow_stop(db: str | Path, root_id: str, *, control_token: str) -> WorkflowStop | None:
    with closing(connect(db)) as conn:
        _controlled_root(conn, root_id, control_token)
        return _read_workflow_stop(conn, root_id)


def read_workflow_native_releases(db: str | Path, stop: WorkflowStop, *, control_token: str) -> list[str]:
    with closing(connect(db)) as conn:
        _controlled_root(conn, stop.root_id, control_token)
        rows = conn.execute(
            """SELECT execution_id FROM native_release_tasks JOIN executions USING (execution_id)
               WHERE root_id = ? ORDER BY execution_id""", (stop.root_id,),
        ).fetchall()
        return [row["execution_id"] for row in rows]


def record_workflow_native_settlement(db: str | Path, stop: WorkflowStop, *, control_token: str) -> WorkflowStop:
    """Close native delivery after the controller observes its terminal statuses."""
    with closing(connect(db)) as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        _controlled_root(conn, stop.root_id, control_token)
        current = _read_workflow_stop(conn, stop.root_id)
        if current is None or current.request_seq != stop.request_seq:
            raise ValueError("Unknown accepted workflow Stop")
        if current.native_settled_seq is not None:
            return current
        active = conn.execute(
            """SELECT 1 FROM native_release_tasks JOIN jobs USING (execution_id)
               JOIN executions USING (execution_id)
               WHERE root_id = ? AND jobs.state NOT IN ('cancelled', 'committed', 'authority_denied', 'destination_reply_lost')
               LIMIT 1""", (stop.root_id,),
        ).fetchone()
        if active is not None:
            raise ValueError("Workflow has unsettled native releases")
        seq = record(conn, stop.root_id, "workflow_stop_native_settled")
        conn.execute("UPDATE workflow_stops SET native_settled_seq = ? WHERE root_id = ?", (seq, stop.root_id))
        return WorkflowStop(current.root_id, current.request_seq, current.revoked_seq, seq)


def get_execution(db: str | Path, execution_id: str) -> Execution | None:
    with closing(connect(db)) as conn:
        row = conn.execute(
            "SELECT * FROM executions WHERE execution_id = ?", (execution_id,)
        ).fetchone()
    return Execution(**row) if row is not None else None


def descendants(db: str | Path, execution_id: str) -> list[Execution]:
    """Read the subtree below an execution, with parents before children."""
    with closing(connect(db)) as conn:
        return _subtree(conn, execution_id)[1:]


def _subtree(conn: sqlite3.Connection, execution_id: str) -> list[Execution]:
    rows = conn.execute(
        SUBTREE_CTE + """
        SELECT executions.*
        FROM subtree JOIN executions USING (execution_id)
        ORDER BY subtree.depth, executions.execution_id
        """,
        (execution_id,),
    )
    return [Execution(**row) for row in rows]


def read_stop_snapshot(db: str | Path, execution_id: str) -> StopSnapshot:
    """Read lineage, control records, and release effect evidence at one SQLite snapshot."""
    uri = f"{Path(db).resolve().as_uri()}?mode=ro"
    with closing(sqlite3.connect(uri, uri=True, timeout=5)) as conn, conn:
        conn.row_factory = sqlite3.Row
        conn.execute("BEGIN")
        rows = conn.execute(
            SUBTREE_CTE + """
            SELECT executions.*, jobs.state AS job_state, effects.commit_seq AS effect_seq,
                   cancellation_requests.request_seq, cancellation_requests.release_delivery_seq,
                   (SELECT MIN(seq) FROM events
                    WHERE execution_id = executions.execution_id AND kind = 'controller_cancelled') AS local_stop_seq,
                   (SELECT MAX(seq) FROM events
                    WHERE execution_id = executions.execution_id
                      AND kind = 'cancellation_acknowledged') AS acknowledgement_seq,
                   (SELECT MAX(seq) FROM events
                    WHERE execution_id = executions.execution_id
                      AND kind = 'effect_committed') AS commit_event_seq,
                   (SELECT MAX(seq) FROM events
                    WHERE execution_id = executions.execution_id
                      AND kind = 'effect_denied') AS denial_seq,
                   EXISTS(SELECT 1 FROM events WHERE execution_id = executions.execution_id
                          AND kind = 'destination_dispatch_started') AS destination_dispatched
            FROM subtree JOIN executions USING (execution_id)
            LEFT JOIN jobs USING (execution_id)
            LEFT JOIN effects USING (execution_id)
            LEFT JOIN cancellation_requests USING (execution_id)
            ORDER BY subtree.depth, executions.execution_id
            """,
            (execution_id,),
        ).fetchall()
        if not rows:
            raise ValueError(f"Unknown execution: {execution_id}")
        control = conn.execute(
            """
            WITH RECURSIVE ancestors(execution_id, parent_id) AS (
                SELECT execution_id, parent_id FROM executions WHERE execution_id = ?
                UNION ALL
                SELECT parent.execution_id, parent.parent_id
                FROM executions AS parent JOIN ancestors ON parent.execution_id = ancestors.parent_id
            )
            SELECT MIN(request_seq) AS request_seq, MIN(events.seq) AS local_stop_seq
            FROM ancestors LEFT JOIN cancellation_requests USING (execution_id)
            LEFT JOIN events ON events.execution_id = ancestors.execution_id AND events.kind = 'controller_cancelled'
            """,
            (execution_id,),
        ).fetchone()
        authority = conn.execute(
            "SELECT epoch, revoked_seq FROM execution_authorities WHERE root_id = ?",
            (rows[0]["root_id"],),
        ).fetchone()
        ledger_seq = conn.execute("SELECT COALESCE(MAX(seq), 0) FROM events").fetchone()[0]

    operations = [
        OperationSnapshot(
            execution=Execution(row["execution_id"], row["parent_id"], row["root_id"],
                                row["kind"], row["state"]),
            request_seq=row["request_seq"],
            release_delivery_seq=row["release_delivery_seq"],
            acknowledgement_seq=row["acknowledgement_seq"],
            job_state=row["job_state"],
            effect_seq=row["effect_seq"],
            commit_event_seq=row["commit_event_seq"],
            denial_seq=row["denial_seq"],
            destination_dispatched=bool(row["destination_dispatched"]),
        )
        for row in rows
    ]
    local_stops = [control["local_stop_seq"], *(row["local_stop_seq"] for row in rows)]
    return StopSnapshot(
        operations, min((seq for seq in local_stops if seq is not None), default=None),
        control["request_seq"], authority["epoch"] if authority else None,
        authority["revoked_seq"] if authority else None, ledger_seq,
    )


def request_cancellation(db: str | Path, execution_id: str) -> list[Execution]:
    """Persist subtree cancellation and return executions still eligible for delivery."""
    with closing(connect(db)) as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        return _request_scope_cancellation(conn, execution_id)


def _request_scope_cancellation(conn: sqlite3.Connection, execution_id: str) -> list[Execution]:
    subtree = _subtree(conn, execution_id)
    if not subtree:
        raise ValueError(f"Unknown execution: {execution_id}")
    _request_cancellation(conn, execution_id)
    active = [entry for entry in subtree if entry.state in ACTIVE_STATES]
    for entry in active:
        _request_cancellation(conn, entry.execution_id)
    return active


def _request_cancellation(conn: sqlite3.Connection, execution_id: str) -> None:
    existing = conn.execute(
        "SELECT 1 FROM cancellation_requests WHERE execution_id = ?", (execution_id,)
    ).fetchone()
    if existing is None:
        seq = record(conn, execution_id, "cancel_requested")
        conn.execute(
            "INSERT INTO cancellation_requests (execution_id, request_seq) VALUES (?, ?)",
            (execution_id, seq),
        )


def transition_execution(db: str | Path, execution_id: str, state: str) -> None:
    """Record a local lifecycle transition for a controller or task."""
    with closing(connect(db)) as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            "SELECT kind, state FROM executions WHERE execution_id = ?", (execution_id,)
        ).fetchone()
        if row is None:
            raise ValueError(f"Unknown execution: {execution_id}")
        if row["kind"] == RELEASE_JOB_KIND:
            raise ValueError("Release job lifecycle is managed by the worker")
        current = row["state"]
        if state == current:
            return
        if state not in TRANSITIONS[current]:
            raise ValueError(f"Invalid execution transition: {current} to {state}")
        conn.execute(
            "UPDATE executions SET state = ? WHERE execution_id = ?", (state, execution_id)
        )
        if state == "cancelled" and conn.execute(
            "SELECT 1 FROM cancellation_requests WHERE execution_id = ?", (execution_id,)
        ).fetchone():
            record(conn, execution_id, "cancellation_acknowledged")


def record(conn: sqlite3.Connection, execution_id: str, kind: str) -> int:
    cursor = conn.execute(
        "INSERT INTO events(execution_id, kind) VALUES (?, ?)",
        (execution_id, kind),
    )
    return int(cursor.lastrowid)


def create_job(
    db: str | Path, execution_id: str, *, parent_id: str | None = None,
    grant: ExecutionGrant | None = None, native_task: bool = False, task_handle: str | None = None,
) -> float | None:
    with closing(connect(db)) as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        if native_task:
            closed = conn.execute(
                """SELECT native_release_stops.root_id FROM native_release_stops
                   JOIN executions ON executions.root_id = native_release_stops.root_id
                   WHERE executions.execution_id = ? AND native_release_stops.execution_id = ?""",
                (parent_id, execution_id),
            ).fetchone()
            if closed is not None:
                _check_execution_grant(conn, closed["root_id"], grant)
                raise NativeReleaseStopped("Stop closed native release admission")
        _insert_execution(conn, execution_id, parent_id, RELEASE_JOB_KIND, grant)
        conn.execute(
            "INSERT INTO jobs(execution_id, state) VALUES (?, 'queued')",
            (execution_id,),
        )
        if grant is not None:
            conn.execute(
                "INSERT INTO release_grants (execution_id, epoch) VALUES (?, ?)",
                (execution_id, grant.epoch),
            )
        record(conn, execution_id, "job_accepted")
        if native_task:
            now = time()
            conn.execute(
                "INSERT INTO native_release_tasks (execution_id, created_at, updated_at) VALUES (?, ?, ?)",
                (execution_id, now, now),
            )
            if task_handle is not None:
                conn.execute("INSERT INTO native_task_handles VALUES (?, ?)", (task_handle, execution_id))
            return now
        return None


def _release_for_control(
    conn: sqlite3.Connection, execution_id: str, control_token: str | None, require_control: bool
) -> sqlite3.Row | None:
    job = conn.execute(
        """
        SELECT jobs.state, cancellation_requests.release_delivery_seq, execution_authorities.control_digest
        FROM jobs
        JOIN executions USING (execution_id)
        LEFT JOIN cancellation_requests USING (execution_id)
        LEFT JOIN execution_authorities USING (root_id)
        WHERE jobs.execution_id = ?
        """,
        (execution_id,),
    ).fetchone()
    if job is not None:
        _check_control(job["control_digest"], control_token, required=require_control)
    return job


def get_release_job_status(
    db: str | Path, execution_id: str, *, control_token: str | None = None,
    require_control: bool = False,
) -> str | None:
    with closing(connect(db)) as conn:
        job = _release_for_control(conn, execution_id, control_token, require_control)
        return job["state"] if job else None


def read_native_release_task(
    db: str | Path, task_id: str, *, control_token: str | None,
) -> dict | None:
    with closing(connect(db)) as conn:
        task = conn.execute(
            """
            SELECT native_release_tasks.*, jobs.state, effects.commit_seq, execution_authorities.control_digest
            FROM native_release_tasks JOIN jobs USING (execution_id) JOIN executions USING (execution_id)
            JOIN execution_authorities USING (root_id) LEFT JOIN effects USING (execution_id)
            LEFT JOIN native_task_handles USING (execution_id)
            WHERE COALESCE(native_task_handles.task_id, native_release_tasks.execution_id) = ?
            """, (task_id,),
        ).fetchone()
        if task is None:
            return None
        _check_control(task["control_digest"], control_token, required=True)
        return {key: task[key] for key in ("execution_id", "state", "created_at", "updated_at", "commit_seq")}


def lookup_native_release_handle(db: str | Path, execution_id: str, *, control_token: str | None) -> str | None:
    """Read one accepted operation's handle with its root control credential."""
    with closing(connect(db)) as conn:
        task = conn.execute(
            """
            SELECT COALESCE(native_task_handles.task_id, native_release_tasks.execution_id) AS task_id,
                   execution_authorities.control_digest
            FROM native_release_tasks JOIN executions USING (execution_id)
            JOIN execution_authorities USING (root_id) LEFT JOIN native_task_handles USING (execution_id)
            WHERE native_release_tasks.execution_id = ?
            """,
            (execution_id,),
        ).fetchone()
        if task is None:
            return None
        _check_control(task["control_digest"], control_token, required=True)
        return task["task_id"]


def stop_native_release_admission(
    db: str | Path, root_id: str, execution_id: str, *, control_token: str,
) -> dict:
    """Close admission for one operation or return its already accepted handle."""
    with closing(connect(db)) as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        _controlled_root(conn, root_id, control_token)
        stop = conn.execute(
            "SELECT stop_seq FROM native_release_stops WHERE root_id = ? AND execution_id = ?",
            (root_id, execution_id),
        ).fetchone()
        if stop is None:
            stop_seq = record(conn, execution_id, "native_release_stop_accepted")
            conn.execute("INSERT INTO native_release_stops VALUES (?, ?, ?)", (root_id, execution_id, stop_seq))
        else:
            stop_seq = stop["stop_seq"]
        task = conn.execute(
            """SELECT COALESCE(native_task_handles.task_id, native_release_tasks.execution_id) AS task_id
               FROM native_release_tasks JOIN executions USING (execution_id)
               LEFT JOIN native_task_handles USING (execution_id)
               WHERE root_id = ? AND native_release_tasks.execution_id = ?""",
            (root_id, execution_id),
        ).fetchone()
        return {"root_id": root_id, "execution_id": execution_id, "stop_seq": stop_seq,
                "task_id": task["task_id"] if task else None}


def request_native_release_cancel(
    db: str | Path, task_id: str, *, control_token: str | None, deliver_to_worker: bool = False,
    cancel_in_flight: bool = False,
) -> None:
    """Accept an MCP cancellation request and optionally deliver it to the worker."""
    with closing(connect(db)) as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        task = conn.execute(
            """
            SELECT native_release_tasks.execution_id, cancel_received_seq FROM native_release_tasks
            LEFT JOIN native_task_handles USING (execution_id)
            WHERE COALESCE(native_task_handles.task_id, native_release_tasks.execution_id) = ?
            """, (task_id,),
        ).fetchone()
        if task is None:
            raise ValueError("Unknown native release task")
        execution_id = task["execution_id"]
        job = _release_for_control(conn, execution_id, control_token, True)
        if job["state"] not in ACTIVE_STATES and job["state"] != "destination_in_flight":
            return
        if task["cancel_received_seq"] is None:
            _request_cancellation(conn, execution_id)
            seq = record(conn, execution_id, "mcp_task_cancel_received")
            conn.execute(
                "UPDATE native_release_tasks SET cancel_received_seq = ? WHERE execution_id = ?", (seq, execution_id),
            )
        if deliver_to_worker and (job["state"] in ACTIVE_STATES or cancel_in_flight):
            _deliver_release_cancellation(conn, execution_id, job)


def _deliver_release_cancellation(conn: sqlite3.Connection, execution_id: str, job: sqlite3.Row) -> str:
    _request_cancellation(conn, execution_id)
    if job["release_delivery_seq"] is None:
        seq = record(conn, execution_id, "release_cancel_delivered")
        conn.execute(
            "UPDATE cancellation_requests SET release_delivery_seq = ? WHERE execution_id = ?", (seq, execution_id),
        )
    if job["state"] == "queued":
        _acknowledge_release_cancellation(conn, execution_id)
        return "cancelled"
    return "cancel_requested"


def cancel_release_job(
    db: str | Path, execution_id: str, *, control_token: str | None = None,
    require_control: bool = False,
) -> str:
    """Deliver cancellation to the release service and return its current outcome."""
    with closing(connect(db)) as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        job = _release_for_control(conn, execution_id, control_token, require_control)
        if job is None:
            raise ValueError(f"Unknown release job: {execution_id}")
        if job["state"] not in ACTIVE_STATES:
            return job["state"]

        return _deliver_release_cancellation(conn, execution_id, job)


def claim_job(db: str | Path) -> str | None:
    with closing(connect(db)) as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            "SELECT execution_id FROM jobs WHERE state = 'queued' LIMIT 1"
        ).fetchone()
        if row is None:
            return None
        execution_id = row["execution_id"]
        _set_release_state(conn, execution_id, job_state="running", execution_state="running")
        record(conn, execution_id, "worker_claimed")
        return execution_id


def _release_checkpoint(conn: sqlite3.Connection, execution_id: str) -> str:
    row = conn.execute(
        """
        SELECT jobs.state, jobs.gate_open, cancellation_requests.release_delivery_seq,
               release_grants.epoch AS admitted_epoch, execution_authorities.epoch AS current_epoch,
               execution_authorities.expires_at, execution_authorities.revoked_seq
        FROM jobs
        JOIN executions USING (execution_id)
        LEFT JOIN cancellation_requests USING (execution_id)
        LEFT JOIN release_grants USING (execution_id)
        LEFT JOIN execution_authorities USING (root_id)
        WHERE jobs.execution_id = ?
        """,
        (execution_id,),
    ).fetchone()
    if row is None or row["state"] == "queued":
        raise ValueError(f"Release job has not been claimed: {execution_id}")
    if row["state"] != "running":
        return "settled"
    if row["release_delivery_seq"] is not None:
        _acknowledge_release_cancellation(conn, execution_id)
        return "settled"
    if not row["gate_open"]:
        return "waiting"
    if not _can_commit_effect(row):
        record(conn, execution_id, "effect_denied")
        _set_release_state(conn, execution_id, job_state="authority_denied", execution_state="failed")
        return "settled"
    return "ready"


def commit_released_job(db: str | Path, execution_id: str) -> bool:
    """Run the worker checkpoint and return whether the job has settled."""
    with closing(connect(db)) as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        checkpoint = _release_checkpoint(conn, execution_id)
        if checkpoint != "ready":
            return checkpoint == "settled"
        # The check above and the local effect use the same SQLite transaction.
        seq = record(conn, execution_id, "effect_committed")
        conn.execute(
            "INSERT INTO effects (execution_id, commit_seq) VALUES (?, ?)", (execution_id, seq)
        )
        _set_release_state(conn, execution_id, job_state="committed", execution_state="succeeded")
        return True


def begin_destination_dispatch(db: str | Path, execution_id: str) -> str:
    """Reserve one dispatch. A missing destination reply never reopens it."""
    with closing(connect(db)) as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        checkpoint = _release_checkpoint(conn, execution_id)
        if checkpoint == "ready":
            _set_release_state(conn, execution_id, job_state="destination_in_flight", execution_state="running")
            record(conn, execution_id, "destination_dispatch_started")
        return checkpoint


def _destination_cancel_delivered(conn: sqlite3.Connection, execution_id: str) -> bool:
    return conn.execute(
        """SELECT 1 FROM jobs JOIN cancellation_requests USING (execution_id)
           WHERE execution_id = ? AND jobs.state = 'destination_in_flight' AND release_delivery_seq IS NOT NULL""",
        (execution_id,),
    ).fetchone() is not None


def destination_cancel_delivered(db: str | Path, execution_id: str) -> bool:
    with closing(connect(db)) as conn:
        return _destination_cancel_delivered(conn, execution_id)


def acknowledge_destination_cancellation(db: str | Path, execution_id: str) -> None:
    """Record that the worker stopped waiting for a possibly accepted destination request."""
    with closing(connect(db)) as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        if not _destination_cancel_delivered(conn, execution_id):
            raise ValueError("No delivered cancellation for an in-flight destination request")
        _acknowledge_release_cancellation(conn, execution_id)


def record_destination_reply_lost(db: str | Path, execution_id: str) -> None:
    _settle_destination_dispatch(db, execution_id, event="destination_reply_lost", job_state="destination_reply_lost")


def record_destination_denial(db: str | Path, execution_id: str) -> None:
    _settle_destination_dispatch(db, execution_id, event="destination_promotion_denied", job_state="authority_denied")


def _settle_destination_dispatch(db: str | Path, execution_id: str, *, event: str, job_state: str) -> None:
    with closing(connect(db)) as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        job = conn.execute("SELECT state FROM jobs WHERE execution_id = ?", (execution_id,)).fetchone()
        if job is None or job["state"] != "destination_in_flight":
            raise ValueError("No destination dispatch is in flight")
        record(conn, execution_id, event)
        _set_release_state(conn, execution_id, job_state=job_state, execution_state="failed")


def _can_commit_effect(row: sqlite3.Row) -> bool:
    admitted = row["admitted_epoch"]
    current = row["current_epoch"]
    if admitted is None and current is None:
        return True  # Legacy baseline job.
    return (admitted is not None and admitted == current and row["revoked_seq"] is None
            and time() < row["expires_at"])


def _acknowledge_release_cancellation(conn: sqlite3.Connection, execution_id: str) -> None:
    _set_release_state(conn, execution_id, job_state="cancelled", execution_state="cancelled")
    record(conn, execution_id, "cancellation_acknowledged")


def _set_release_state(
    conn: sqlite3.Connection, execution_id: str, *, job_state: str, execution_state: str
) -> None:
    conn.execute("UPDATE jobs SET state = ? WHERE execution_id = ?", (job_state, execution_id))
    conn.execute("UPDATE native_release_tasks SET updated_at = ? WHERE execution_id = ?", (time(), execution_id))
    conn.execute(
        "UPDATE executions SET state = ? WHERE execution_id = ?", (execution_state, execution_id)
    )


def get_state(db: str | Path, execution_id: str) -> str | None:
    with closing(connect(db)) as conn:
        row = conn.execute(
            "SELECT state FROM jobs WHERE execution_id = ?", (execution_id,)
        ).fetchone()
    return row["state"] if row else None


def mark_controller_cancelled(db: str | Path, execution_id: str) -> None:
    with closing(connect(db)) as conn, conn:
        record(conn, execution_id, "controller_cancelled")


def release_test_gate(db: str | Path, execution_id: str) -> None:
    with closing(connect(db)) as conn, conn:
        conn.execute("UPDATE jobs SET gate_open = 1 WHERE execution_id = ?", (execution_id,))
        record(conn, execution_id, "test_gate_released")


def observations(db: str | Path, execution_id: str) -> list[dict]:
    with closing(connect(db)) as conn:
        return [
            dict(row) for row in conn.execute(
                "SELECT seq, kind FROM events WHERE execution_id = ? ORDER BY seq",
                (execution_id,),
            )
        ]


def effect_seq(db: str | Path, execution_id: str) -> int | None:
    with closing(connect(db)) as conn:
        row = conn.execute(
            "SELECT commit_seq FROM effects WHERE execution_id = ?", (execution_id,)
        ).fetchone()
    return row["commit_seq"] if row else None
