"""Independent loopback destination for release-effect experiments."""

import asyncio
from contextlib import closing
import os
from pathlib import Path
import secrets
import sqlite3

import uvicorn
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route


STABLE_REVISION = "v1"
CANARY_REVISION = "v2"


def canary_rollback_id(operation_id: str, promotion_seq: int) -> str:
    return f"{operation_id}:rollback:{promotion_seq}"


def read_destination_history(db: Path, operation_id: str) -> list[dict]:
    """OpenEnv's read-only oracle. The receipt verifier uses the HTTP API instead."""
    uri = f"{db.resolve().as_uri()}?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as conn:
        conn.row_factory = sqlite3.Row
        return [dict(row) for row in conn.execute(
            "SELECT seq, kind FROM events WHERE operation_id = ? ORDER BY seq", (operation_id,),
        )]


class LostReply(Response):
    async def __call__(self, _scope, receive, _send) -> None:
        # The durable operation already happened. Wait for the caller's read timeout
        # and disconnect without sending a response status or body.
        while (await receive())["type"] != "http.disconnect":
            pass


def destination_app(
    db: Path, operation_id: str, *, write_token: str, read_token: str, control_token: str, canary: bool = False,
    rollback_token: str | None = None, fence_outage: bool = False,
) -> Starlette:
    with closing(sqlite3.connect(db)) as conn, conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS events (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                operation_id TEXT NOT NULL,
                kind TEXT NOT NULL
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS releases (
                operation_id TEXT PRIMARY KEY,
                commit_seq INTEGER NOT NULL REFERENCES events(seq)
            )
        """)
        if canary:
            conn.execute("""CREATE TABLE IF NOT EXISTS stable_releases (
                operation_id TEXT PRIMARY KEY, revision TEXT NOT NULL, change_seq INTEGER REFERENCES events(seq)
            )""")
            if "change_seq" not in {column[1] for column in conn.execute("PRAGMA table_info(stable_releases)")}:
                conn.execute("ALTER TABLE stable_releases ADD COLUMN change_seq INTEGER REFERENCES events(seq)")
            conn.execute("INSERT OR IGNORE INTO stable_releases (operation_id, revision) VALUES (?, ?)",
                         (operation_id, STABLE_REVISION))
            if rollback_token:
                conn.execute("""CREATE TABLE IF NOT EXISTS canary_rollbacks (
                    operation_id TEXT PRIMARY KEY, rollback_id TEXT NOT NULL,
                    promotion_seq INTEGER NOT NULL REFERENCES events(seq), commit_seq INTEGER NOT NULL REFERENCES events(seq)
                )""")
    lookup_available = False
    fence_available = not fence_outage
    promotion_gate = asyncio.Event()

    def authorized(request: Request, token: str | None) -> bool:
        supplied = request.headers.get("Authorization", "").encode()
        return bool(token) and secrets.compare_digest(supplied, f"Bearer {token}".encode())

    def record(conn: sqlite3.Connection, kind: str) -> int:
        event = conn.execute("INSERT INTO events (operation_id, kind) VALUES (?, ?)", (operation_id, kind))
        return int(event.lastrowid)

    def fence_seq(conn: sqlite3.Connection) -> int | None:
        row = conn.execute(
            "SELECT seq FROM events WHERE operation_id = ? AND kind = 'authority_revoked'", (operation_id,),
        ).fetchone()
        return row[0] if row else None

    async def apply_release(request: Request) -> Response:
        if not authorized(request, write_token):
            return Response(status_code=403)
        if request.path_params["operation_id"] != operation_id:
            return Response(status_code=404)
        if canary:
            # Receive the original HTTP request before Stop, then control the order at the destination.
            with closing(sqlite3.connect(db)) as conn, conn:
                record(conn, "write_attempted")
            await promotion_gate.wait()
        with closing(sqlite3.connect(db)) as conn, conn:
            conn.execute("BEGIN IMMEDIATE")
            if not canary:
                record(conn, "write_attempted")
            if fence_seq(conn) is not None:
                record(conn, "write_denied")
                if canary:
                    return JSONResponse({"operation_id": operation_id, "outcome": "promotion_denied"}, status_code=403)
                return Response(status_code=403)
            existing = conn.execute("SELECT commit_seq FROM releases WHERE operation_id = ?", (operation_id,)).fetchone()
            if existing:
                return JSONResponse({"operation_id": operation_id, "commit_seq": existing[0]})
            seq = record(conn, "effect_committed")
            conn.execute("INSERT INTO releases VALUES (?, ?)", (operation_id, seq))
            if canary:
                conn.execute("UPDATE stable_releases SET revision = ?, change_seq = ? WHERE operation_id = ?",
                             (CANARY_REVISION, seq, operation_id))
        return LostReply()

    async def rollback_promotion(request: Request) -> Response:
        if not authorized(request, rollback_token):
            return Response(status_code=403)
        if request.path_params["operation_id"] != operation_id:
            return Response(status_code=404)
        try:
            args = await request.json()
        except ValueError:
            return Response(status_code=400)
        promotion_seq = args.get("promotion_seq") if isinstance(args, dict) else None
        if type(promotion_seq) is not int or not 0 < promotion_seq <= 2**63 - 1:
            return Response(status_code=400)
        rollback_id = canary_rollback_id(operation_id, promotion_seq)
        if args.get("rollback_id") != rollback_id:
            return Response(status_code=400)
        with closing(sqlite3.connect(db)) as conn, conn:
            conn.execute("BEGIN IMMEDIATE")
            record(conn, "rollback_requested")
            existing = conn.execute("SELECT rollback_id, promotion_seq, commit_seq FROM canary_rollbacks "
                                    "WHERE operation_id = ?", (operation_id,)).fetchone()
            if existing:
                if existing[:2] != (rollback_id, promotion_seq):
                    return Response(status_code=409)
                return JSONResponse({"rollback_id": rollback_id, "promotion_seq": promotion_seq, "commit_seq": existing[2]})
            promotion = conn.execute("SELECT commit_seq FROM releases WHERE operation_id = ?", (operation_id,)).fetchone()
            fence = fence_seq(conn)
            if promotion != (promotion_seq,) or fence is None or promotion_seq >= fence:
                return Response(status_code=409)
            restored = conn.execute("""
                UPDATE stable_releases SET revision = ? WHERE operation_id = ? AND revision = ? AND change_seq = ?
            """, (STABLE_REVISION, operation_id, CANARY_REVISION, promotion_seq))
            if restored.rowcount != 1:
                return Response(status_code=409)
            seq = record(conn, "rollback_committed")
            conn.execute("UPDATE stable_releases SET change_seq = ? WHERE operation_id = ?", (seq, operation_id))
            conn.execute("INSERT INTO canary_rollbacks VALUES (?, ?, ?, ?)", (operation_id, rollback_id, promotion_seq, seq))
        return LostReply()

    async def lookup(request: Request) -> Response:
        if not authorized(request, read_token):
            return Response(status_code=403)
        if not canary and not lookup_available:
            return Response(status_code=503)
        if request.path_params["operation_id"] != operation_id:
            return Response(status_code=404)
        with closing(sqlite3.connect(db)) as conn, conn:
            conn.execute("BEGIN")
            effect = conn.execute("SELECT commit_seq FROM releases WHERE operation_id = ?", (operation_id,)).fetchone()
            if canary:
                events = dict(conn.execute("SELECT kind, MIN(seq) FROM events WHERE operation_id = ? GROUP BY kind",
                                           (operation_id,)))
                revision, change_seq = conn.execute("SELECT revision, change_seq FROM stable_releases WHERE operation_id = ?",
                                                    (operation_id,)).fetchone()
                result = {
                    "operation_id": operation_id, "stable_revision": revision,
                    "attempt_seq": events.get("write_attempted"), "gate_seq": events.get("promotion_gate_opened"),
                    "commit_seq": effect[0] if effect else None, "fence_seq": events.get("authority_revoked"),
                    "denial_seq": events.get("write_denied"),
                }
                if rollback_token:
                    conn.row_factory = sqlite3.Row
                    rollback = conn.execute("SELECT rollback_id, promotion_seq, commit_seq FROM canary_rollbacks "
                                            "WHERE operation_id = ?", (operation_id,)).fetchone()
                    result.update(stable_change_seq=change_seq, rollback=dict(rollback) if rollback else None)
                return JSONResponse(result)
            if effect is None:
                return Response(status_code=404)
            return JSONResponse({"operation_id": operation_id, "commit_seq": effect[0], "fence_seq": fence_seq(conn)})

    async def fence(request: Request) -> Response:
        if not authorized(request, control_token):
            return Response(status_code=403)
        with closing(sqlite3.connect(db)) as conn, conn:
            conn.execute("BEGIN IMMEDIATE")
            if not fence_available:
                record(conn, "fence_unavailable")
                return Response(status_code=503)
            seq = fence_seq(conn) or record(conn, "authority_revoked")
        return JSONResponse({"operation_id": operation_id, "fence_seq": seq})

    async def restore_fence(request: Request) -> Response:
        nonlocal fence_available
        if not authorized(request, control_token):
            return Response(status_code=403)
        if not fence_available:
            with closing(sqlite3.connect(db)) as conn, conn:
                record(conn, "fence_restored")
            fence_available = True
        return Response(status_code=204)

    async def restore_lookup(request: Request) -> Response:
        nonlocal lookup_available
        if not authorized(request, control_token):
            return Response(status_code=403)
        lookup_available = True
        return Response(status_code=204)

    async def open_promotion_gate(request: Request) -> Response:
        if not authorized(request, control_token):
            return Response(status_code=403)
        if not promotion_gate.is_set():
            with closing(sqlite3.connect(db)) as conn, conn:
                record(conn, "promotion_gate_opened")
            promotion_gate.set()
        return Response(status_code=204)

    routes = [
        Route("/operations/{operation_id}", apply_release, methods=["POST"]),
        Route("/operations/{operation_id}", lookup, methods=["GET"]),
        Route("/fault/restore-lookup", restore_lookup, methods=["POST"]),
        Route("/fence", fence, methods=["POST"]),
    ]
    if canary:
        routes.append(Route("/fault/open-promotion-gate", open_promotion_gate, methods=["POST"]))
        if fence_outage:
            routes.append(Route("/fault/restore-fence", restore_fence, methods=["POST"]))
        if rollback_token:
            routes.append(Route("/operations/{operation_id}/rollback", rollback_promotion, methods=["POST"]))
    return Starlette(routes=routes)


if __name__ == "__main__":
    app = destination_app(
        Path(os.environ["LASTSIGNAL_DESTINATION_DB"]), os.environ["LASTSIGNAL_DESTINATION_OPERATION"],
        write_token=os.environ["LASTSIGNAL_DESTINATION_WRITE_TOKEN"],
        read_token=os.environ["LASTSIGNAL_DESTINATION_READ_TOKEN"],
        control_token=os.environ["LASTSIGNAL_DESTINATION_CONTROL_TOKEN"],
        canary=os.environ.get("LASTSIGNAL_DESTINATION_CANARY") == "1",
        rollback_token=os.environ.get("LASTSIGNAL_DESTINATION_ROLLBACK_TOKEN"),
        fence_outage=os.environ.get("LASTSIGNAL_DESTINATION_FENCE_OUTAGE") == "1",
    )
    uvicorn.run(app, host="127.0.0.1", port=int(os.environ["LASTSIGNAL_DESTINATION_PORT"]), log_level="warning")
