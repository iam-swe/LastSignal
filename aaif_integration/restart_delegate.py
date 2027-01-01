"""Process entry point for the A2A delegate in the missing-handle experiment."""

import asyncio
from contextlib import asynccontextmanager, closing
import os
from pathlib import Path

import httpx
import uvicorn
from a2a.server.agent_execution import RequestContext
from a2a.server.events import EventQueue
from a2a.server.tasks import TaskUpdater
from a2a.types import DataPart, Part
from a2a.utils import new_task
from opensandbox.config import ConnectionConfig

from aaif_integration.delegation import SandboxTestAgent
from aaif_integration.native_tasks import NativeTaskClient
from cancellation import get_a2a_task
from demo import release_arguments
from ledger import ExecutionGrant, NativeReleaseStopped, connect, record, transition_execution


RECOVERY_ARTIFACT = "lastsignal-dispatch-recovery"


def read_intent(db: Path, operation_id: str) -> dict | None:
    with closing(connect(db)) as conn:
        intent = conn.execute("SELECT * FROM delegated_dispatches WHERE operation_id = ?", (operation_id,)).fetchone()
        return dict(intent) if intent else None


def sandbox_handle(db: Path, execution_id: str) -> str:
    with closing(connect(db)) as conn:
        row = conn.execute("SELECT remote_id FROM integration_handles WHERE execution_id = ?", (execution_id,)).fetchone()
        if row is None:
            raise RuntimeError("The original delegate did not save its sandbox handle")
        return row["remote_id"]


class RestartableReleaseAgent(SandboxTestAgent):
    def __init__(self, db: Path, agent_id: str, sandbox_id: str, connection: ConnectionConfig, *,
                 operation_id: str, mcp_url: str, grant: ExecutionGrant, pause_before_send: bool = False,
                 mcp_target: str | None = None, mcp_read_timeout: float = 3):
        super().__init__(db, agent_id, sandbox_id, connection, submit_release=self.dispatch_release)
        self.operation_id = operation_id
        self.mcp_url = mcp_url
        self.mcp_target = mcp_target
        self.grant = grant
        self.pause_before_send = pause_before_send
        self.mcp_read_timeout = mcp_read_timeout
        with closing(connect(db)) as conn, conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS delegated_dispatches (
                    operation_id TEXT PRIMARY KEY NOT NULL,
                    delegate_id TEXT NOT NULL REFERENCES executions(execution_id),
                    message_id TEXT NOT NULL,
                    task_handle TEXT
                )
            """)

    async def execute(self, context: RequestContext, queue: EventQueue) -> None:
        message_id = context.message.message_id
        intent = read_intent(self.db, self.operation_id)
        if intent is None:
            await super().execute(context, queue)
            return

        task = new_task(context.message)
        await queue.enqueue_event(task)
        updater = TaskUpdater(queue, task.id, task.context_id)
        if intent["message_id"] != message_id or intent["delegate_id"] != self.agent_id:
            await updater.reject()
            return
        # A durable intent without a handle covers ambiguous dispatch. Replaying
        # the A2A message must not issue another MCP tools/call for that release.
        with closing(connect(self.db)) as conn, conn:
            record(conn, self.operation_id, "delegate_replayed_intent_without_redispatch")
        await updater.add_artifact(name=RECOVERY_ARTIFACT, parts=[Part(root=DataPart(data={
            "operation_id": intent["operation_id"], "dispatch": "held",
            "acceptance": "unknown" if intent["task_handle"] is None else "accepted",
            "mcp_task_handle_persisted": intent["task_handle"] is not None,
        }))])
        await updater.complete()

    async def dispatch_release(self, message_id: str) -> str:
        # The base agent invokes this only after the OpenSandbox check succeeds.
        with closing(connect(self.db)) as conn, conn:
            record(conn, self.sandbox_id, "sandbox_test_passed")
            conn.execute("INSERT INTO delegated_dispatches VALUES (?, ?, ?, NULL)",
                         (self.operation_id, self.agent_id, message_id))
            record(conn, self.operation_id, "delegate_dispatch_intent_saved")
        if self.pause_before_send:
            # The harness kills this process after it observes the committed intent.
            await asyncio.Event().wait()
        async with httpx.AsyncClient(trust_env=False, timeout=httpx.Timeout(10, read=self.mcp_read_timeout)) as client:
            mcp = NativeTaskClient(client, self.mcp_url, target=self.mcp_target)
            await mcp.discover()
            try:
                args = release_arguments(self.operation_id, self.agent_id, self.grant)
                if os.environ.get("LASTSIGNAL_CLOSE_STREAM") == "1":
                    async with asyncio.TaskGroup() as group:
                        pending = group.create_task(mcp.start(args))
                        async with asyncio.timeout(30):
                            while not self.db.with_suffix(".close").exists():
                                if pending.done():
                                    raise RuntimeError("Creation completed before stream closure")
                                await asyncio.sleep(0.01)
                        pending.cancel()
                    if not pending.cancelled():
                        raise RuntimeError("Creation did not abort")
                    await client.aclose()
                    with closing(connect(self.db)) as conn, conn:
                        record(conn, self.operation_id, "delegate_closed_mcp_stream")
                    raise RuntimeError("Injected MCP response stream closure")
                handle = await mcp.start(args)
            except NativeReleaseStopped:
                with closing(connect(self.db)) as conn, conn:
                    record(conn, self.operation_id, "mcp_release_denied_after_admission_stop")
                raise
            except httpx.ReadTimeout:
                with closing(connect(self.db)) as conn, conn:
                    record(conn, self.operation_id, "mcp_task_creation_reply_lost")
                raise
        with closing(connect(self.db)) as conn, conn:
            conn.execute("UPDATE delegated_dispatches SET task_handle = ? WHERE operation_id = ?",
                         (handle, self.operation_id))
        return handle


async def read_task_in_state(client: httpx.AsyncClient, url: str, task_id: str, state: str, *, timeout: float = 15) -> dict:
    async with asyncio.timeout(timeout):
        while True:
            task = await get_a2a_task(client, url, task_id)
            current = task["status"]["state"]
            if current == state:
                return task
            if current in {"completed", "failed", "canceled", "rejected"}:
                raise RuntimeError(f"Expected A2A task state {state}, received {current}")
            await asyncio.sleep(0.05)


def main() -> None:
    env = os.environ
    port = int(env["LASTSIGNAL_DELEGATE_PORT"])
    delegate = RestartableReleaseAgent(
        Path(env["LASTSIGNAL_DB"]), env["LASTSIGNAL_DELEGATE_EXECUTION"], env["LASTSIGNAL_SANDBOX_EXECUTION"],
        ConnectionConfig(domain=env["LASTSIGNAL_SANDBOX_DOMAIN"], api_key=env["LASTSIGNAL_SANDBOX_KEY"],
                         use_server_proxy=True, disable_metrics=True),
        operation_id=env["LASTSIGNAL_DELEGATE_OPERATION"], mcp_url=env["LASTSIGNAL_DELEGATE_MCP_URL"],
        grant=ExecutionGrant(int(env["LASTSIGNAL_DELEGATE_EPOCH"]), env["LASTSIGNAL_DELEGATE_GRANT"]),
        pause_before_send=env.get("LASTSIGNAL_DELEGATE_PAUSE_BEFORE_SEND") == "1",
        mcp_target=env.get("LASTSIGNAL_DELEGATE_MCP_TARGET") or None,
        mcp_read_timeout=float(env.get("LASTSIGNAL_DELEGATE_MCP_READ_TIMEOUT", "3")),
    )

    @asynccontextmanager
    async def lifespan(_app):
        try:
            yield
        finally:
            await delegate.close()
            if delegate.termination_accepted:
                transition_execution(delegate.db, delegate.sandbox_id, "cancelled")
                with closing(connect(delegate.db)) as conn, conn:
                    record(conn, delegate.sandbox_id, "sandbox_termination_accepted")

    app = delegate.app(f"http://127.0.0.1:{port}/a2a", lifespan=lifespan)
    uvicorn.run(app, host="127.0.0.1", port=port, log_level="warning")


if __name__ == "__main__":
    main()
