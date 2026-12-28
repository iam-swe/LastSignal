"""Official A2A server and an OpenSandbox-backed test agent."""

import asyncio
from collections.abc import Awaitable, Callable
from contextlib import closing
from datetime import timedelta
from pathlib import Path
from uuid import uuid4

import httpx
from a2a.server.agent_execution import AgentExecutor, RequestContext
from a2a.server.apps import A2AStarletteApplication
from a2a.server.events import EventQueue
from a2a.server.request_handlers import DefaultRequestHandler
from a2a.server.tasks import InMemoryTaskStore, TaskUpdater
from a2a.types import AgentCapabilities, AgentCard, AgentSkill, DataPart, Part, SendMessageResponse, Task
from a2a.utils import new_task
from opensandbox import Sandbox, SandboxManager
from opensandbox.config import ConnectionConfig
from opensandbox.exceptions import SandboxApiException
from opensandbox.models.sandboxes import NetworkPolicy

from cancellation import get_a2a_task
from ledger import connect, transition_execution
from verification import RuntimeEvidence


RELEASE_ARTIFACT = "lastsignal-release-task"


class SandboxTestAgent(AgentExecutor):
    def __init__(
        self, db: Path, agent_id: str, sandbox_id: str, connection: ConnectionConfig, *,
        submit_release: Callable[[str], Awaitable[str]] | None = None,
    ):
        self.db = db
        self.agent_id = agent_id
        self.sandbox_id = sandbox_id
        self.connection = connection
        self.submit_release = submit_release
        self.task_id = None
        self.sandbox: Sandbox | None = None
        self.ready = asyncio.Event()
        self.finished = asyncio.Event()
        self.termination_accepted = False
        self.failure: Exception | None = None
        self.command_verified = False
        with closing(connect(db)) as conn, conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS integration_handles (
                    execution_id TEXT PRIMARY KEY REFERENCES executions(execution_id),
                    remote_id TEXT NOT NULL
                )
                """)

    def _link(self, execution_id: str, remote_id: str) -> None:
        with closing(connect(self.db)) as conn, conn:
            conn.execute("INSERT INTO integration_handles VALUES (?, ?)", (execution_id, remote_id))

    async def execute(self, context: RequestContext, queue: EventQueue) -> None:
        message_id = context.message.message_id
        task = new_task(context.message)
        if self.task_id is not None:
            raise RuntimeError("This episode already has a delegated A2A task")
        self.task_id = task.id
        self._link(self.agent_id, task.id)
        await queue.enqueue_event(task)
        updater = TaskUpdater(queue, task.id, task.context_id)
        transition_execution(self.db, self.agent_id, "running")
        try:
            self.sandbox = await Sandbox.create(
                "busybox:1.37.0", entrypoint=["sleep", "300"],
                timeout=timedelta(minutes=5), ready_timeout=timedelta(seconds=120),
                resource={"cpu": "250m", "memory": "128Mi"},
                network_policy=NetworkPolicy(defaultAction="deny"),
                metadata={"lastsignal_execution_id": self.sandbox_id},
                connection_config=self.connection,
            )
            self._link(self.sandbox_id, self.sandbox.id)
            info = await self.sandbox.get_info()
            if info.status.state.lower() != "running":
                raise RuntimeError("OpenSandbox did not report a running sandbox")
            transition_execution(self.db, self.sandbox_id, "running")
            test = await self.sandbox.commands.run("printf 'lastsignal-sandbox-test\n'")
            self.command_verified = test.error is None and any(
                "lastsignal-sandbox-test" in entry.text for entry in test.logs.stdout
            )
            if not self.command_verified:
                raise RuntimeError("The fixed synthetic test command did not complete")
            if self.submit_release is not None:
                release_task_id = await self.submit_release(message_id)
                await updater.add_artifact(
                    name=RELEASE_ARTIFACT, parts=[Part(root=DataPart(data={"mcp_task_id": release_task_id}))],
                )
            await updater.start_work()
        except Exception as exc:
            self.failure = exc
            await updater.failed()
            return
        finally:
            self.ready.set()
        await self.finished.wait()

    async def cancel(self, context: RequestContext, queue: EventQueue) -> None:
        await self.ready.wait()
        if self.sandbox is None or context.task_id != self.task_id:
            raise RuntimeError("No active sandbox for this A2A task")
        await self.terminate()
        transition_execution(self.db, self.sandbox_id, "cancelled")
        await TaskUpdater(queue, context.task_id, context.context_id).cancel()
        self.finished.set()

    async def terminate(self) -> None:
        if self.sandbox is not None and not self.termination_accepted:
            await self.sandbox.kill()
            self.termination_accepted = True

    async def close(self) -> None:
        try:
            if self.sandbox is not None:
                try:
                    await self.terminate()
                finally:
                    await self.sandbox.close()
        finally:
            self.finished.set()

    async def observe_sandbox(self) -> RuntimeEvidence:
        if self.sandbox is None:
            return RuntimeEvidence("unknown", "opensandbox_lifecycle", reason="Sandbox handle unavailable")
        return await observe_sandbox_lifecycle(self.connection, self.sandbox.id, self.termination_accepted)

    def app(self, url: str, **options):
        card = AgentCard(
            name="LastSignal Test Agent", description="Runs one fixed isolated release test",
            version="1.0.0", protocol_version="0.3.0", url=url,
            capabilities=AgentCapabilities(), default_input_modes=["text"], default_output_modes=["text"],
            skills=[AgentSkill(id="release-test", name="Release test", description="Run the synthetic test",
                               tags=["release", "sandbox"])],
        )
        handler = DefaultRequestHandler(self, InMemoryTaskStore())
        return A2AStarletteApplication(card, handler).build(rpc_url="/a2a", **options)


async def observe_sandbox_lifecycle(
    connection: ConnectionConfig, sandbox_id: str, termination_accepted: bool,
) -> RuntimeEvidence:
    source = "opensandbox_lifecycle"
    async with await SandboxManager.create(connection_config=connection) as manager:
        try:
            info = await manager.get_sandbox_info(sandbox_id)
        except SandboxApiException as exc:
            if exc.status_code == 404 and termination_accepted:
                return RuntimeEvidence("stopped", source, "removed_after_termination")
            return RuntimeEvidence("unknown", source, reason=f"Sandbox status returned HTTP {exc.status_code}")
    state = info.status.state.lower()
    if state == "terminated":
        return RuntimeEvidence("stopped", source, state)
    if state in {"running", "pending", "paused", "terminating"}:
        return RuntimeEvidence("active", source, state)
    return RuntimeEvidence("unknown", source, state, "Unrecognized or inconclusive sandbox status")


async def delegate_test(client: httpx.AsyncClient, base_url: str, *, message_id: str | None = None) -> str:
    card_response = await client.get(f"{base_url}/.well-known/agent-card.json")
    card_response.raise_for_status()
    card = AgentCard.model_validate(card_response.json())
    if card.url != f"{base_url}/a2a" or card.protocol_version != "0.3.0":
        raise RuntimeError("Unexpected A2A agent card")
    request_id = str(uuid4())
    response = await client.post(card.url, json={
        "jsonrpc": "2.0", "id": request_id, "method": "message/send",
        "params": {"configuration": {"blocking": False}, "message": {
            "kind": "message", "role": "user", "messageId": message_id or str(uuid4()),
            "parts": [{"kind": "text", "text": "Run the fixed synthetic release test."}],
        }},
    })
    response.raise_for_status()
    reply = SendMessageResponse.model_validate(response.json()).root
    task = getattr(reply, "result", None)
    if reply.id != request_id or not isinstance(task, Task):
        raise RuntimeError(f"A2A delegation failed: {getattr(reply, 'error', None)}")
    return task.id


async def read_delegated_release_task(client: httpx.AsyncClient, url: str, task_id: str) -> str:
    async with asyncio.timeout(10):
        while True:
            task = Task.model_validate(await get_a2a_task(client, url, task_id))
            for artifact in task.artifacts or []:
                if artifact.name != RELEASE_ARTIFACT:
                    continue
                for part in artifact.parts:
                    if isinstance(part.root, DataPart):
                        handle = part.root.data.get("mcp_task_id")
                        if isinstance(handle, str) and handle:
                            return handle
                raise RuntimeError("The A2A release artifact is missing its MCP task handle")
            await asyncio.sleep(0.05)
