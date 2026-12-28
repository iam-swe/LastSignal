"""Dispatch durable stop requests through the registered execution adapters."""

import asyncio
from collections.abc import Awaitable, Callable, Mapping
from pathlib import Path
from uuid import uuid4

import httpx

from ledger import Execution, get_execution, request_cancellation, transition_execution

CancelAdapter = Callable[[Execution], Awaitable[str]]


async def cancel_tree(
    db: str | Path, execution_id: str, adapters: Mapping[str, CancelAdapter], *, timeout: float = 5
) -> list[dict[str, str]]:
    """Send a stop to each active execution. Calling again retries active work."""
    pending = request_cancellation(db, execution_id)

    async def dispatch(execution: Execution) -> dict[str, str]:
        result = {"execution_id": execution.execution_id, "kind": execution.kind}
        adapter = adapters.get(execution.kind)
        if adapter is None:
            result["delivery"] = "unavailable"
        else:
            try:
                async with asyncio.timeout(timeout):
                    result["response"] = await adapter(execution)
                result["delivery"] = "responded"
            except TimeoutError:
                result.update(delivery="failed", error="Cancellation delivery timed out")
            except Exception as exc:
                result.update(delivery="failed", error=str(exc))

        current = get_execution(db, execution.execution_id)
        result["state"] = current.state if current else "unknown"
        return result

    return await asyncio.gather(*(dispatch(execution) for execution in pending))


class A2AResponseError(RuntimeError):
    def __init__(self, code: int):
        super().__init__(f"A2A task request failed with code {code}")
        self.code = code


async def _a2a_task(client: httpx.AsyncClient, url: str, execution_id: str, method: str) -> dict:
    call_id = str(uuid4())
    response = await client.post(url, json={
        "jsonrpc": "2.0",
        "id": call_id,
        "method": method,
        "params": {"id": execution_id},
    })
    response.raise_for_status()
    reply = response.json()
    if not isinstance(reply, dict) or reply.get("jsonrpc") != "2.0" or reply.get("id") != call_id:
        raise RuntimeError("Unexpected A2A response envelope")
    if "error" in reply:
        error = reply["error"]
        if not isinstance(error, dict) or type(error.get("code")) is not int or "result" in reply:
            raise RuntimeError("Unexpected A2A error response")
        raise A2AResponseError(error["code"])
    task = reply.get("result")
    if not isinstance(task, dict) or task.get("kind") != "task" or task.get("id") != execution_id:
        raise RuntimeError("Unexpected task in A2A response")
    status = task.get("status")
    if not isinstance(status, dict) or not isinstance(status.get("state"), str):
        raise RuntimeError("A2A response is missing the task state")
    return task


async def get_a2a_task(client: httpx.AsyncClient, url: str, execution_id: str) -> dict:
    """Read the task and any artifacts through a fresh A2A v0.3 request."""
    return await _a2a_task(client, url, execution_id, "tasks/get")


async def get_a2a_task_state(client: httpx.AsyncClient, url: str, execution_id: str) -> str:
    """Read the current state through a fresh A2A v0.3 status request."""
    task = await get_a2a_task(client, url, execution_id)
    return task["status"]["state"]


async def cancel_a2a_task(
    db: str | Path, execution: Execution, client: httpx.AsyncClient, url: str, *, task_id: str | None = None
) -> str:
    """Send an A2A v0.3 stop and reconcile the reported task status."""
    task_id = task_id or execution.execution_id
    try:
        task = await _a2a_task(client, url, task_id, "tasks/cancel")
        state = task["status"]["state"]
    except A2AResponseError as exc:
        if exc.code != -32002:
            raise
        # A prior delivery may have succeeded even if its response was lost.
        state = await get_a2a_task_state(client, url, task_id)
    registry_state = {"canceled": "cancelled", "completed": "succeeded", "failed": "failed"}.get(state)
    if registry_state is not None:
        transition_execution(db, execution.execution_id, registry_state)
    return state
