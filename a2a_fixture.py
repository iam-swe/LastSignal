"""Loopback A2A v0.3 fixture serving status and cancellation for one seeded task."""

import asyncio
from contextlib import asynccontextmanager

from starlette.requests import Request
from starlette.responses import JSONResponse


class A2AFixture:
    def __init__(self, execution_id: str):
        self.execution_id = execution_id
        self.task: asyncio.Task | None = None

    @asynccontextmanager
    async def lifespan(self):
        task = asyncio.create_task(asyncio.Event().wait())
        self.task = task
        try:
            yield
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async def handle(self, request: Request) -> JSONResponse:
        reply = {"jsonrpc": "2.0", "id": None}

        def error(code: int, message: str) -> JSONResponse:
            return JSONResponse({**reply, "error": {"code": code, "message": message}})

        try:
            body = await request.json()
        except ValueError:
            return error(-32700, "Parse error")
        if not isinstance(body, dict) or body.get("jsonrpc") != "2.0":
            return error(-32600, "Invalid Request")
        call_id = body.get("id")
        if type(call_id) not in (str, int):
            return error(-32600, "Invalid request ID")
        reply["id"] = call_id

        method = body.get("method")
        if method not in ("tasks/cancel", "tasks/get"):
            return error(-32601, "Method not found")
        params = body.get("params")
        if not isinstance(params, dict) or not isinstance(params.get("id"), str):
            return error(-32602, "Expected a task ID")
        task = self.task
        if params["id"] != self.execution_id or task is None:
            return error(-32001, "Task not found")
        if method == "tasks/cancel":
            if task.done():
                return error(-32002, "Task cannot be canceled")
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

        return JSONResponse({**reply, "result": {
            "kind": "task",
            "id": self.execution_id,
            "contextId": self.execution_id,
            "status": {"state": "canceled" if task.cancelled() else "working"},
        }})
