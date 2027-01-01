"""Hold the original MCP request outside the owner during the crash test."""

import asyncio
import json
from contextlib import closing
from pathlib import Path

import httpx
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import Response
from starlette.routing import Route

from aaif_integration.destination import LostReply
from aaif_integration.native_tasks import TOOL_NAME, read_mcp_result
from ledger import connect, record


class OwnerRestartProxy:
    def __init__(self, client: httpx.AsyncClient, db: Path, operation_id: str, owner_url: str, *, hold_start: bool, monitor_close: bool = False):
        self.client = client
        self.db = db
        self.operation_id = operation_id
        self.owner_url = owner_url
        self.hold_start = hold_start
        self.monitor_close = monitor_close
        self.buffered = asyncio.Event()
        self.release = asyncio.Event()
        self.app = Starlette(routes=[Route("/mcp", self.forward, methods=["GET", "POST", "DELETE"])])

    def record(self, kind: str) -> int:
        with closing(connect(self.db)) as conn, conn:
            return record(conn, self.operation_id, kind)

    async def forward(self, request: Request) -> Response:
        body = await request.body()
        is_start = request.headers.get("Mcp-Method") == "tools/call" and request.headers.get("Mcp-Name") == TOOL_NAME
        if is_start and self.monitor_close:
            async def observe_disconnect():
                if (await request.receive())["type"] == "http.disconnect":
                    self.record("proxy_observed_gateway_disconnect")
            async with asyncio.TaskGroup() as group:
                watcher = group.create_task(observe_disconnect())
                try:
                    return await self.send(request, body, is_start)
                finally:
                    watcher.cancel()
        return await self.send(request, body, is_start)

    async def send(self, request: Request, body: bytes, is_start: bool) -> Response:
        if is_start and self.hold_start:
            self.record("mcp_release_buffered_outside_owner")
            self.buffered.set()
            await self.release.wait()
        if is_start:
            self.record("mcp_release_forwarded_to_owner")
        headers = {
            key: value for key, value in request.headers.items()
            if key not in {"host", "connection", "content-length", "transfer-encoding", "accept-encoding"}
        }
        try:
            response = await self.client.request(request.method, self.owner_url, headers=headers, content=body)
        except (httpx.ReadError, httpx.RemoteProtocolError):
            if not is_start or self.hold_start:
                raise
            self.record("mcp_owner_disconnected_before_creation_reply")
            return LostReply()
        if is_start and self.monitor_close and self.hold_start:
            result = await read_mcp_result(response, json.loads(body)["id"], "tools/call")
            data = result.get("structuredContent", {})
            if result.get("isError") is True and data == {
                "execution_id": self.operation_id, "state": "stopped_before_acceptance", "commit_seq": None,
            }:
                self.record("mcp_release_denied_after_admission_stop")
            elif result.get("resultType") == "task" and result.get("taskId"):
                self.record("proxy_received_creation_after_stream_close")
        return Response(response.content, status_code=response.status_code, headers={
            key: value for key, value in response.headers.items()
            if key not in {"connection", "content-length", "transfer-encoding", "content-encoding"}
        })
