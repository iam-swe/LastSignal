"""Hold the original MCP request outside the owner during the crash test."""

import asyncio
from contextlib import closing
from pathlib import Path

import httpx
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import Response
from starlette.routing import Route

from aaif_integration.destination import LostReply
from aaif_integration.native_tasks import TOOL_NAME
from ledger import connect, record


class OwnerRestartProxy:
    def __init__(self, client: httpx.AsyncClient, db: Path, operation_id: str, owner_url: str, *, hold_start: bool):
        self.client = client
        self.db = db
        self.operation_id = operation_id
        self.owner_url = owner_url
        self.hold_start = hold_start
        self.buffered = asyncio.Event()
        self.release = asyncio.Event()
        self.app = Starlette(routes=[Route("/mcp", self.forward, methods=["GET", "POST", "DELETE"])])

    def record(self, kind: str) -> int:
        with closing(connect(self.db)) as conn, conn:
            return record(conn, self.operation_id, kind)

    async def forward(self, request: Request) -> Response:
        body = await request.body()
        is_start = request.headers.get("Mcp-Method") == "tools/call" and request.headers.get("Mcp-Name") == TOOL_NAME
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
        return Response(response.content, status_code=response.status_code, headers={
            key: value for key, value in response.headers.items()
            if key not in {"connection", "content-length", "transfer-encoding", "content-encoding"}
        })
