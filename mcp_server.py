"""Actual MCP server. The start tool returns before downstream work finishes."""
from contextlib import asynccontextmanager
import os

import uvicorn
from mcp.server.fastmcp import FastMCP
from starlette.applications import Starlette
from starlette.routing import Mount, Route

from a2a_fixture import A2AFixture
from ledger import cancel_release_job, create_job, get_state, init_db

DB = os.environ["LASTSIGNAL_DB"]
PORT = int(os.environ.get("LASTSIGNAL_PORT", "8765"))

mcp = FastMCP("mock-release-service", host="127.0.0.1", port=PORT)


@mcp.tool()
def start_release(execution_id: str, parent_execution_id: str | None = None) -> dict[str, str]:
    """Enqueue a simulated release, optionally as a child of an existing execution."""
    create_job(DB, execution_id, parent_id=parent_execution_id)
    return {"execution_id": execution_id, "state": "queued"}


@mcp.tool()
def get_release_status(execution_id: str) -> dict[str, str]:
    """Check the mock release job."""
    return {"execution_id": execution_id, "state": get_state(DB, execution_id) or "unknown"}


@mcp.tool()
def cancel_release(execution_id: str) -> dict[str, str]:
    """Request cancellation of the simulated release job by execution ID."""
    return {"execution_id": execution_id, "state": cancel_release_job(DB, execution_id)}


def run_with_a2a(execution_id: str) -> None:
    fixture = A2AFixture(execution_id)
    mcp_app = mcp.streamable_http_app()

    @asynccontextmanager
    async def lifespan(_app):
        async with mcp.session_manager.run(), fixture.lifespan():
            yield

    app = Starlette(
        routes=[Route("/a2a", fixture.handle, methods=["POST"]), Mount("/", app=mcp_app)],
        lifespan=lifespan,
    )
    uvicorn.run(app, host="127.0.0.1", port=PORT)


if __name__ == "__main__":
    init_db(DB)
    a2a_task_id = os.environ.get("LASTSIGNAL_A2A_EXECUTION")
    if a2a_task_id:
        run_with_a2a(a2a_task_id)
    else:
        mcp.run(transport="streamable-http")
