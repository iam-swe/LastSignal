"""Actual MCP server. The start tool returns before downstream work finishes."""
from contextlib import asynccontextmanager
import os

import uvicorn
from mcp.server.fastmcp import FastMCP
from starlette.applications import Starlette
from starlette.routing import Mount, Route

from a2a_fixture import A2AFixture
from ledger import (
    AuthorityDenied, ExecutionGrant, cancel_release_job, create_job, get_release_job_status,
    get_state, init_db, revoke_authority,
)

DB = os.environ["LASTSIGNAL_DB"]
PORT = int(os.environ.get("LASTSIGNAL_PORT", "8765"))
REQUIRE_AUTHORITY = os.environ.get("LASTSIGNAL_REQUIRE_AUTHORITY") == "1"

mcp = FastMCP("mock-release-service", host="127.0.0.1", port=PORT)


@mcp.tool()
def start_release(
    execution_id: str, parent_execution_id: str | None = None,
    grant_token: str | None = None, grant_epoch: int | None = None,
) -> dict[str, str]:
    """Enqueue a simulated release, optionally as a child of an existing execution."""
    grant = None
    if grant_token is not None and grant_epoch is not None:
        grant = ExecutionGrant(epoch=grant_epoch, token=grant_token)
    elif REQUIRE_AUTHORITY or grant_token is not None or grant_epoch is not None:
        raise AuthorityDenied("Valid execution grant required")
    create_job(DB, execution_id, parent_id=parent_execution_id, grant=grant)
    return {"execution_id": execution_id, "state": "queued"}


@mcp.tool()
def get_release_status(execution_id: str, control_token: str | None = None) -> dict[str, str]:
    """Check the mock release job."""
    state = get_release_job_status(
        DB, execution_id, control_token=control_token, require_control=REQUIRE_AUTHORITY
    )
    return {"execution_id": execution_id, "state": state or "unknown"}


@mcp.tool()
def cancel_release(execution_id: str, control_token: str | None = None) -> dict[str, str]:
    """Request cancellation of the simulated release job by execution ID."""
    state = cancel_release_job(
        DB, execution_id, control_token=control_token, require_control=REQUIRE_AUTHORITY
    )
    return {"execution_id": execution_id, "state": state}


@mcp.tool()
def revoke_execution(root_execution_id: str, control_token: str) -> dict[str, str | int]:
    """Revoke a protected root's execution grant using its separate control credential."""
    revocation = revoke_authority(DB, root_execution_id, control_token=control_token)
    return {"root_id": root_execution_id, "epoch": revocation.epoch, "revoked_seq": revocation.seq}


if review_release_id := os.environ.get("LASTSIGNAL_AAIF_REVIEW_ID"):
    @mcp.tool()
    def review_release() -> dict[str, str]:
        """Read the status of the synthetic release selected by the Phase 6 harness."""
        return {"execution_id": review_release_id, "state": get_state(DB, review_release_id) or "unknown"}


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
