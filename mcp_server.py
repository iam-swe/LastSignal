"""Actual MCP server. The start tool returns before downstream work finishes."""
import os

from mcp.server.fastmcp import FastMCP

from ledger import create_job, get_state, init_db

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


if __name__ == "__main__":
    init_db(DB)
    mcp.run(transport="streamable-http")
