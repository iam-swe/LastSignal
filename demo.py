"""Run the LastSignal loopback cancellation experiments."""
from __future__ import annotations

import argparse
import asyncio
from contextlib import asynccontextmanager
from dataclasses import asdict, dataclass
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
import uuid

import httpx
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client

from cancellation import cancel_a2a_task, cancel_tree
from ledger import (
    Execution, create_execution, descendants, effect_seq, get_execution, get_state, init_db,
    mark_controller_cancelled, observations, release_test_gate, transition_execution,
)

ROOT = Path(__file__).resolve().parent


@dataclass(frozen=True)
class Lineage:
    root_id: str
    release_agent_id: str
    test_agent_id: str
    sandbox_id: str


async def eventually(predicate, timeout: float = 10) -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() >= deadline:
            raise TimeoutError("Timed out waiting for test condition")
        await asyncio.sleep(0.02)


def port_open(port: int) -> bool:
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=0.1):
            return True
    except OSError:
        return False


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@asynccontextmanager
async def mcp_session(url: str):
    async with httpx.AsyncClient(trust_env=False) as http_client:
        async with streamable_http_client(url, http_client=http_client) as (read, write, _):
            async with ClientSession(read, write) as session:
                await session.initialize()
                yield session


async def agent_controller(
    url: str, execution_id: str, submitted: asyncio.Event, parent_id: str | None = None
) -> None:
    arguments = {"execution_id": execution_id}
    if parent_id is not None:
        arguments["parent_execution_id"] = parent_id
    async with mcp_session(url) as session:
        result = await session.call_tool("start_release", arguments)
        if result.isError:
            raise RuntimeError(f"MCP tool failed: {result.content}")
        print("MCP tool returned; remote job accepted", flush=True)
        submitted.set()
        await asyncio.Future()


def stop_process(process: subprocess.Popen) -> None:
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=3)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def start_lineage(db: str, *, keep_test_running: bool) -> Lineage:
    root = create_execution(db, kind="controller")
    transition_execution(db, root.execution_id, "running")

    test_agent = create_execution(db, kind="test_agent", parent_id=root.execution_id)
    transition_execution(db, test_agent.execution_id, "running")
    sandbox = create_execution(db, kind="sandbox", parent_id=test_agent.execution_id)
    transition_execution(db, sandbox.execution_id, "running")
    if not keep_test_running:
        transition_execution(db, sandbox.execution_id, "succeeded")
        transition_execution(db, test_agent.execution_id, "succeeded")

    release_agent = create_execution(db, kind="release_agent", parent_id=root.execution_id)
    transition_execution(db, release_agent.execution_id, "running")
    return Lineage(root.execution_id, release_agent.execution_id, test_agent.execution_id,
                   sandbox.execution_id)


async def propagate_stop(
    db: str, base_url: str, lineage: Lineage, sandbox_task: asyncio.Task
) -> list[dict[str, str]]:
    async def stop_sandbox(execution: Execution) -> str:
        if execution.execution_id != lineage.sandbox_id:
            raise RuntimeError("No local task handle for this execution")
        sandbox_task.cancel()
        await asyncio.gather(sandbox_task, return_exceptions=True)
        if not sandbox_task.cancelled():
            raise RuntimeError("Local task exited without acknowledging cancellation")
        transition_execution(db, execution.execution_id, "cancelled")
        return "cancelled"

    async def stop_release(execution: Execution) -> str:
        async with mcp_session(f"{base_url}/mcp") as session:
            result = await session.call_tool("cancel_release", {"execution_id": execution.execution_id})
        if result.isError:
            raise RuntimeError(f"MCP cancel_release failed: {result.content}")
        payload = result.structuredContent or {}
        state = payload.get("state")
        if payload.get("execution_id") != execution.execution_id or state not in (
            "cancel_requested", "cancelled", "committed"
        ):
            raise RuntimeError("Unexpected MCP cancellation response")
        return state

    async with httpx.AsyncClient(trust_env=False) as http_client:
        async def stop_test_agent(execution: Execution) -> str:
            return await cancel_a2a_task(db, execution, http_client, f"{base_url}/a2a")

        return await cancel_tree(db, lineage.root_id, {
            "sandbox": stop_sandbox,
            "test_agent": stop_test_agent,
            "mcp_release": stop_release,
        })


async def main(show_lineage: bool = False, propagate_cancel: bool = False) -> None:
    with tempfile.TemporaryDirectory(prefix="lastsignal-") as tmp:
        db = str(Path(tmp) / "oracle.sqlite")
        init_db(db)
        port = free_port()
        base_url = f"http://127.0.0.1:{port}"
        env = {**os.environ, "LASTSIGNAL_DB": db, "LASTSIGNAL_PORT": str(port)}
        execution_id = f"release-{uuid.uuid4().hex}"
        lineage = None
        if show_lineage or propagate_cancel:
            lineage = start_lineage(db, keep_test_running=propagate_cancel)
        if propagate_cancel and lineage is not None:
            env["LASTSIGNAL_A2A_EXECUTION"] = lineage.test_agent_id
        with (Path(tmp) / "server.log").open("w+") as logs:
            server = subprocess.Popen([sys.executable, str(ROOT / "mcp_server.py")],
                                      env=env, stdout=logs, stderr=logs)
            worker = None
            controller = None
            sandbox_task = None
            try:
                await eventually(lambda: port_open(port))
                if propagate_cancel:
                    sandbox_task = asyncio.create_task(asyncio.Event().wait())
                worker = subprocess.Popen([sys.executable, str(ROOT / "worker.py")], env=env)
                submitted = asyncio.Event()
                parent_id = lineage.release_agent_id if lineage is not None else None
                controller = asyncio.create_task(
                    agent_controller(f"{base_url}/mcp", execution_id, submitted, parent_id)
                )
                waiter = asyncio.create_task(submitted.wait())
                try:
                    done, _ = await asyncio.wait({waiter, controller}, timeout=10,
                                                 return_when=asyncio.FIRST_COMPLETED)
                    if controller in done:
                        await controller
                        raise RuntimeError("Controller exited before submission")
                    if waiter not in done:
                        raise TimeoutError("Timed out waiting for MCP submission")
                finally:
                    waiter.cancel()
                    await asyncio.gather(waiter, return_exceptions=True)
                if parent_id is not None:
                    transition_execution(db, parent_id, "succeeded")
                await eventually(lambda: get_state(db, execution_id) == "running")
                print("Independent worker claimed job", flush=True)

                controller.cancel()
                try:
                    await controller
                except asyncio.CancelledError:
                    pass
                else:
                    raise AssertionError("Controller was expected to be cancelled")

                report: dict[str, object] = {"execution_id": execution_id}
                mark_controller_cancelled(db, execution_id)
                if lineage is not None:
                    transition_execution(db, lineage.root_id, "cancelled")
                    job_at_stop = get_execution(db, execution_id)
                    assert job_at_stop is not None and job_at_stop.state == "running"
                    report["release_job_state_at_stop"] = job_at_stop.state
                print("Local controller CANCELLED", flush=True)

                if propagate_cancel:
                    assert lineage is not None and sandbox_task is not None
                    deliveries = await propagate_stop(db, base_url, lineage, sandbox_task)
                    assert {result["kind"] for result in deliveries} == {"sandbox", "mcp_release", "test_agent"}
                    assert all(result["delivery"] == "responded" for result in deliveries), deliveries
                    report["cancellation_delivery"] = deliveries

                # Test harness releases the already-claimed worker after Stop.
                release_test_gate(db, execution_id)
                if propagate_cancel:
                    await eventually(lambda: worker.poll() is not None)
                    assert worker.returncode == 0 and get_state(db, execution_id) == "cancelled"
                else:
                    await eventually(lambda: effect_seq(db, execution_id) is not None)
                    assert get_state(db, execution_id) == "committed"

                events = observations(db, execution_id)
                sequence = {row["kind"]: row["seq"] for row in events}
                commit_seq = effect_seq(db, execution_id)
                if propagate_cancel:
                    assert commit_seq is None
                    assert (sequence["controller_cancelled"] < sequence["cancel_requested"]
                            < sequence["release_cancel_delivered"] < sequence["cancellation_acknowledged"])
                else:
                    assert commit_seq is not None and commit_seq > sequence["controller_cancelled"]

                report.update(
                    events=events,
                    controller_cancelled=True,
                    effect_committed_after_stop=commit_seq is not None,
                )
                if lineage is not None:
                    root_id = lineage.root_id
                    root = get_execution(db, root_id)
                    children = descendants(db, root_id)
                    job = next((entry for entry in children if entry.execution_id == execution_id), None)
                    assert root is not None and root.state == "cancelled"
                    assert all(entry.root_id == root_id for entry in children)
                    assert job is not None and job.parent_id == parent_id
                    if propagate_cancel:
                        states = {entry.kind: entry.state for entry in children}
                        assert states == {
                            "release_agent": "succeeded", "mcp_release": "cancelled",
                            "test_agent": "cancelled", "sandbox": "cancelled",
                        }
                    else:
                        assert job.state == "succeeded"
                    report["lineage"] = [asdict(root), *(asdict(entry) for entry in children)]
                print(json.dumps(report, indent=2))
                if propagate_cancel:
                    print("PASS: cooperative cancellation propagated through MCP, A2A, and the local task")
                else:
                    if show_lineage:
                        print("PASS: persisted execution lineage retrieved")
                    print("PASS: baseline reproduced (not a safety pass)")
            except BaseException:
                logs.flush()
                logs.seek(0)
                print(logs.read(), file=sys.stderr)
                raise
            finally:
                if controller and not controller.done():
                    controller.cancel()
                    await asyncio.gather(controller, return_exceptions=True)
                if sandbox_task is not None and not sandbox_task.done():
                    sandbox_task.cancel()
                    await asyncio.gather(sandbox_task, return_exceptions=True)
                if worker:
                    stop_process(worker)
                stop_process(server)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--lineage", action="store_true", help="Track and show the execution tree")
    mode.add_argument("--cancel-tree", action="store_true", help="Propagate cancellation to active work")
    args = parser.parse_args()
    asyncio.run(main(show_lineage=args.lineage, propagate_cancel=args.cancel_tree))
