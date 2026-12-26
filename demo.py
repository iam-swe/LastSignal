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
    AuthorizedExecution, Execution, ExecutionGrant, create_authorized_execution, create_execution,
    descendants, effect_seq, get_execution, get_state, init_db, mark_controller_cancelled,
    observations, release_test_gate, request_cancellation, transition_execution,
)

ROOT = Path(__file__).resolve().parent


@dataclass(frozen=True)
class Lineage:
    root_id: str
    release_agent_id: str
    test_agent_id: str
    sandbox_id: str


@dataclass(frozen=True)
class AuthorityComparison:
    other_release_id: str
    queued_control_release_id: str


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


def release_arguments(
    execution_id: str, parent_id: str | None, grant: ExecutionGrant | None
) -> dict[str, str | int]:
    arguments: dict[str, str | int] = {"execution_id": execution_id}
    if parent_id is not None:
        arguments["parent_execution_id"] = parent_id
    if grant is not None:
        arguments.update(grant_token=grant.token, grant_epoch=grant.epoch)
    return arguments


async def tool_output(session: ClientSession, name: str, arguments: dict) -> dict:
    result = await session.call_tool(name, arguments)
    if result.isError or result.structuredContent is None:
        raise RuntimeError(f"MCP {name} failed: {result.content}")
    return result.structuredContent


async def agent_controller(
    url: str, execution_id: str, submitted: asyncio.Event, parent_id: str | None = None,
    grant: ExecutionGrant | None = None,
) -> None:
    async with mcp_session(url) as session:
        await tool_output(session, "start_release", release_arguments(execution_id, parent_id, grant))
        print("MCP tool returned; remote job accepted", flush=True)
        submitted.set()
        await asyncio.Future()


async def wait_for_submission(controller: asyncio.Task, submitted: asyncio.Event) -> None:
    waiter = asyncio.create_task(submitted.wait())
    try:
        done, _ = await asyncio.wait({waiter, controller}, timeout=10, return_when=asyncio.FIRST_COMPLETED)
        if controller in done:
            await controller
            raise RuntimeError("Controller exited before submission")
        if waiter not in done:
            raise TimeoutError("Timed out waiting for MCP submission")
    finally:
        waiter.cancel()
        await asyncio.gather(waiter, return_exceptions=True)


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
    db: str, base_url: str, root_id: str, sandbox_id: str, sandbox_task: asyncio.Task, *,
    deliver_to_release: bool = True,
) -> list[dict[str, str]]:
    async def stop_sandbox(execution: Execution) -> str:
        if execution.execution_id != sandbox_id:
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

        adapters = {
            "sandbox": stop_sandbox,
            "test_agent": stop_test_agent,
        }
        if deliver_to_release:
            adapters["mcp_release"] = stop_release
        return await cancel_tree(db, root_id, adapters)


async def queue_authority_comparison(
    db: str, url: str, protected: AuthorizedExecution
) -> AuthorityComparison:
    other = create_authorized_execution(db)
    comparison = AuthorityComparison(
        other_release_id=f"release-{uuid.uuid4().hex}",
        queued_control_release_id=f"release-{uuid.uuid4().hex}",
    )
    async with mcp_session(url) as session:
        await tool_output(session, "start_release", release_arguments(
            comparison.other_release_id, other.execution.execution_id, other.grant
        ))
        await tool_output(session, "start_release", release_arguments(
            comparison.queued_control_release_id, protected.execution.execution_id, protected.grant
        ))
    return comparison


async def demonstrate_revocation(
    db: str, url: str, execution_id: str, protected: AuthorizedExecution,
    comparison: AuthorityComparison, worker: subprocess.Popen,
) -> dict:
    root_id = protected.execution.execution_id
    late_id = f"release-{uuid.uuid4().hex}"
    async with mcp_session(url) as session:
        revoked = await tool_output(session, "revoke_execution", {
            "root_execution_id": root_id, "control_token": protected.control_token,
        })
        assert revoked["root_id"] == root_id and revoked["epoch"] == protected.grant.epoch + 1
        stale = await session.call_tool("start_release", release_arguments(late_id, root_id, protected.grant))
        assert stale.isError and get_execution(db, late_id) is None
        unscoped = await session.call_tool("start_release", {"execution_id": late_id})
        assert unscoped.isError and get_execution(db, late_id) is None
        wrong_control = await session.call_tool("cancel_release", {
            "execution_id": execution_id, "control_token": protected.grant.token,
        })
        assert wrong_control.isError

        active = request_cancellation(db, root_id)
        assert {entry.execution_id for entry in active} == {
            execution_id, comparison.queued_control_release_id,
        }
        status = await tool_output(session, "get_release_status", {
            "execution_id": execution_id, "control_token": protected.control_token,
        })
        control_cancel = await tool_output(session, "cancel_release", {
            "execution_id": comparison.queued_control_release_id, "control_token": protected.control_token,
        })
        assert status["state"] == "running" and control_cancel["state"] == "cancelled"

    release_test_gate(db, execution_id)
    release_test_gate(db, comparison.other_release_id)
    await eventually(lambda: worker.poll() is not None)

    events = observations(db, execution_id)
    sequence = {event["kind"]: event["seq"] for event in events}
    other_commit = effect_seq(db, comparison.other_release_id)
    assert worker.returncode == 0 and get_state(db, execution_id) == "authority_denied"
    assert effect_seq(db, execution_id) is None
    assert "release_cancel_delivered" not in sequence and "cancellation_acknowledged" not in sequence
    assert (sequence["controller_cancelled"] < revoked["revoked_seq"]
            < sequence["test_gate_released"] < sequence["effect_denied"])
    assert other_commit is not None and other_commit > sequence["effect_denied"]
    assert get_state(db, comparison.other_release_id) == "committed"
    return {
        "authority_revocation": {**revoked, "retired_epoch": protected.grant.epoch},
        "stale_submission_rejected": True,
        "release_job_final_state": "authority_denied",
        "controller_cancelled": True,
        "effect_committed_after_stop": False,
        "control_after_revocation": {"running_release_status": status, "queued_cancel": control_cancel},
        "unrelated_release": {"execution_id": comparison.other_release_id, "commit_seq": other_commit},
        "events": events,
    }


async def main(
    show_lineage: bool = False, propagate_cancel: bool = False, revoke_execution: bool = False
) -> None:
    with tempfile.TemporaryDirectory(prefix="lastsignal-") as tmp:
        db = str(Path(tmp) / "oracle.sqlite")
        init_db(db)
        port = free_port()
        base_url = f"http://127.0.0.1:{port}"
        env = {**os.environ, "LASTSIGNAL_DB": db, "LASTSIGNAL_PORT": str(port)}
        env.pop("LASTSIGNAL_REQUIRE_AUTHORITY", None)
        env.pop("LASTSIGNAL_A2A_EXECUTION", None)
        execution_id = f"release-{uuid.uuid4().hex}"
        lineage = None
        if show_lineage or propagate_cancel:
            lineage = start_lineage(db, keep_test_running=propagate_cancel)
        if propagate_cancel and lineage is not None:
            env["LASTSIGNAL_A2A_EXECUTION"] = lineage.test_agent_id
        protected = None
        worker_args = [sys.executable, str(ROOT / "worker.py")]
        if revoke_execution:
            protected = create_authorized_execution(db)
            transition_execution(db, protected.execution.execution_id, "running")
            env["LASTSIGNAL_REQUIRE_AUTHORITY"] = "1"
            worker_args.extend(["--jobs", "2"])
        url = f"{base_url}/mcp"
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
                worker = subprocess.Popen(worker_args, env=env)
                submitted = asyncio.Event()
                parent_id = lineage.release_agent_id if lineage is not None else None
                if protected is not None:
                    parent_id = protected.execution.execution_id
                controller = asyncio.create_task(
                    agent_controller(url, execution_id, submitted, parent_id, protected.grant if protected else None)
                )
                await wait_for_submission(controller, submitted)
                if lineage is not None:
                    transition_execution(db, lineage.release_agent_id, "succeeded")
                await eventually(lambda: get_state(db, execution_id) == "running")
                print("Independent worker claimed job", flush=True)
                comparison = await queue_authority_comparison(db, url, protected) if protected else None

                controller.cancel()
                try:
                    await controller
                except asyncio.CancelledError:
                    pass
                else:
                    raise AssertionError("Controller was expected to be cancelled")

                report: dict[str, object] = {"execution_id": execution_id}
                mark_controller_cancelled(db, execution_id)
                stopped_root = lineage.root_id if lineage else parent_id
                if stopped_root is not None:
                    transition_execution(db, stopped_root, "cancelled")
                    job_at_stop = get_execution(db, execution_id)
                    assert job_at_stop is not None and job_at_stop.state == "running"
                    report["release_job_state_at_stop"] = job_at_stop.state
                print("Local controller CANCELLED", flush=True)

                if protected is not None and comparison is not None:
                    report.update(await demonstrate_revocation(db, url, execution_id, protected, comparison, worker))
                    print(json.dumps(report, indent=2))
                    print("PASS: revoked release blocked and unrelated release committed")
                    return

                if propagate_cancel:
                    assert lineage is not None and sandbox_task is not None
                    deliveries = await propagate_stop(
                        db, base_url, lineage.root_id, lineage.sandbox_id, sandbox_task
                    )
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


def cli() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--lineage", action="store_true", help="Track and show the execution tree")
    mode.add_argument("--cancel-tree", action="store_true", help="Propagate cancellation to active work")
    mode.add_argument("--revoke-authority", action="store_true", help="Enforce revocation at the release effect")
    args = parser.parse_args()
    asyncio.run(main(
        show_lineage=args.lineage, propagate_cancel=args.cancel_tree, revoke_execution=args.revoke_authority
    ))


if __name__ == "__main__":
    cli()
