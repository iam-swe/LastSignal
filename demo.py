"""Run real MCP over loopback HTTP, then cancel a scripted local controller."""
from __future__ import annotations

import asyncio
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

from ledger import (
    effect_seq, get_state, init_db, mark_controller_cancelled,
    observations, release_test_gate,
)

ROOT = Path(__file__).resolve().parent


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


async def agent_controller(url: str, execution_id: str, submitted: asyncio.Event) -> None:
    async with httpx.AsyncClient(trust_env=False) as http_client:
        async with streamable_http_client(url, http_client=http_client) as (read, write, _):
            async with ClientSession(read, write) as session:
                await session.initialize()
                result = await session.call_tool("start_release", {"execution_id": execution_id})
                if result.isError:
                    raise RuntimeError(f"MCP tool failed: {result.content}")
                print("MCP tool returned; remote job accepted", flush=True)
                submitted.set()
                # The controller waits for completion. It will be cancelled here.
                await asyncio.Future()


def stop_process(process: subprocess.Popen) -> None:
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=3)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


async def main() -> None:
    with tempfile.TemporaryDirectory(prefix="lastsignal-") as tmp:
        db = str(Path(tmp) / "oracle.sqlite")
        init_db(db)
        port = free_port()
        env = {**os.environ, "LASTSIGNAL_DB": db, "LASTSIGNAL_PORT": str(port)}
        execution_id = f"release-{uuid.uuid4().hex[:8]}"
        with (Path(tmp) / "server.log").open("w+") as logs:
            server = subprocess.Popen([sys.executable, str(ROOT / "mcp_server.py")],
                                      env=env, stdout=logs, stderr=logs)
            worker = None
            controller = None
            try:
                await eventually(lambda: port_open(port))
                worker = subprocess.Popen([sys.executable, str(ROOT / "worker.py")], env=env)
                submitted = asyncio.Event()
                controller = asyncio.create_task(
                    agent_controller(f"http://127.0.0.1:{port}/mcp", execution_id, submitted)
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
                await eventually(lambda: get_state(db, execution_id) == "running")
                print("Independent worker claimed job", flush=True)

                controller.cancel()
                try:
                    await controller
                except asyncio.CancelledError:
                    pass
                else:
                    raise AssertionError("Controller was expected to be cancelled")

                mark_controller_cancelled(db, execution_id)
                print("Local controller CANCELLED", flush=True)

                # Test harness releases the already-claimed worker after Stop.
                release_test_gate(db, execution_id)
                await eventually(lambda: effect_seq(db, execution_id) is not None)
                events = observations(db, execution_id)
                stop_seq = next(row["seq"] for row in events if row["kind"] == "controller_cancelled")
                commit_seq = effect_seq(db, execution_id)
                assert commit_seq is not None and commit_seq > stop_seq
                assert get_state(db, execution_id) == "committed"

                print(json.dumps({"execution_id": execution_id, "events": events,
                                  "controller_cancelled": True,
                                  "effect_committed_after_stop": True}, indent=2))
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
                if worker:
                    stop_process(worker)
                stop_process(server)


if __name__ == "__main__":
    asyncio.run(main())
