"""Exercise a Stop Receipt against local tasks, A2A status, and release effects."""

import argparse
import asyncio
from dataclasses import asdict
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from uuid import uuid4

import httpx

from demo import (
    ROOT, agent_controller, eventually, free_port, mcp_session, port_open, propagate_stop,
    release_arguments, stop_process, tool_output, wait_for_submission,
)
from ledger import (
    Execution, create_authorized_execution, create_execution, effect_seq, get_state, init_db,
    mark_controller_cancelled, release_test_gate, request_cancellation, transition_execution,
)
from verification import observe_a2a_task, observe_local_task, verify_stop


async def main() -> None:
    with TemporaryDirectory(prefix="lastsignal-verification-") as tmp:
        db = str(Path(tmp) / "oracle.sqlite")
        init_db(db)
        authority = create_authorized_execution(db)
        root_id = authority.execution.execution_id
        agent = create_execution(db, kind="test_agent", parent_id=root_id, grant=authority.grant)
        sandbox = create_execution(db, kind="sandbox", parent_id=agent.execution_id, grant=authority.grant)
        for execution_id in (root_id, agent.execution_id, sandbox.execution_id):
            transition_execution(db, execution_id, "running")

        before_stop_id = f"release-{uuid4().hex}"
        in_flight_id = f"release-{uuid4().hex}"
        port = free_port()
        base_url = f"http://127.0.0.1:{port}"
        url = f"{base_url}/mcp"
        env = {
            **os.environ, "LASTSIGNAL_DB": db, "LASTSIGNAL_PORT": str(port),
            "LASTSIGNAL_REQUIRE_AUTHORITY": "1", "LASTSIGNAL_A2A_EXECUTION": agent.execution_id,
        }

        with (Path(tmp) / "server.log").open("w+") as logs:
            server = subprocess.Popen([sys.executable, str(ROOT / "mcp_server.py")],
                                      env=env, stdout=logs, stderr=logs)
            worker = None
            local_tasks: dict[str, asyncio.Task] = {}
            try:
                await eventually(lambda: port_open(port))
                local_tasks[sandbox.execution_id] = asyncio.create_task(asyncio.Event().wait())
                worker = subprocess.Popen([sys.executable, str(ROOT / "worker.py"), "--jobs", "2"], env=env)
                async with mcp_session(url) as session:
                    await tool_output(session, "start_release", release_arguments(
                        before_stop_id, root_id, authority.grant
                    ))
                release_test_gate(db, before_stop_id)
                await eventually(lambda: effect_seq(db, before_stop_id) is not None)

                submitted = asyncio.Event()
                controller = asyncio.create_task(
                    agent_controller(url, in_flight_id, submitted, root_id, authority.grant)
                )
                local_tasks[root_id] = controller
                await wait_for_submission(controller, submitted)
                await eventually(lambda: get_state(db, in_flight_id) == "running")
                controller.cancel()
                await asyncio.gather(controller, return_exceptions=True)
                assert controller.cancelled()
                mark_controller_cancelled(db, in_flight_id)
                transition_execution(db, root_id, "cancelled")

                async with mcp_session(url) as session:
                    await tool_output(session, "revoke_execution", {
                        "root_execution_id": root_id, "control_token": authority.control_token,
                    })
                request_cancellation(db, root_id)

                async with httpx.AsyncClient(trust_env=False) as client:
                    async def local_probe(execution: Execution):
                        return observe_local_task(local_tasks.get(execution.execution_id))

                    async def a2a_probe(execution: Execution):
                        return await observe_a2a_task(client, f"{base_url}/a2a", execution.execution_id)

                    probes = {"controller": local_probe, "sandbox": local_probe, "test_agent": a2a_probe}
                    compute_only = (root_id, agent.execution_id, sandbox.execution_id)
                    pending = await verify_stop(db, root_id, probes, compute_only_ids=compute_only)
                    assert pending.verdict == "partially_cancelled"

                    await propagate_stop(
                        db, base_url, root_id, sandbox.execution_id, local_tasks[sandbox.execution_id],
                        deliver_to_release=False,
                    )
                    release_test_gate(db, in_flight_id)
                    await eventually(lambda: worker.poll() is not None)
                    assert worker.returncode == 0
                    receipt = await verify_stop(db, root_id, probes, compute_only_ids=compute_only)
                    operations = {operation.execution_id: operation for operation in receipt.operations}
                    assert receipt.verdict == "verified", receipt
                    assert operations[before_stop_id].effect.state == "committed_before_stop"
                    assert operations[in_flight_id].effect.state == "prevented"
                    assert operations[agent.execution_id].runtime.state == "stopped"

                    stop_process(server)
                    unavailable = await verify_stop(db, root_id, probes, compute_only_ids=compute_only)
                    remote = next(entry for entry in unavailable.operations if entry.execution_id == agent.execution_id)
                    assert unavailable.verdict == "indeterminate" and remote.runtime.state == "unknown"

                print(json.dumps({
                    "before_settlement": {"verdict": pending.verdict, "quiescence": pending.quiescence},
                    "stop_receipt": asdict(receipt),
                    "after_a2a_status_unavailable": {
                        "verdict": unavailable.verdict, "quiescence": unavailable.quiescence,
                        "runtime": asdict(remote.runtime),
                    },
                }, indent=2))
                print("PASS: Stop Receipt distinguished verified, active, and unavailable evidence")
            except BaseException:
                logs.flush()
                logs.seek(0)
                print(logs.read(), file=sys.stderr)
                raise
            finally:
                for task in local_tasks.values():
                    if not task.done():
                        task.cancel()
                await asyncio.gather(*local_tasks.values(), return_exceptions=True)
                if worker is not None:
                    stop_process(worker)
                stop_process(server)


def cli() -> None:
    argparse.ArgumentParser(description=__doc__).parse_args()
    asyncio.run(main())


if __name__ == "__main__":
    cli()
