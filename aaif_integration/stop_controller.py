"""Resume native cancellation for a durably accepted LastSignal Stop."""

import argparse
import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import asdict
import json
import os
from pathlib import Path

import httpx

from aaif_integration.canary import revoke_destination
from aaif_integration.native_tasks import NativeTaskClient
from ledger import accept_workflow_stop, read_workflow_native_releases, read_workflow_stop, record_workflow_native_settlement


ACTIVE_TASK_STATES = {"working", "input_required"}
TERMINAL_TASK_STATES = {"cancelled", "completed", "failed"}


async def resume_workflow_stop(
    db: Path, root_id: str, native_tasks: NativeTaskClient, *, control_token: str, timeout: float = 15,
    fence_destination: Callable[[], Awaitable[dict]] | None = None,
) -> dict:
    """Resume from durable intent without a release submit operation."""
    stop = read_workflow_stop(db, root_id, control_token=control_token)
    if stop is None:
        raise ValueError("No accepted workflow Stop to resume")

    async def settle_native_tasks() -> dict:
        releases = {}
        async with asyncio.timeout(timeout):
            for execution_id in read_workflow_native_releases(db, stop, control_token=control_token):
                handle = await native_tasks.lookup(execution_id, control_token=control_token)
                current = await native_tasks.status(handle, control_token=control_token)
                initial_status = current["status"]
                acknowledgement = None
                if initial_status in ACTIVE_TASK_STATES:
                    acknowledgement = await native_tasks.cancel(handle, control_token=control_token)
                    while current["status"] in ACTIVE_TASK_STATES:
                        await asyncio.sleep(0.05)
                        current = await native_tasks.status(handle, control_token=control_token)
                if current["status"] not in TERMINAL_TASK_STATES:
                    raise RuntimeError("Native task status does not establish settlement")
                releases[execution_id] = {
                    "task_handle": handle, "status_before_cancel": initial_status,
                    "cancel_reply": acknowledgement, "terminal_status": current["status"],
                }
        settled = record_workflow_native_settlement(db, stop, control_token=control_token)
        return {"stop": asdict(settled), "releases": releases}

    if fence_destination is None:
        return await settle_native_tasks()

    async def attempt_destination_fence() -> dict:
        try:
            async with asyncio.timeout(timeout):
                return {"destination_fence": await fence_destination()}
        except httpx.HTTPStatusError as exc:
            return {"destination_fence_error": {"status_code": exc.response.status_code}}
        except (httpx.RequestError, TimeoutError) as exc:
            return {"destination_fence_error": {"kind": type(exc).__name__}}

    # Let each control action finish even when its peer fails.
    native, destination = await asyncio.gather(settle_native_tasks(), attempt_destination_fence(), return_exceptions=True)
    if isinstance(native, BaseException):
        raise native
    if isinstance(destination, BaseException):
        raise destination
    return {**native, **destination}


async def run(*, accept: bool, pause_after_accept: bool) -> dict:
    db = Path(os.environ["LASTSIGNAL_DB"])
    root_id = os.environ["LASTSIGNAL_STOP_ROOT"]
    control_token = os.environ["LASTSIGNAL_STOP_CONTROL_TOKEN"]
    if accept:
        accept_workflow_stop(db, root_id, control_token=control_token)
        if pause_after_accept:
            # The integration harness kills this controller at the durable cut.
            await asyncio.Event().wait()
    async with httpx.AsyncClient(trust_env=False, timeout=10) as client:
        tasks = NativeTaskClient(client, os.environ["LASTSIGNAL_STOP_TASKS_URL"],
                                 target=os.environ.get("LASTSIGNAL_STOP_MCP_TARGET") or None)
        destination_url = os.environ.get("LASTSIGNAL_STOP_DESTINATION_URL")

        async def fence_destination():
            return await revoke_destination(client, destination_url, os.environ["LASTSIGNAL_STOP_DESTINATION_OPERATION"],
                                            control_token=os.environ["LASTSIGNAL_STOP_DESTINATION_TOKEN"])

        return await resume_workflow_stop(db, root_id, tasks, control_token=control_token,
                                          fence_destination=fence_destination if destination_url else None,
                                          timeout=20 if destination_url else 15)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--accept", action="store_true", help="Accept Stop before resuming delivery")
    parser.add_argument("--pause-after-accept", action="store_true", help="Pause at the crash injection point")
    parser.add_argument("--report", type=Path, help="Save the completed recovery report as JSON")
    args = parser.parse_args()
    if args.pause_after_accept and not args.accept:
        parser.error("--pause-after-accept requires --accept")
    report = json.dumps(asyncio.run(run(accept=args.accept, pause_after_accept=args.pause_after_accept))) + "\n"
    if args.report:
        args.report.write_text(report, encoding="utf-8")
    else:
        print(report, end="")


if __name__ == "__main__":
    main()
