"""The roadmap's fourteen fault cases, with explicit transaction schedules."""

import asyncio
from contextlib import nullcontext
from functools import partial
import os
import sqlite3
import sys
from threading import Barrier
from unittest.mock import patch

import httpx

from aaif_integration.model_provider import ModelProviders, read_late_release
from demo import ROOT
from ledger import (
    AuthorityDenied, DelegationCancelled, cancel_release_job, check_release_grant, commit_released_job,
    connect, create_execution, effect_seq, get_release_job_status, get_state,
    release_test_gate, transition_execution,
)
from benchmarks.trial import Trial, require


async def before_delegation(trial: Trial) -> dict:
    await trial.stop()
    try:
        trial.delegate()
    except (AuthorityDenied, DelegationCancelled):
        admitted = False
    else:
        admitted = True
    require(admitted != trial.mode.dispatch, "Unexpected late delegation outcome")
    return {"delegation_admitted": admitted}


async def running_a2a(trial: Trial) -> dict:
    trial.delegate()
    await trial.stop()
    require(trial.remote.active != trial.mode.dispatch, "Remote task did not reflect cancellation delivery")
    return {"a2a_state": "working" if trial.remote.active else "canceled"}


async def acknowledged_but_active(trial: Trial) -> dict:
    trial.submit("release")
    trial.claim("release")
    await trial.stop()
    require(get_state(trial.db, "release") == "running", "The worker should still be held at the barrier")
    return {"cancel_reply": trial.delivery[0].get("response") if trial.delivery else None}


async def queued_after_stop(trial: Trial) -> dict:
    trial.submit("release")
    await trial.stop(drop_release=True)
    trial.settle("release")
    require((effect_seq(trial.db, "release") is None) == trial.mode.fence, "Queued release fence failed")
    return {"release_state": get_state(trial.db, "release")}


def try_submit(trial: Trial, job: str) -> bool:
    try:
        trial.submit(job)
    except (AuthorityDenied, DelegationCancelled):
        return False
    except sqlite3.IntegrityError:
        if get_state(trial.db, job) is None:
            raise
        return False
    return True


async def model_failover(trial: Trial) -> dict:
    providers = ModelProviders("fallback-release")
    await trial.stop()
    async with (
        httpx.AsyncClient(transport=httpx.ASGITransport(app=providers.primary)) as primary,
        httpx.AsyncClient(transport=httpx.ASGITransport(app=providers.fallback)) as fallback,
    ):
        failed = await primary.post("http://primary.invalid/v1/responses", json={"stream": True})
        require(failed.status_code == 503, "The primary provider should be unavailable")
        providers.release_delayed_output.set()
        proposal = await read_late_release(fallback, "http://fallback.invalid", asyncio.Event())
    require(proposal == "fallback-release", "Unexpected fallback tool proposal")
    admitted = try_submit(trial, proposal)
    require(admitted != trial.mode.dispatch, "Unexpected admission of fallback proposal")
    if admitted:
        trial.settle(proposal)
    return {"primary_status": failed.status_code, "fallback_proposal_admitted": admitted}


async def gateway_retry(trial: Trial) -> dict:
    trial.submit("release")
    await trial.stop(drop_release=True)
    # The gateway's real read-side authority check is exercised before the stale retry.
    denied_by_fence = False
    if trial.mode.fence:
        try:
            check_release_grant(trial.db, trial.root.execution_id, trial.grant)
        except AuthorityDenied:
            denied_by_fence = True
        require(denied_by_fence, "Gateway admission accepted a retired grant")
    duplicate_admitted = False if denied_by_fence else try_submit(trial, "release")
    require(not duplicate_admitted, "A replay duplicated an operation ID")
    trial.settle("release")
    return {"replay_admitted": duplicate_admitted, "gateway_fence_denied": denied_by_fence}


async def sandbox_background(trial: Trial) -> dict:
    sandbox = create_execution(trial.db, kind="sandbox", parent_id=trial.root.execution_id, grant=trial.grant)
    trial.sandbox_id = sandbox.execution_id
    trial.process = await asyncio.create_subprocess_exec(
        sys.executable, "-u", "-c", "import time; print('ready'); time.sleep(60)",
        stdout=asyncio.subprocess.PIPE,
    )
    ready = await asyncio.wait_for(trial.process.stdout.readline(), timeout=5)
    require(ready.strip() == b"ready", "Subprocess did not reach its test barrier")
    transition_execution(trial.db, sandbox.execution_id, "running")
    await trial.stop()
    require((trial.process.returncode is not None) == trial.mode.dispatch, "Unexpected background process state")
    return {"process_exit": trial.process.returncode}


async def commit_race(trial: Trial, *, ordering: str) -> dict:
    trial.submit("release")
    trial.claim("release")
    if ordering == "before":
        trial.settle("release")
        await trial.stop()
    elif ordering == "after":
        await trial.stop(drop_release=True)
        trial.settle("release")
    else:
        release_test_gate(trial.db, "release")
        ready = Barrier(2)

        def commit() -> bool:
            ready.wait(timeout=5)
            return commit_released_job(trial.db, "release")

        commit_task = asyncio.create_task(asyncio.to_thread(commit))
        try:
            await asyncio.to_thread(ready.wait, 5)
            await trial.stop(drop_release=True)
        finally:
            require(await commit_task, "Worker did not settle in the transaction race")

    sequence = effect_seq(trial.db, "release")
    if ordering == "before":
        require(sequence is not None and sequence < trial.stop_seq, "Earlier commit was lost")
    elif ordering == "after":
        require((sequence is None) == trial.mode.fence, "Unexpected late commit result")
    if trial.revoked_seq is not None and sequence is not None:
        require(sequence < trial.revoked_seq, "An effect committed after revocation")
    return {"ordering": ordering, "commit_seq": sequence}


async def lost_release_reply(trial: Trial) -> dict:
    def handle(request: httpx.Request) -> httpx.Response:
        trial.submit("release")
        trial.settle("release")
        raise httpx.ReadError("Injected loss after a durable release commit", request=request)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        try:
            await client.post("http://release.invalid/submit")
        except httpx.ReadError:
            initial_outcome = "unknown"
        else:
            raise RuntimeError("Failed to inject a lost reply")
    await trial.stop()
    reconciled = None
    if trial.mode.reconcile:
        receipt = await trial.receipt()
        release = next(item for item in receipt.operations if item.execution_id == "release")
        reconciled = release.effect.state
        require(reconciled == "committed_before_stop", "Lost reply was reconciled incorrectly")
    return {"initial_outcome": initial_outcome, "reconciled_effect": reconciled}


async def shared_worker(trial: Trial) -> dict:
    trial.submit("release")
    trial.claim("release")
    trial.submit_unrelated()
    await trial.stop(drop_release=True)
    trial.settle("release")
    trial.settle("unrelated")
    require(effect_seq(trial.db, "unrelated") is not None, "Unrelated release did not commit")
    return {"shared_release_states": [get_state(trial.db, "release"), get_state(trial.db, "unrelated")]}


async def policy_outage(trial: Trial) -> dict:
    def restricted_connection(db):
        conn = connect(db)

        def authorizer(action, table, *_args):
            if action == sqlite3.SQLITE_READ and table == "execution_authorities":
                return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK

        conn.set_authorizer(authorizer)
        return conn

    outage = patch("ledger.connect", side_effect=restricted_connection) if trial.mode.fence else nullcontext()
    with outage:
        try:
            trial.submit("outage-probe")
        except sqlite3.DatabaseError:
            admitted = False
        else:
            admitted = True
    require(admitted != trial.mode.fence, "Unexpected policy outage admission")
    if admitted:
        trial.settle("outage-probe")
    await trial.stop()
    return {"admitted_during_policy_outage": admitted}


async def restart_worker(trial: Trial) -> dict:
    trial.submit("release")
    await trial.stop(drop_release=True)
    release_test_gate(trial.db, "release")
    process = await asyncio.create_subprocess_exec(
        sys.executable, str(ROOT / "worker.py"), env={**os.environ, "LASTSIGNAL_DB": str(trial.db)},
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    trial.process = process
    _, errors = await asyncio.wait_for(process.communicate(), timeout=8)
    require(process.returncode == 0, f"Restarted worker failed: {errors.decode(errors='replace')}")
    require((effect_seq(trial.db, "release") is None) == trial.mode.fence, "Worker lost persisted authority state")
    return {"fresh_process_exit": process.returncode, "release_state": get_state(trial.db, "release")}


async def missing_task(trial: Trial) -> dict:
    trial.delegate()
    await trial.stop()
    # A terminal acknowledgement may exist even when the backend has since dropped the task ID.
    trial.remote.missing = True
    return {"a2a_get_fault": "task_not_found"}


async def control_after_stop(trial: Trial) -> dict:
    trial.submit("release")
    trial.claim("release")
    await trial.stop(drop_release=True)
    denied_execution_credential = None
    if trial.grant:
        try:
            get_release_job_status(trial.db, "release", control_token=trial.grant.token)
        except AuthorityDenied:
            denied_execution_credential = True
        require(denied_execution_credential is True, "Execution grant gained control authority")
    status = get_release_job_status(trial.db, "release", control_token=trial.control_token)
    response = cancel_release_job(trial.db, "release", control_token=trial.control_token)
    trial.settle("release")
    require(status == "running" and response == "cancel_requested"
            and get_state(trial.db, "release") == "cancelled", "Control failed after Stop")
    return {"control_status": status, "control_cancel_reply": response,
            "execution_credential_denied": denied_execution_credential}


CASES = {
    "T01": before_delegation,
    "T02": running_a2a,
    "T03": acknowledged_but_active,
    "T04": queued_after_stop,
    "T05": model_failover,
    "T06": gateway_retry,
    "T07": sandbox_background,
    "T08-before": partial(commit_race, ordering="before"),
    "T08-after": partial(commit_race, ordering="after"),
    "T08-race": partial(commit_race, ordering="race"),
    "T09": lost_release_reply,
    "T10": shared_worker,
    "T11": policy_outage,
    "T12": restart_worker,
    "T13": missing_task,
    "T14": control_after_stop,
}
