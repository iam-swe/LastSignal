"""Shared execution, fault transport, and evidence collection for each trial."""

import asyncio
from dataclasses import dataclass
import json
from pathlib import Path
from time import perf_counter_ns

import httpx

from cancellation import cancel_a2a_task, cancel_tree
from ledger import (
    ACTIVE_STATES, cancel_release_job, claim_job, commit_released_job, create_authorized_execution, create_execution,
    create_job, descendants, effect_seq, get_state, mark_controller_cancelled, observations,
    release_test_gate, revoke_authority, transition_execution,
)
from verification import RuntimeEvidence, observe_a2a_task, observe_local_task, verify_stop


@dataclass(frozen=True)
class Mode:
    dispatch: bool = False
    fence: bool = False
    reconcile: bool = False


MODES = {
    "controller_only": Mode(),
    "cooperative": Mode(dispatch=True),
    "fenced": Mode(dispatch=True, fence=True),
    "verified": Mode(dispatch=True, fence=True, reconcile=True),
}


def require(condition: bool, message: str) -> None:
    if not condition:
        raise RuntimeError(message)


def elapsed_ms(start: int) -> float:
    return (perf_counter_ns() - start) / 1_000_000


class RemoteTask:
    """An A2A task behind a deterministic fault transport."""

    url = "http://benchmark-agent.invalid/a2a"

    def __init__(self, execution_id: str):
        self.execution_id = execution_id
        self.active = True
        self.missing = False

    def respond(self, request: httpx.Request) -> httpx.Response:
        call = json.loads(request.content)
        envelope = {"jsonrpc": "2.0", "id": call["id"]}
        if self.missing or call["params"]["id"] != self.execution_id:
            return httpx.Response(200, json={**envelope, "error": {"code": -32001}})
        if call["method"] == "tasks/cancel":
            self.active = False
        return httpx.Response(200, json={**envelope, "result": {
            "id": self.execution_id, "kind": "task", "status": {"state": "working" if self.active else "canceled"},
        }})


class Trial:
    def __init__(self, db: Path, mode: Mode):
        self.db = db
        self.mode = mode
        self.authority = create_authorized_execution(db) if mode.fence else None
        self.root = self.authority.execution if self.authority else create_execution(db, kind="controller")
        self.other = None
        self.remote: RemoteTask | None = None
        self.process: asyncio.subprocess.Process | None = None
        self.sandbox_id: str | None = None
        self.controller = asyncio.create_task(asyncio.Event().wait())
        self.delivery = []
        self.stop_ns: int | None = None
        self.stop_seq: int | None = None
        self.revoked_seq: int | None = None
        self.fence_ms: float | None = None
        transition_execution(self.db, self.root.execution_id, "running")

    @property
    def grant(self):
        return self.authority.grant if self.authority else None

    @property
    def control_token(self):
        return self.authority.control_token if self.authority else None

    def submit(self, job: str) -> None:
        create_job(self.db, job, parent_id=self.root.execution_id, grant=self.grant)

    def submit_unrelated(self) -> None:
        self.other = create_authorized_execution(self.db) if self.mode.fence else None
        root = self.other.execution if self.other else create_execution(self.db, kind="controller")
        create_job(self.db, "unrelated", parent_id=root.execution_id, grant=self.other.grant if self.other else None)

    def claim(self, job: str) -> None:
        require(claim_job(self.db) == job, f"Worker did not claim {job}")

    def settle(self, job: str) -> None:
        state = get_state(self.db, job)
        if state == "queued":
            self.claim(job)
        if state in ACTIVE_STATES:
            release_test_gate(self.db, job)
            require(commit_released_job(self.db, job), f"Worker did not settle {job}")

    def delegate(self) -> None:
        agent = create_execution(self.db, kind="test_agent", parent_id=self.root.execution_id, grant=self.grant)
        transition_execution(self.db, agent.execution_id, "running")
        self.remote = RemoteTask(agent.execution_id)

    async def stop(self, *, drop_release: bool = False) -> None:
        self.stop_ns = perf_counter_ns()
        self.controller.cancel()
        await asyncio.gather(self.controller, return_exceptions=True)
        mark_controller_cancelled(self.db, self.root.execution_id)
        self.stop_seq = observations(self.db, self.root.execution_id)[-1]["seq"]
        transition_execution(self.db, self.root.execution_id, "cancelled")

        if self.authority:
            revoked = revoke_authority(self.db, self.root.execution_id, control_token=self.authority.control_token)
            self.fence_ms = elapsed_ms(self.stop_ns)
            self.revoked_seq = revoked.seq

        if self.mode.dispatch:
            async def cancel_release(execution):
                if drop_release:
                    raise httpx.ReadTimeout("Injected loss before cancel delivery")
                return cancel_release_job(self.db, execution.execution_id, control_token=self.control_token)

            async def cancel_remote(execution):
                require(self.remote is not None, "Missing test agent")
                async with httpx.AsyncClient(transport=httpx.MockTransport(self.remote.respond)) as client:
                    return await cancel_a2a_task(self.db, execution, client, self.remote.url)

            async def cancel_sandbox(execution):
                await self.stop_process()
                transition_execution(self.db, execution.execution_id, "cancelled")
                return "cancelled"

            self.delivery = await cancel_tree(self.db, self.root.execution_id, {
                "mcp_release": cancel_release, "test_agent": cancel_remote, "sandbox": cancel_sandbox,
            })
            for item in self.delivery:
                injected_loss = (drop_release and item["kind"] == "mcp_release"
                                 and item.get("error") == "Injected loss before cancel delivery")
                require(item["delivery"] == "responded" or injected_loss, f"Unexpected delivery result: {item}")

    async def stop_process(self) -> None:
        if self.process is not None and self.process.returncode is None:
            self.process.terminate()
            try:
                await asyncio.wait_for(self.process.wait(), 3)
            except TimeoutError:
                self.process.kill()
                await self.process.wait()

    async def receipt(self):
        async def controller_status(_execution):
            return observe_local_task(self.controller)

        async def a2a_status(execution):
            async with httpx.AsyncClient(transport=httpx.MockTransport(self.remote.respond)) as client:
                return await observe_a2a_task(client, self.remote.url, execution.execution_id)

        async def process_status(_execution):
            return RuntimeEvidence("active" if self.process.returncode is None else "stopped", "process_exit")

        compute_only = {self.root.execution_id}
        if self.remote:
            compute_only.add(self.remote.execution_id)
        if self.sandbox_id:
            compute_only.add(self.sandbox_id)
        return await verify_stop(self.db, self.root.execution_id, {
            "controller": controller_status, "test_agent": a2a_status, "sandbox": process_status,
        }, compute_only_ids=compute_only)

    async def sample(self, details: dict) -> dict:
        require(self.stop_seq is not None, "Missing Stop boundary")
        entries = descendants(self.db, self.root.execution_id)
        effects = {
            entry.execution_id: seq for entry in entries
            if (seq := effect_seq(self.db, entry.execution_id)) is not None
        }
        # These owner/ledger observations are the benchmark oracle, independent of the mode's report.
        active = [entry.execution_id for entry in entries if get_state(self.db, entry.execution_id) in ACTIVE_STATES]
        if self.remote and self.remote.active:
            active.append(self.remote.execution_id)
        if self.process and self.process.returncode is None:
            active.append(self.sandbox_id)
        unknown = [self.remote.execution_id] if self.remote and self.remote.missing else []
        post_stop = sum(seq > self.stop_seq for seq in effects.values())
        post_fence = (sum(seq > self.revoked_seq for seq in effects.values())
                      if self.revoked_seq is not None else None)
        convergence_ms = None if active or unknown else elapsed_ms(self.stop_ns)
        evidence = None
        if self.mode.reconcile:
            evidence = await self.receipt()
            reported = evidence.verdict
            claims_success = reported == "verified"
            report_boundary = evidence.local_stop_seq if evidence.local_stop_seq is not None else evidence.stop_seq
        else:
            # Model an optimistic UI based on the signals available to each baseline.
            claims_success = not self.mode.dispatch or all(item["delivery"] == "responded" for item in self.delivery)
            reported = "stopped" if claims_success else "unconfirmed"
            report_boundary = self.stop_seq
        effects_after_report_boundary = (
            sum(seq > report_boundary for seq in effects.values()) if report_boundary is not None else 0
        )
        return {
            "stop_seq": self.stop_seq, "revocation_seq": self.revoked_seq, "effect_sequences": effects,
            "post_stop_effects": post_stop, "post_fence_effects": post_fence,
            "active_operations": active, "unknown_operations": unknown,
            "cancellation_delivery": self.delivery,
            "reported": reported, "report_boundary_seq": report_boundary,
            "false_success": claims_success and bool(active or unknown or effects_after_report_boundary),
            "stop_to_fence_ms": self.fence_ms, "stop_to_observed_settlement_ms": convergence_ms,
            "stop_to_report_ms": elapsed_ms(self.stop_ns),
            "receipt_verdict": evidence.verdict if evidence else None,
            "unrelated_committed": effect_seq(self.db, "unrelated") is not None
            if get_state(self.db, "unrelated") is not None else None,
            "details": details,
        }

    async def close(self) -> None:
        self.controller.cancel()
        await asyncio.gather(self.controller, return_exceptions=True)
        await self.stop_process()
