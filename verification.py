"""Read-side cancellation verification for the registered execution scope."""

import asyncio
from collections.abc import Awaitable, Callable, Collection, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
import sqlite3

import httpx

from cancellation import A2AResponseError, get_a2a_task_state
from ledger import ACTIVE_STATES, RELEASE_JOB_KIND, Execution, OperationSnapshot, read_stop_snapshot


TERMINAL_RUNTIME_STATES = {"stopped", "completed", "failed", "blocked"}


@dataclass(frozen=True, slots=True)
class RuntimeEvidence:
    state: str
    source: str
    reported_state: str | None = None
    reason: str | None = None


@dataclass(frozen=True, slots=True)
class EffectEvidence:
    state: str
    source: str
    seq: int | None = None
    after_revocation: bool | None = None
    reason: str | None = None
    sequence_domain: str | None = None
    revocation_seq: int | None = None
    after_local_stop: bool | None = None


@dataclass(frozen=True, slots=True)
class OperationEvidence:
    execution_id: str
    parent_id: str | None
    kind: str
    registry_state: str
    cancel_requested_seq: int | None
    release_cancel_delivered_seq: int | None
    cancellation_acknowledged_seq: int | None
    runtime: RuntimeEvidence
    effect: EffectEvidence


@dataclass(frozen=True, slots=True)
class StopReceipt:
    execution_id: str
    root_id: str | None
    ledger_seq: int | None
    stop_seq: int | None
    cancel_requested_seq: int | None
    authority_epoch: int | None
    authority_revoked_seq: int | None
    controlled_effect_boundary: str
    quiescence: str
    verdict: str
    observation_started_at: str
    observation_finished_at: str
    operations: list[OperationEvidence]
    evidence_error: str | None = None
    local_stop_seq: int | None = None
    schema_version: int = 2


RuntimeProbe = Callable[[Execution], Awaitable[RuntimeEvidence]]
ReleaseProbe = Callable[[Execution], Awaitable[tuple[RuntimeEvidence, EffectEvidence]]]


def observe_local_task(task: asyncio.Task | None) -> RuntimeEvidence:
    if task is None:
        return RuntimeEvidence("unknown", "local_task", reason="Task handle unavailable")
    if task.cancelled():
        return RuntimeEvidence("stopped", "local_task", "cancelled")
    if not task.done():
        return RuntimeEvidence("active", "local_task", "running")
    if task.exception() is not None:
        return RuntimeEvidence("failed", "local_task", "failed")
    return RuntimeEvidence("completed", "local_task", "completed")


async def observe_a2a_task(client: httpx.AsyncClient, url: str, execution_id: str) -> RuntimeEvidence:
    source = "a2a_tasks_get"
    try:
        state = await get_a2a_task_state(client, url, execution_id)
    except A2AResponseError as exc:
        reason = "Remote task was not found" if exc.code == -32001 else f"Status request failed ({exc.code})"
        return RuntimeEvidence("unknown", source, reason=reason)
    except httpx.TimeoutException:
        return RuntimeEvidence("unknown", source, reason="Status request timed out")
    except httpx.HTTPError:
        return RuntimeEvidence("unknown", source, reason="Status endpoint unavailable")
    except (RuntimeError, ValueError):
        return RuntimeEvidence("unknown", source, reason="Invalid status response")

    terminal = {"canceled": "stopped", "completed": "completed", "failed": "failed", "rejected": "failed"}
    if state in terminal:
        return RuntimeEvidence(terminal[state], source, state)
    if state in {"submitted", "working", "input-required", "auth-required"}:
        return RuntimeEvidence("active", source, state)
    return RuntimeEvidence("unknown", source, state, "Remote task status is indeterminate")


def _observe_release(
    operation: OperationSnapshot, local_stop_seq: int | None, durable_stop_seq: int | None, revoked_seq: int | None,
) -> tuple[RuntimeEvidence, EffectEvidence]:
    state = operation.job_state
    effect_seq = operation.effect_seq
    has_commit_evidence = effect_seq is not None or operation.commit_event_seq is not None
    committed = effect_seq is not None and effect_seq == operation.commit_event_seq
    stopped = state == "cancelled" and operation.acknowledgement_seq is not None
    blocked = state == "authority_denied" and operation.denial_seq is not None

    runtime_state = "unknown"
    if state in ACTIVE_STATES and not has_commit_evidence:
        runtime_state = "active"
    elif stopped and not has_commit_evidence:
        runtime_state = "stopped"
    elif blocked and not has_commit_evidence:
        runtime_state = "blocked"
    elif state == "committed" and committed:
        runtime_state = "completed"
    runtime = RuntimeEvidence(
        runtime_state, "sqlite_jobs", state,
        "Release state and evidence are missing or inconsistent" if runtime_state == "unknown" else None,
    )

    source = "sqlite_effects"
    boundary = {"sequence_domain": "controller_ledger", "revocation_seq": revoked_seq}
    if committed:
        stop_seq = local_stop_seq if local_stop_seq is not None else durable_stop_seq
        timing = "committed_unordered"
        if stop_seq is not None:
            timing = "committed_after_stop" if effect_seq > stop_seq else "committed_before_stop"
        return runtime, EffectEvidence(
            timing, source, effect_seq, after_revocation=effect_seq > revoked_seq if revoked_seq is not None else None,
            after_local_stop=effect_seq > local_stop_seq if local_stop_seq is not None else None, **boundary,
        )
    if has_commit_evidence:
        return runtime, EffectEvidence("unknown", source, reason="Effect record and commit event disagree", **boundary)
    if runtime_state == "blocked":
        return runtime, EffectEvidence("prevented", source, operation.denial_seq, **boundary)
    if runtime_state == "stopped":
        if operation.destination_dispatched:
            return runtime, EffectEvidence("unknown", source, reason="Destination evidence required after dispatch", **boundary)
        return runtime, EffectEvidence("not_committed", source, operation.acknowledgement_seq, **boundary)
    if runtime_state == "active":
        return runtime, EffectEvidence("pending", source, **boundary)
    return runtime, EffectEvidence("unknown", source, reason="No conclusive release effect evidence", **boundary)


async def verify_stop(
    db: str | Path, execution_id: str, probes: Mapping[str, RuntimeProbe] | None = None, *,
    compute_only_ids: Collection[str] = (), timeout: float = 5,
    release_probes: Mapping[str, ReleaseProbe] | None = None,
) -> StopReceipt:
    """Build a receipt without updating lifecycle, delivering cancellation, or retrying work."""
    started_at = datetime.now(UTC).isoformat()
    try:
        snapshot = read_stop_snapshot(db, execution_id)
    except sqlite3.Error:
        return StopReceipt(
            execution_id=execution_id, root_id=None, ledger_seq=None, stop_seq=None,
            cancel_requested_seq=None, authority_epoch=None, authority_revoked_seq=None,
            controlled_effect_boundary="unknown", quiescence="unknown", verdict="indeterminate",
            observation_started_at=started_at, observation_finished_at=datetime.now(UTC).isoformat(),
            operations=[], evidence_error="SQLite evidence snapshot unavailable",
        )
    boundary_events = [seq for seq in (snapshot.request_seq, snapshot.revoked_seq) if seq is not None]
    # Preserve the durable control boundary used by v1 consumers of stop_seq.
    stop_seq = min(boundary_events, default=None)
    stop_observed = snapshot.local_stop_seq is not None or stop_seq is not None
    probes = probes or {}
    release_probes = release_probes or {}

    async def observe_runtime(execution: Execution, probe: RuntimeProbe) -> RuntimeEvidence:
        try:
            async with asyncio.timeout(timeout):
                runtime = await probe(execution)
        except TimeoutError:
            return RuntimeEvidence("unknown", "runtime_probe", reason="Status probe timed out")
        except Exception:
            return RuntimeEvidence("unknown", "runtime_probe", reason="Status probe failed")
        if not isinstance(runtime, RuntimeEvidence):
            return RuntimeEvidence("unknown", "runtime_probe", reason="Invalid status observation")
        if runtime.state not in TERMINAL_RUNTIME_STATES | {"active", "unknown"}:
            return RuntimeEvidence("unknown", runtime.source, runtime.state, "Unrecognized runtime state")
        return runtime

    async def observe(operation: OperationSnapshot) -> OperationEvidence:
        execution = operation.execution
        probe = probes.get(execution.kind)
        if execution.kind == RELEASE_JOB_KIND:
            release_probe = release_probes.get(execution.execution_id)
            if release_probe is None:
                runtime, effect = _observe_release(operation, snapshot.local_stop_seq, stop_seq, snapshot.revoked_seq)
                if probe is not None:
                    runtime = await observe_runtime(execution, probe)
            else:
                try:
                    async with asyncio.timeout(timeout):
                        runtime, effect = await release_probe(execution)
                except Exception:
                    runtime = RuntimeEvidence("unknown", "release_probe", reason="External evidence probe failed")
                    effect = EffectEvidence("unknown", "release_probe", reason="External evidence probe failed")
        else:
            runtime = (await observe_runtime(execution, probe) if probe is not None else
                       RuntimeEvidence("unknown", "runtime_probe", reason="No status probe configured"))
            if execution.execution_id in compute_only_ids:
                effect = EffectEvidence("not_applicable", "compute_only_declaration")
            else:
                effect = EffectEvidence("unknown", "none", reason="No direct effect evidence source configured")
        return OperationEvidence(
            execution.execution_id, execution.parent_id, execution.kind, execution.state,
            operation.request_seq, operation.release_delivery_seq, operation.acknowledgement_seq,
            runtime, effect,
        )

    operations = await asyncio.gather(*(observe(operation) for operation in snapshot.operations))
    active = any(operation.runtime.state == "active" for operation in operations)
    unknown_runtime = any(operation.runtime.state == "unknown" for operation in operations)
    if active:
        quiescence = "active"
    elif unknown_runtime or not stop_observed:
        quiescence = "unknown"
    else:
        quiescence = "verified"

    if not stop_observed:
        verdict = "not_requested"
    elif any(operation.effect.state == "committed_after_stop" for operation in operations):
        verdict = "effect_committed_after_stop"
    elif unknown_runtime or any(
        operation.effect.state in {"unknown", "committed_unordered"}
        or (operation.effect.state == "pending" and operation.runtime.state in TERMINAL_RUNTIME_STATES)
        for operation in operations
    ):
        verdict = "indeterminate"
    elif active:
        some_settled = any(operation.runtime.state in TERMINAL_RUNTIME_STATES for operation in operations)
        verdict = "partially_cancelled" if some_settled else "cancellation_pending"
    else:
        verdict = "verified"
    return StopReceipt(
        execution_id=execution_id, root_id=snapshot.operations[0].execution.root_id, ledger_seq=snapshot.ledger_seq,
        local_stop_seq=snapshot.local_stop_seq, stop_seq=stop_seq,
        cancel_requested_seq=snapshot.request_seq, authority_epoch=snapshot.authority_epoch,
        authority_revoked_seq=snapshot.revoked_seq,
        controlled_effect_boundary="fenced" if snapshot.revoked_seq is not None else "unfenced",
        quiescence=quiescence, verdict=verdict, observation_started_at=started_at,
        observation_finished_at=datetime.now(UTC).isoformat(), operations=operations,
    )
