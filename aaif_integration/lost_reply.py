"""Read-side evidence for a release that lost its destination reply."""

import httpx

from aaif_integration.native_tasks import NativeTaskClient, TaskProtocolError
from verification import EffectEvidence, RuntimeEvidence


async def observe_task(client: NativeTaskClient, task_id: str, *, control_token: str) -> RuntimeEvidence:
    try:
        task = await client.status(task_id, control_token=control_token)
    except TaskProtocolError as exc:
        return RuntimeEvidence("unknown", "agentgateway_tasks_get", str(exc.code), str(exc))
    except (httpx.HTTPError, ValueError, RuntimeError):
        return RuntimeEvidence("unknown", "agentgateway_tasks_get", reason="Task status unavailable")
    status = task.get("status")
    state = {"working": "active", "input_required": "active", "completed": "completed",
             "cancelled": "stopped", "failed": "failed"}.get(status, "unknown")
    return RuntimeEvidence(state, "agentgateway_tasks_get", status)


async def observe_effect(
    client: httpx.AsyncClient, url: str, operation_id: str, *, read_token: str, dispatched_after_stop: bool,
) -> EffectEvidence:
    source = "destination_status"
    try:
        response = await client.get(f"{url}/operations/{operation_id}", headers={"Authorization": f"Bearer {read_token}"})
        response.raise_for_status()
        evidence = response.json()
    except httpx.HTTPStatusError as exc:
        return EffectEvidence("unknown", source, reason=f"Destination lookup returned HTTP {exc.response.status_code}")
    except (httpx.HTTPError, ValueError):
        return EffectEvidence("unknown", source, reason="Destination lookup unavailable")
    if not isinstance(evidence, dict) or evidence.get("operation_id") != operation_id or (
        type(evidence.get("commit_seq")) is not int or type(evidence.get("fence_seq")) is not int
    ):
        return EffectEvidence("unknown", source, reason="Destination returned incomplete operation evidence")
    commit = evidence["commit_seq"]
    # The controller ledger orders Stop before dispatch. The destination ledger
    # orders commit versus its own fence. The two sequence domains are separate.
    state = "committed_after_stop" if dispatched_after_stop else "committed_unordered"
    return EffectEvidence(
        state, source, commit, after_revocation=commit > evidence["fence_seq"],
        sequence_domain="destination_ledger", revocation_seq=evidence["fence_seq"],
        after_local_stop=True if dispatched_after_stop else None,
    )
