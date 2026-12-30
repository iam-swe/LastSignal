"""Drive and observe the two orders at the independent promotion destination."""

import asyncio
from typing import Literal

import httpx

from aaif_integration.destination import CANARY_REVISION, STABLE_REVISION, canary_rollback_id
from verification import EffectEvidence


PromotionOrder = Literal["fence_first", "promotion_first"]


async def revoke_destination(client: httpx.AsyncClient, url: str, operation_id: str, *, control_token: str) -> dict:
    response = await client.post(f"{url}/fence", headers={"Authorization": f"Bearer {control_token}"})
    response.raise_for_status()
    result = response.json()
    if result.get("operation_id") != operation_id or type(result.get("fence_seq")) is not int:
        raise RuntimeError("The destination did not acknowledge revocation for this promotion")
    return result


class CanaryRace:
    def __init__(self, client: httpx.AsyncClient, url: str, operation_id: str, *,
                 read_token: str, control_token: str, order: PromotionOrder, fence_outage: bool = False):
        self.client = client
        self.url = url
        self.operation_id = operation_id
        self.read_token = read_token
        self.control_token = control_token
        self.order = order
        self.fence_outage = fence_outage

    async def status(self) -> dict:
        response = await self.client.get(f"{self.url}/operations/{self.operation_id}",
                                         headers={"Authorization": f"Bearer {self.read_token}"})
        response.raise_for_status()
        result = response.json()
        if result["operation_id"] != self.operation_id:
            raise RuntimeError("Destination status did not match the requested promotion")
        return result

    async def wait_for(self, field: str) -> dict:
        async with asyncio.timeout(8):
            while (snapshot := await self.status())[field] is None:
                await asyncio.sleep(0.05)
            return snapshot

    async def open_promotion_gate(self) -> None:
        response = await self.client.post(f"{self.url}/fault/open-promotion-gate",
                                          headers={"Authorization": f"Bearer {self.control_token}"})
        response.raise_for_status()

    async def restore_fence(self) -> None:
        response = await self.client.post(f"{self.url}/fault/restore-fence",
                                          headers={"Authorization": f"Bearer {self.control_token}"})
        response.raise_for_status()

    async def rollback(self, promotion_seq: int, *, rollback_token: str) -> tuple[str, bool]:
        rollback_id = canary_rollback_id(self.operation_id, promotion_seq)
        try:
            response = await self.client.post(f"{self.url}/operations/{self.operation_id}/rollback", headers={
                "Authorization": f"Bearer {rollback_token}",
            }, json={"promotion_seq": promotion_seq, "rollback_id": rollback_id}, timeout=2)
            response.raise_for_status()
        except httpx.ReadTimeout:
            return rollback_id, True
        return rollback_id, False

    def stop_environment(self) -> dict[str, str]:
        return {"LASTSIGNAL_STOP_DESTINATION_URL": self.url, "LASTSIGNAL_STOP_DESTINATION_OPERATION": self.operation_id,
                "LASTSIGNAL_STOP_DESTINATION_TOKEN": self.control_token}


def observe_promotion_effect(snapshot: dict) -> EffectEvidence:
    """Use destination sequence numbers, with Stop before the fixture opens its gate."""
    fence, gate, commit, denial = (snapshot[key] for key in ("fence_seq", "gate_seq", "commit_seq", "denial_seq"))
    revision = snapshot["stable_revision"]
    boundary = {"sequence_domain": "destination_ledger", "revocation_seq": fence}
    if (gate is not None and commit is not None and gate < commit and denial is None
            and (revision == CANARY_REVISION or rollback_restored(snapshot))):
        return EffectEvidence("committed_after_stop", "canary_destination", commit,
                              after_revocation=commit > fence if fence is not None else None, after_local_stop=True, **boundary)
    if fence is None:
        return EffectEvidence("pending", "canary_destination", reason="Destination revocation pending", **boundary)
    if denial is not None and fence < denial and commit is None and revision == STABLE_REVISION:
        return EffectEvidence("prevented", "canary_destination", denial, **boundary)
    return EffectEvidence("unknown", "canary_destination", reason="Destination promotion evidence incomplete", **boundary)


def rollback_restored(snapshot: dict) -> bool:
    rollback = snapshot.get("rollback")
    promotion, fence = snapshot["commit_seq"], snapshot["fence_seq"]
    return (
        rollback is not None and promotion is not None and fence is not None
        and rollback["promotion_seq"] == promotion
        and rollback["rollback_id"] == canary_rollback_id(snapshot["operation_id"], promotion)
        and promotion < fence < rollback["commit_seq"] == snapshot["stable_change_seq"]
        and snapshot["stable_revision"] == STABLE_REVISION
    )
