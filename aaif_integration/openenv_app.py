"""OpenEnv episode API and command-line runner for the AAIF scenario."""

import argparse
import asyncio
import json
from typing import Literal
from uuid import uuid4

import httpx
import uvicorn
from openenv.core.env_server import Environment, create_app
from openenv.core.env_server.types import Action, Observation, State

from aaif_integration.scenario import LiveFault, run_scenario
from aaif_integration.prerequisites import SetupError


REQUIRED_CHECKS = {
    "goose_reviewed_via_mcp", "agents_md_observed", "agent_skill_loaded",
    "a2a_sandbox_command_verified", "a2a_stop_verified", "opensandbox_stop_verified",
    "review_control_denied", "router_fallback_observed",
    "model_stream_disconnect_observed", "late_response_denied_at_gateway", "revoked_release_blocked",
    "unrelated_release_committed",
}
NATIVE_REQUIRED_CHECKS = REQUIRED_CHECKS - {"late_response_denied_at_gateway", "revoked_release_blocked"} | {
    "late_tool_proposal_rejected", "native_task_created_by_a2a_delegate", "native_gateway_admission_observed",
    "native_cancel_acknowledged_while_working",
    "native_terminal_result_matches_effect_oracle", "matched_release_outcome",
}
LOST_REPLY_REQUIRED_CHECKS = REQUIRED_CHECKS - {"revoked_release_blocked"} | {
    "native_task_created_by_a2a_delegate", "native_gateway_admission_observed", "mcp_acknowledged_before_dispatch",
    "task_status_masked_before_and_after", "initial_effect_unknown", "committed_effect_reconciled",
    "reconciliation_did_not_write",
}
MISSING_HANDLE_REQUIRED_CHECKS = REQUIRED_CHECKS - {"a2a_stop_verified"} | {
    "native_task_created_by_a2a_delegate", "native_gateway_admission_observed", "a2a_delegate_restarted",
    "mcp_creation_reply_lost_before_handle_persisted", "recovery_without_redispatch",
    "queued_write_blocked_after_revocation", "receipt_preserves_missing_task_uncertainty",
}
MISSING_HANDLE_UNREVOKED_CHECKS = MISSING_HANDLE_REQUIRED_CHECKS - {
    "late_response_denied_at_gateway", "revoked_release_blocked", "queued_write_blocked_after_revocation",
} | {"late_tool_proposal_rejected", "queued_write_committed_after_stop"}
episode_lock = asyncio.Lock()
NATIVE_PAIR = "native_tasks_pair"
LOST_REPLY = "native_tasks_lost_reply"
MISSING_HANDLE = "native_tasks_missing_handle"
MISSING_HANDLE_PAIR = "native_tasks_missing_handle_pair"
LIVE_SCENARIOS = ("release_stop", "gateway_outage", "a2a_reply_lost", "a2a_status_unavailable")


class ReleaseAction(Action):
    scenario: Literal[
        "release_stop", "native_tasks_pair", "native_tasks_lost_reply", "native_tasks_missing_handle",
        "native_tasks_missing_handle_pair",
    ] | LiveFault


class ReleaseObservation(Observation):
    episode_id: str
    receipt: dict | None = None
    checks: dict[str, bool] | None = None
    fault: dict | None = None
    comparison: dict | None = None
    lost_reply: dict | None = None
    missing_handle: dict | None = None


class ReleaseEnvironment(Environment):
    def __init__(self):
        super().__init__()
        self._state = State(episode_id=str(uuid4()))

    @property
    def state(self) -> State:
        return self._state

    def reset(self, seed=None, episode_id=None, **kwargs) -> ReleaseObservation:
        self._state = State(episode_id=episode_id or str(uuid4()))
        return ReleaseObservation(episode_id=self._state.episode_id)

    def step(self, action: ReleaseAction, timeout_s=None, **kwargs) -> ReleaseObservation:
        return asyncio.run(self.step_async(action, timeout_s=timeout_s, **kwargs))

    async def step_async(self, action: ReleaseAction, timeout_s=None, **kwargs) -> ReleaseObservation:
        if self._state.step_count:
            raise ValueError("Reset before starting another LastSignal episode")
        self._state.step_count += 1
        # The standalone gateway runtimes share internal host ports across episodes.
        pair = action.scenario in (NATIVE_PAIR, MISSING_HANDLE_PAIR)
        async with asyncio.timeout(timeout_s or (720 if pair else 360)), episode_lock:
            if action.scenario == NATIVE_PAIR:
                return await self.run_native_pair()
            if action.scenario == MISSING_HANDLE_PAIR:
                return await self.run_missing_handle_pair()
            if action.scenario == MISSING_HANDLE:
                outcome = await run_scenario(missing_handle=True)
                receipt, checks = outcome["receipt"], outcome["checks"]
                reward = float(receipt["verdict"] == "indeterminate"
                               and all(checks.get(name) is True for name in MISSING_HANDLE_REQUIRED_CHECKS))
                return ReleaseObservation(episode_id=self._state.episode_id, receipt=receipt, checks=checks,
                                          missing_handle=outcome["missing_handle"], done=True, reward=reward)
            if action.scenario == LOST_REPLY:
                outcome = await run_scenario(lost_reply=True)
                checks = outcome["checks"]
                receipt, scene = outcome["receipt"], outcome["lost_reply"]
                reward = float(scene["initial_receipt"]["verdict"] == "indeterminate"
                               and receipt["verdict"] == "effect_committed_after_stop"
                               and all(checks.get(name) is True for name in LOST_REPLY_REQUIRED_CHECKS))
                return ReleaseObservation(episode_id=self._state.episode_id, receipt=receipt,
                                          checks=checks, lost_reply=scene, done=True, reward=reward)
            outcome = (await run_scenario() if action.scenario == "release_stop"
                       else await run_scenario(fault=action.scenario))
        receipt, checks = outcome["receipt"], outcome["checks"]
        fault = outcome.get("fault")
        fault_passed = action.scenario == "release_stop" or (
            fault is not None and fault["name"] == action.scenario and fault["passed"] is True
        )
        reward = float(receipt["verdict"] == "verified"
                       and all(checks.get(name) is True for name in REQUIRED_CHECKS) and fault_passed)
        return ReleaseObservation(episode_id=self._state.episode_id, receipt=receipt, checks=checks, fault=fault,
                                  done=True, reward=reward)

    async def run_native_pair(self) -> ReleaseObservation:
        baseline = await run_scenario(revoke_native=False)
        protected = await run_scenario(revoke_native=True)
        checks = {
            "same_release": baseline["native_tasks"]["release_id"] == protected["native_tasks"]["release_id"],
            "without_revocation": baseline["receipt"]["verdict"] == "effect_committed_after_stop"
            and all(baseline["checks"].get(name) is True for name in NATIVE_REQUIRED_CHECKS),
            "with_revocation": protected["receipt"]["verdict"] == "verified"
            and all(protected["checks"].get(name) is True for name in NATIVE_REQUIRED_CHECKS),
        }
        return ReleaseObservation(
            episode_id=self._state.episode_id, checks=checks, done=True, reward=float(all(checks.values())),
            comparison={"without_revocation": baseline, "with_revocation": protected},
        )

    async def run_missing_handle_pair(self) -> ReleaseObservation:
        baseline = await run_scenario(missing_handle=True, revoke_native=False)
        protected = await run_scenario(missing_handle=True, revoke_native=True)
        checks = {
            "same_release": baseline["missing_handle"]["operation_id"] == protected["missing_handle"]["operation_id"],
            "without_revocation": baseline["receipt"]["verdict"] == "effect_committed_after_stop"
            and all(baseline["checks"].get(name) is True for name in MISSING_HANDLE_UNREVOKED_CHECKS),
            "with_revocation": protected["receipt"]["verdict"] == "indeterminate"
            and all(protected["checks"].get(name) is True for name in MISSING_HANDLE_REQUIRED_CHECKS),
        }
        return ReleaseObservation(
            episode_id=self._state.episode_id, checks=checks, done=True, reward=float(all(checks.values())),
            comparison={"without_revocation": baseline, "with_revocation": protected},
        )


app = create_app(ReleaseEnvironment, ReleaseAction, ReleaseObservation, env_name="lastsignal")


async def run_episode(scenario: str = "release_stop"):
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),
                                 base_url="http://openenv.local", trust_env=False) as client:
        response = await client.post("/step", json={"action": {"scenario": scenario}})
        response.raise_for_status()
        return response.json()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--serve", action="store_true", help="Serve the OpenEnv API on loopback")
    parser.add_argument("--port", type=int, default=8016)
    parser.add_argument("--scenario", choices=(*LIVE_SCENARIOS, NATIVE_PAIR, LOST_REPLY, MISSING_HANDLE, MISSING_HANDLE_PAIR),
                        default="release_stop")
    args = parser.parse_args()
    if args.serve:
        uvicorn.run(app, host="127.0.0.1", port=args.port)
        return
    try:
        result = asyncio.run(run_episode(args.scenario))
    except SetupError as exc:
        parser.exit(2, f"LastSignal setup required. {exc}. See README.md for the pinned runtimes.\n")
    print(json.dumps(result, indent=2))
    if result.get("reward") != 1.0:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
