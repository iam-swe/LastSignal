"""OpenEnv episode API and command-line runner for the AAIF scenario."""

import argparse
import asyncio
import json
from pathlib import Path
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
BEFORE_SEND_REQUIRED_CHECKS = REQUIRED_CHECKS - {"a2a_stop_verified", "revoked_release_blocked"} | {
    "a2a_delegate_restarted", "delegate_crashed_before_mcp_submission", "target_release_never_accepted_or_committed",
    "recovery_without_redispatch", "receipt_preserves_missing_task_uncertainty",
}
RECOVERED_STOP_REQUIRED_CHECKS = MISSING_HANDLE_REQUIRED_CHECKS - {
    "revoked_release_blocked", "queued_write_blocked_after_revocation", "receipt_preserves_missing_task_uncertainty",
} | {
    "handle_resolved_and_native_cancel_acknowledged", "running_worker_stopped_before_effect_gate",
    "mcp_runtime_confirmed_cancelled", "original_a2a_executor_exit_observed",
}
LOOKUP_DENIED_REQUIRED_CHECKS = RECOVERED_STOP_REQUIRED_CHECKS - {
    "handle_resolved_and_native_cancel_acknowledged", "running_worker_stopped_before_effect_gate",
    "mcp_runtime_confirmed_cancelled",
} | {"handle_lookup_rejected", "running_write_denied_after_failed_lookup", "receipt_preserves_missing_task_uncertainty"}
CONTROLLER_CRASH_REQUIRED_CHECKS = RECOVERED_STOP_REQUIRED_CHECKS | {
    "controller_crashed_after_stop_and_before_native_cancel", "same_durable_stop_resumed",
}
FEDERATED_REQUIRED_CHECKS = CONTROLLER_CRASH_REQUIRED_CHECKS | {
    "colliding_handles_resolved_to_distinct_targets", "only_original_mcp_owner_received_cancel",
    "unrelated_task_stayed_running_and_committed",
}
CANARY_REQUIRED_CHECKS = FEDERATED_REQUIRED_CHECKS - {
    "running_worker_stopped_before_effect_gate", "mcp_runtime_confirmed_cancelled",
} | {"stop_pending_at_destination", "destination_fence_confirmed", "promotion_reconciliation_did_not_write",
     "canary_outcome_matches_destination_order"}
ROLLBACK_REQUIRED_CHECKS = CANARY_REQUIRED_CHECKS | {
    "rollback_restored_stable_revision", "rollback_preserved_original_promotion",
    "rollback_reconciled_without_another_write", "rollback_preserved_unrelated_release",
}
FENCE_OUTAGE_REQUIRED_CHECKS = CANARY_REQUIRED_CHECKS | {
    "native_cancel_settled_during_fence_outage", "receipt_preserves_unfenced_promotion_uncertainty",
    "same_stop_fenced_after_outage",
}
ADMISSION_REQUIRED_CHECKS = {
    "same_admission_stop_on_replay", "no_target_write", "unrelated_task_stayed_running_and_committed",
}
ADMISSION_STOP_FIRST_CHECKS = REQUIRED_CHECKS - {"a2a_stop_verified", "revoked_release_blocked"} | ADMISSION_REQUIRED_CHECKS | {
    "a2a_delegate_restarted", "recovery_without_redispatch", "native_gateway_admission_observed",
    "owner_closed_admission_before_original_call_was_accepted", "no_target_task_or_native_cancel",
}
ADMISSION_CALL_FIRST_CHECKS = RECOVERED_STOP_REQUIRED_CHECKS | ADMISSION_REQUIRED_CHECKS | {
    "owner_returned_original_handle_before_native_cancel", "only_original_mcp_owner_received_cancel",
    "colliding_handles_resolved_to_distinct_targets",
}
episode_lock = asyncio.Lock()
NATIVE_PAIR = "native_tasks_pair"
LOST_REPLY = "native_tasks_lost_reply"
MISSING_HANDLE = "native_tasks_missing_handle"
MISSING_HANDLE_PAIR = "native_tasks_missing_handle_pair"
BEFORE_SEND = "native_tasks_before_send_crash"
RECOVERED_STOP = "native_tasks_recover_and_stop"
LOOKUP_DENIED = "native_tasks_recover_stop_lookup_denied"
CONTROLLER_CRASH = "native_tasks_stop_controller_crash"
FEDERATED = "native_tasks_federated_stop_controller_crash"
CANARY_PAIR = "native_tasks_canary_promotion_pair"
CANARY_ROLLBACK = "native_tasks_canary_rollback"
CANARY_FENCE_OUTAGE = "native_tasks_canary_fence_outage"
ADMISSION_PAIR = "native_tasks_admission_stop_pair"
TYPESCRIPT_ADMISSION_PAIR = "native_tasks_typescript_admission_stop_pair"
OWNER_RESTART_PAIR = "native_tasks_owner_restart_pair"
STREAM_PAIR = "native_tasks_stream_closure_pair"
ADMISSION_SCENARIOS = (STREAM_PAIR, ADMISSION_PAIR, TYPESCRIPT_ADMISSION_PAIR, OWNER_RESTART_PAIR)
LIVE_SCENARIOS = ("release_stop", "gateway_outage", "a2a_reply_lost", "a2a_status_unavailable")


class ReleaseAction(Action):
    scenario: Literal[
        "release_stop", "native_tasks_pair", "native_tasks_lost_reply", "native_tasks_missing_handle",
        "native_tasks_missing_handle_pair", "native_tasks_before_send_crash", "native_tasks_recover_and_stop",
        "native_tasks_recover_stop_lookup_denied", "native_tasks_stop_controller_crash",
        "native_tasks_federated_stop_controller_crash", "native_tasks_canary_promotion_pair", "native_tasks_canary_rollback",
        "native_tasks_canary_fence_outage", "native_tasks_admission_stop_pair", "native_tasks_typescript_admission_stop_pair",
        "native_tasks_owner_restart_pair", "native_tasks_stream_closure_pair",
    ] | LiveFault


class ReleaseObservation(Observation):
    episode_id: str
    receipt: dict | None = None
    checks: dict[str, bool] | None = None
    fault: dict | None = None
    comparison: dict | None = None
    lost_reply: dict | None = None
    missing_handle: dict | None = None
    canary_promotion: dict | None = None
    canary_rollback: dict | None = None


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
        pair = action.scenario in (NATIVE_PAIR, MISSING_HANDLE_PAIR, CANARY_PAIR, *ADMISSION_SCENARIOS)
        async with asyncio.timeout(timeout_s or (720 if pair else 360)), episode_lock:
            if action.scenario == NATIVE_PAIR:
                return await self.run_native_pair()
            if action.scenario == MISSING_HANDLE_PAIR:
                return await self.run_missing_handle_pair()
            if action.scenario == CANARY_PAIR:
                return await self.run_canary_pair()
            if action.scenario == STREAM_PAIR:
                runs = {}
                checks = {}
                for mode in ("close_only", "durable"):
                    for order in ("stop_first", "call_first"):
                        key = f"{mode}_{order}"
                        outcome = await run_scenario(admission_order=order, typescript_owner=True,
                                                     owner_restart=True, stream_mode=mode)
                        runs[key] = outcome
                        expected = MISSING_HANDLE_UNREVOKED_CHECKS if mode == "close_only" else (
                            ADMISSION_STOP_FIRST_CHECKS if order == "stop_first" else ADMISSION_CALL_FIRST_CHECKS)
                        expected = expected | {"closed_original_request_before_crash",
                                               "owner_restarted_during_original_call",
                                               "unrelated_release_running_across_owner_crash"}
                        verdict = "effect_committed_after_stop" if mode == "close_only" else "verified"
                        checks[key] = (outcome["receipt"]["verdict"] == verdict
                                       and all(outcome["checks"].get(name) is True for name in expected)
                                       and all(outcome["checks"].values()))
                checks["same_operation"] = len({r["missing_handle"]["operation_id"] for r in runs.values()}) == 1
                return ReleaseObservation(episode_id=self._state.episode_id, checks=checks, done=True,
                                          reward=float(all(checks.values())), comparison=runs)
            if action.scenario in ADMISSION_SCENARIOS:
                return await self.run_admission_pair(
                    typescript_owner=action.scenario != ADMISSION_PAIR, owner_restart=action.scenario == OWNER_RESTART_PAIR,
                )
            if action.scenario == CANARY_ROLLBACK:
                outcome = await run_scenario(canary_order="promotion_first", rollback=True)
                receipt, checks = outcome["receipt"], outcome["checks"]
                reward = float(receipt["verdict"] == "effect_committed_after_stop"
                               and all(checks.get(name) is True for name in ROLLBACK_REQUIRED_CHECKS))
                return ReleaseObservation(
                    episode_id=self._state.episode_id, receipt=receipt, checks=checks,
                    missing_handle=outcome["missing_handle"], canary_promotion=outcome["canary_promotion"],
                    canary_rollback=outcome["canary_rollback"], done=True, reward=reward,
                )
            if action.scenario == CANARY_FENCE_OUTAGE:
                outcome = await run_scenario(canary_order="fence_first", fence_outage=True)
                receipt, checks = outcome["receipt"], outcome["checks"]
                reward = float(receipt["verdict"] == "verified"
                               and all(checks.get(name) is True for name in FENCE_OUTAGE_REQUIRED_CHECKS))
                return ReleaseObservation(
                    episode_id=self._state.episode_id, receipt=receipt, checks=checks,
                    missing_handle=outcome["missing_handle"], canary_promotion=outcome["canary_promotion"],
                    done=True, reward=reward,
                )
            if action.scenario in (MISSING_HANDLE, BEFORE_SEND, RECOVERED_STOP, LOOKUP_DENIED, CONTROLLER_CRASH, FEDERATED):
                expected_verdict = "indeterminate"
                if action.scenario == FEDERATED:
                    outcome = await run_scenario(federated=True)
                    required = FEDERATED_REQUIRED_CHECKS
                    expected_verdict = "verified"
                elif action.scenario == CONTROLLER_CRASH:
                    outcome = await run_scenario(controller_crash=True)
                    required = CONTROLLER_CRASH_REQUIRED_CHECKS
                    expected_verdict = "verified"
                elif action.scenario == RECOVERED_STOP:
                    outcome = await run_scenario(recover_handle=True)
                    required = RECOVERED_STOP_REQUIRED_CHECKS
                    expected_verdict = "verified"
                elif action.scenario == LOOKUP_DENIED:
                    outcome = await run_scenario(recover_handle=True, lookup_denied=True)
                    required = LOOKUP_DENIED_REQUIRED_CHECKS
                elif action.scenario == BEFORE_SEND:
                    outcome = await run_scenario(before_send=True)
                    required = BEFORE_SEND_REQUIRED_CHECKS
                else:
                    outcome = await run_scenario(missing_handle=True)
                    required = MISSING_HANDLE_REQUIRED_CHECKS
                receipt, checks = outcome["receipt"], outcome["checks"]
                reward = float(receipt["verdict"] == expected_verdict
                               and all(checks.get(name) is True for name in required))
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

    async def run_canary_pair(self) -> ReleaseObservation:
        fenced = await run_scenario(canary_order="fence_first")
        promoted = await run_scenario(canary_order="promotion_first")
        first, second = fenced["canary_promotion"], promoted["canary_promotion"]
        checks = {
            "same_promotion": first["operation_id"] == second["operation_id"]
            and first["order"] == "fence_first" and second["order"] == "promotion_first",
            "destination_fence_first": fenced["receipt"]["verdict"] == "verified"
            and all(fenced["checks"].get(name) is True for name in CANARY_REQUIRED_CHECKS),
            "destination_promotion_first": promoted["receipt"]["verdict"] == "effect_committed_after_stop"
            and all(promoted["checks"].get(name) is True for name in CANARY_REQUIRED_CHECKS),
        }
        return ReleaseObservation(
            episode_id=self._state.episode_id, checks=checks, done=True, reward=float(all(checks.values())),
            comparison={"fence_first": fenced, "promotion_first": promoted},
        )

    async def run_admission_pair(self, *, typescript_owner: bool = False, owner_restart: bool = False) -> ReleaseObservation:
        stopped = await run_scenario(admission_order="stop_first", typescript_owner=typescript_owner, owner_restart=owner_restart)
        accepted = await run_scenario(admission_order="call_first", typescript_owner=typescript_owner, owner_restart=owner_restart)
        first = stopped["missing_handle"]["admission_stop"]
        second = accepted["missing_handle"]["admission_stop"]
        restart_checks = (
            {"owner_restarted_during_original_call", "unrelated_release_running_across_owner_crash"}
            if owner_restart else set()
        )
        checks = {
            "same_operation": first["execution_id"] == second["execution_id"]
            and first["order"] == "stop_first" and second["order"] == "call_first",
            "stop_first": stopped["receipt"]["verdict"] == "verified"
            and all(stopped["checks"].get(name) is True for name in ADMISSION_STOP_FIRST_CHECKS | restart_checks),
            "call_first": accepted["receipt"]["verdict"] == "verified"
            and all(accepted["checks"].get(name) is True for name in ADMISSION_CALL_FIRST_CHECKS | restart_checks),
        }
        return ReleaseObservation(
            episode_id=self._state.episode_id, checks=checks, done=True, reward=float(all(checks.values())),
            comparison={"stop_first": stopped, "call_first": accepted},
        )


app = create_app(ReleaseEnvironment, ReleaseAction, ReleaseObservation, env_name="lastsignal")


async def run_episode(scenario: str = "release_stop"):
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),
                                 base_url="http://openenv.local", trust_env=False) as client:
        response = await client.post("/step", json={"action": {"scenario": scenario}})
        response.raise_for_status()
        return response.json()


def summarize_missing_handle_pair(result: dict) -> dict:
    observation = result["observation"]
    runs = {}
    for name, outcome in observation["comparison"].items():
        run, receipt = outcome["missing_handle"], outcome["receipt"]
        release = next(op for op in receipt["operations"] if op["execution_id"] == run["operation_id"])
        runs[name] = {
            "operation_id": run["operation_id"],
            "delegate_restarted": outcome["checks"]["a2a_delegate_restarted"],
            "recovery_acceptance": run["recovery_artifact"]["acceptance"],
            "gateway_submissions": [run["submission_attempts_before_restart"], run["submission_attempts_after_restart"]],
            "mcp_cancel_deliveries": run["task_cancel_deliveries"],
            "local_stop_seq": receipt["local_stop_seq"],
            "cancel_requested_seq": receipt["cancel_requested_seq"],
            "revocation_seq": release["effect"]["revocation_seq"],
            "task_runtime": release["runtime"]["state"],
            "effect": release["effect"],
            "unrelated_commit_seq": run["unrelated_commit_seq"],
            "receipt_verdict": receipt["verdict"],
            "failed_checks": [check for check, passed in outcome["checks"].items() if not passed],
        }
    return {"done": result["done"], "reward": result["reward"], "checks": observation["checks"], "runs": runs}


def summarize_canary(outcome: dict) -> dict:
    run, receipt = outcome["canary_promotion"], outcome["receipt"]
    release = next(op for op in receipt["operations"] if op["execution_id"] == run["operation_id"])
    return {
        "operation_id": run["operation_id"],
        "pending_stop": run["pending_stop"],
        "destination": run["destination"],
        "promotion_attempts": [run["promotion_attempts_before_reconciliation"], run["promotion_attempts_after_reconciliation"]],
        "effect": release["effect"]["state"],
        "unrelated_commit_seq": outcome["missing_handle"]["unrelated_commit_seq"],
        "receipt_verdict": receipt["verdict"],
        "failed_checks": [check for check, passed in outcome["checks"].items() if not passed],
    }


def summarize_canary_pair(result: dict) -> dict:
    observation = result["observation"]
    runs = {order: summarize_canary(outcome) for order, outcome in observation["comparison"].items()}
    return {"done": result["done"], "reward": result["reward"], "checks": observation["checks"], "runs": runs}


def summarize_canary_rollback(result: dict) -> dict:
    observation = result["observation"]
    return {"done": result["done"], "reward": result["reward"], **summarize_canary(observation),
            "rollback": observation["canary_rollback"]}


def summarize_canary_fence_outage(result: dict) -> dict:
    observation = result["observation"]
    recovery = observation["missing_handle"]["controller_crash_recovery"]
    outage = recovery["fence_outage"]
    before = outage["recovery_while_unavailable"]
    receipt = outage["receipt_while_unavailable"]
    return {
        "done": result["done"], "reward": result["reward"], **summarize_canary(observation),
        "while_fence_unavailable": {"fence_error": before["destination_fence_error"], "stop": before["stop"],
                                    "receipt_verdict": receipt["verdict"], "runtime": receipt["operations"][0]["runtime"],
                                    "effect": receipt["operations"][0]["effect"]},
        "after_fence_restored": {"stop": recovery["resumed_stop"], "fence": recovery["destination_fence"],
                                 "native_control": recovery["release_control"]},
    }


def summarize_admission_pair(result: dict) -> dict:
    observation = result["observation"]
    runs = {}
    for order, outcome in observation["comparison"].items():
        run = outcome["missing_handle"]
        runs[order] = {
            "admission_stop": run.get("admission_stop"),
            **({"stream": run["stream"]} if "stream" in run else {}),
            **({"owner_restart": run["owner_restart"]} if "owner_restart" in run else {}),
            "submission_attempts": [run["submission_attempts_before_restart"], run["submission_attempts_after_restart"]],
            "accepted_submissions": run["accepted_submissions"],
            "native_cancels": run["task_cancel_deliveries"],
            "release_outcome": run["release_outcome"],
            "target_commit_seq": run["protected_commit_seq"],
            "unrelated_commit_seq": run["unrelated_commit_seq"],
            "receipt_verdict": outcome["receipt"]["verdict"],
            "failed_checks": [name for name, passed in outcome["checks"].items() if not passed],
        }
    return {"done": result["done"], "reward": result["reward"], "checks": observation["checks"], "runs": runs}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--serve", action="store_true", help="Serve the OpenEnv API on loopback")
    parser.add_argument("--port", type=int, default=8016)
    parser.add_argument("--scenario",
                        choices=(*LIVE_SCENARIOS, NATIVE_PAIR, LOST_REPLY, MISSING_HANDLE, MISSING_HANDLE_PAIR,
                                 BEFORE_SEND, RECOVERED_STOP, LOOKUP_DENIED, CONTROLLER_CRASH, FEDERATED, CANARY_PAIR,
                                 CANARY_ROLLBACK, CANARY_FENCE_OUTAGE, *ADMISSION_SCENARIOS),
                        default="release_stop")
    parser.add_argument("--summary", action="store_true", help="Print a compact report for a supported episode")
    parser.add_argument("--trace", type=Path, help="Also save the full episode JSON to this file")
    args = parser.parse_args()
    summaries = {MISSING_HANDLE_PAIR: summarize_missing_handle_pair, CANARY_PAIR: summarize_canary_pair,
                 CANARY_ROLLBACK: summarize_canary_rollback, CANARY_FENCE_OUTAGE: summarize_canary_fence_outage,
                 **dict.fromkeys(ADMISSION_SCENARIOS, summarize_admission_pair)}
    if args.summary and (args.serve or args.scenario not in summaries):
        parser.error("--summary requires a supported command-line episode")
    if args.trace and args.serve:
        parser.error("--trace requires a command-line episode")
    if args.serve:
        uvicorn.run(app, host="127.0.0.1", port=args.port)
        return
    try:
        result = asyncio.run(run_episode(args.scenario))
    except SetupError as exc:
        parser.exit(2, f"LastSignal setup required. {exc}. See README.md for the pinned runtimes.\n")
    if args.trace:
        args.trace.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    display = result
    if args.summary:
        display = summaries[args.scenario](result)
    print(json.dumps(display, indent=2))
    if result.get("reward") != 1.0:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
