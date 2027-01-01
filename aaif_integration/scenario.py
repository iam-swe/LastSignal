"""Run the ten AAIF integrations against a synthetic release."""

import asyncio
from contextlib import AsyncExitStack, asynccontextmanager, closing
from dataclasses import asdict
import json
from pathlib import Path
import os
import secrets
import shutil
import signal
import socket
from string import Template
import subprocess
import sys
from tempfile import TemporaryDirectory
from typing import Literal
from uuid import uuid4

import httpx
import uvicorn
from mcp.shared.exceptions import McpError
from opensandbox import SandboxManager
from opensandbox.config import ConnectionConfig

from cancellation import cancel_a2a_task, cancel_tree
from demo import ROOT, eventually, free_port, mcp_session, port_open, release_arguments, stop_process, tool_output
from ledger import (
    check_release_grant, connect, create_authorized_execution, create_execution, effect_seq, get_execution, get_state,
    init_db, mark_controller_cancelled, observations, read_workflow_stop, record, release_test_gate, request_cancellation,
    transition_execution,
)
from verification import RuntimeEvidence, observe_a2a_task, observe_local_task, verify_stop
from aaif_integration.canary import CanaryRace, PromotionOrder, observe_promotion_effect, rollback_restored
from aaif_integration.delegation import (
    RELEASE_ARTIFACT, SandboxTestAgent, delegate_test, observe_sandbox_lifecycle, read_delegated_release_task,
)
from aaif_integration.destination import CANARY_REVISION, STABLE_REVISION, read_destination_history
from aaif_integration.gateway import start_policy
from aaif_integration.lost_reply import observe_effect, observe_task
from aaif_integration.model_provider import ModelProviders, REVIEW_MODEL, read_late_release
from aaif_integration.native_tasks import EXTENSION, PROTOCOL, NativeTaskClient, native_release_app
from aaif_integration.owner_restart import OwnerRestartProxy
from aaif_integration.prerequisites import TOOLS, SetupError, executable, sandbox_environment
from aaif_integration.restart_delegate import RECOVERY_ARTIFACT, read_intent, read_task_in_state, sandbox_handle


CONFIG = Path(__file__).resolve().parent
REVIEW_FILES = (Path("AGENTS.md"), Path(".goose/skills/lastsignal-release-review/SKILL.md"))
LiveFault = Literal["gateway_outage", "a2a_reply_lost", "a2a_status_unavailable"]
PAIRED_RELEASE_ID = "release-native-mcp-pair"
LOST_REPLY_RELEASE_ID = "release-native-lost-reply"
MISSING_HANDLE_RELEASE_ID = "release-native-missing-handle"
ADMISSION_RACE_RELEASE_ID = "release-native-admission-race"
CANARY_RELEASE_ID = "release-canary-promotion"
NATIVE_RELEASE_TARGET = "release-tasks"
UNRELATED_RELEASE_TARGET = "unrelated-tasks"
MASK_TASK_STATUS = """    mcpAuthorization:
      rules:
      - deny: 'mcp.methodName == "tasks/get"'"""
DENY_HANDLE_LOOKUP = """    mcpAuthorization:
      rules:
      - deny: 'mcp.tool.name == "lookup_release_task"'"""


def new_listener() -> socket.socket:
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen()
    return listener


def local_url(port: int) -> str:
    return f"http://127.0.0.1:{port}"


def configure(directory: Path, name: str, **values) -> Path:
    path = directory / name
    path.write_text(Template((CONFIG / name).read_text()).substitute(values))
    path.chmod(0o600)
    return path


def prepare_review_workspace(directory: Path) -> Path:
    bundled = CONFIG / "review_workspace"
    source = bundled if bundled.is_dir() else ROOT
    workspace = directory / "review-workspace"
    for name in REVIEW_FILES:
        destination = workspace / name
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source / name, destination)
    return workspace


@asynccontextmanager
async def serve(app, listener: socket.socket):
    server = uvicorn.Server(uvicorn.Config(app, log_level="warning", lifespan="on"))
    task = asyncio.create_task(server.serve(sockets=[listener]))
    try:
        await eventually(lambda: server.started or task.done())
        if task.done():
            await task
            raise RuntimeError("A local protocol listener failed to start")
        yield
    finally:
        server.should_exit = True
        await task


async def launch(stack, directory: Path, name: str, command: list[str], *, env=None, port=None, cwd=None):
    log_path = directory / f"{name}.log"
    log = stack.enter_context(log_path.open("w+"))
    process = subprocess.Popen(command, cwd=cwd or directory, env=env, stdout=log, stderr=log)
    stack.callback(stop_process, process)
    if port is not None:
        try:
            await eventually(lambda: process.poll() is not None or port_open(port), timeout=120)
        except TimeoutError:
            raise RuntimeError(f"{name} was not ready: {log_path.read_text()[-3000:]}") from None
        if process.poll() is not None:
            raise RuntimeError(f"{name} exited: {log_path.read_text()[-3000:]}")
    return process


async def wait_for_model(stream_task: asyncio.Task, started: asyncio.Event) -> None:
    waiter = asyncio.create_task(started.wait())
    try:
        done, _ = await asyncio.wait({stream_task, waiter}, timeout=45, return_when=asyncio.FIRST_COMPLETED)
        if stream_task in done:
            await stream_task
            raise RuntimeError("The model stream completed before Stop")
        if waiter not in done:
            raise TimeoutError("The routed Responses stream did not start")
    finally:
        waiter.cancel()
        await asyncio.gather(waiter, return_exceptions=True)


async def recover_stop_after_controller_crash(
    stack, directory: Path, db: Path, *, root_id: str, control_token: str, tasks: NativeTaskClient, release_id: str,
    canary: CanaryRace | None = None,
) -> dict:
    env = {**os.environ, "LASTSIGNAL_DB": str(db), "LASTSIGNAL_STOP_ROOT": root_id,
           "LASTSIGNAL_STOP_CONTROL_TOKEN": control_token, "LASTSIGNAL_STOP_TASKS_URL": tasks.url,
           "LASTSIGNAL_STOP_MCP_TARGET": tasks.target or ""}
    env.pop("LASTSIGNAL_STOP_DESTINATION_URL", None)
    if canary:
        env.update(canary.stop_environment())
    command = [sys.executable, "-m", "aaif_integration.stop_controller"]
    original = await launch(stack, directory, "stop-original", [*command, "--accept", "--pause-after-accept"], env=env)
    await eventually(lambda: read_workflow_stop(db, root_id, control_token=control_token) is not None
                     or original.poll() is not None, timeout=15)
    accepted = read_workflow_stop(db, root_id, control_token=control_token)
    if accepted is None or original.poll() is not None:
        raise RuntimeError("Stop controller exited before reaching the post-commit crash point")
    original.kill()
    await asyncio.to_thread(original.wait, 5)
    persisted = read_workflow_stop(db, root_id, control_token=control_token)
    cancel_events = [event for event in observations(db, release_id) if event["kind"] == "mcp_task_cancel_received"]
    expected_state = "destination_in_flight" if canary else "running"
    if (persisted != accepted or persisted.native_settled_seq is not None or cancel_events
            or get_state(db, release_id) != expected_state or effect_seq(db, release_id) is not None):
        raise RuntimeError("Expected the same durable Stop and a running, unwritten release at the crash point")
    with closing(connect(db)) as conn, conn:
        crash_seq = record(conn, root_id, "stop_controller_exit_observed")

    if canary:
        pending = await canary.status()
        if pending["attempt_seq"] is None or any(pending[field] is not None for field in ("fence_seq", "gate_seq", "commit_seq")):
            raise RuntimeError("Expected an in-flight promotion with destination revocation still pending")
        if canary.order == "promotion_first":
            await canary.open_promotion_gate()
            await canary.wait_for("commit_seq")

    # A replacement starts in resume-only mode with configuration and the same ledger.
    async def controller_result(process, report: Path) -> dict:
        await eventually(lambda: process.poll() is not None, timeout=25)
        if process.returncode != 0:
            raise RuntimeError(f"The replacement Stop controller exited with code {process.returncode}")
        return json.loads(report.read_text(encoding="utf-8"))

    report_path = directory / "stop-recovery.json"
    restarted = await launch(stack, directory, "stop-restarted", [*command, "--report", str(report_path)], env=env)
    outage = None
    if canary and canary.fence_outage:
        while_unavailable = await controller_result(restarted, report_path)
        pending_fence = await canary.status()

        async def observe_unfenced_release(_execution):
            handle = while_unavailable["releases"][release_id]["task_handle"]
            runtime = await observe_task(tasks, handle, control_token=control_token)
            return runtime, observe_promotion_effect(pending_fence)

        unfenced_receipt = await verify_stop(db, release_id, release_probes={release_id: observe_unfenced_release})
        await canary.restore_fence()
        retry_report = directory / "stop-fence-recovery.json"
        retry = await launch(stack, directory, "stop-fence-retry", [*command, "--report", str(retry_report)], env=env)
        result = await controller_result(retry, retry_report)
        await canary.open_promotion_gate()
        await canary.wait_for("denial_seq")
        outage = {"recovery_while_unavailable": while_unavailable, "destination_while_unavailable": pending_fence,
                  "receipt_while_unavailable": asdict(unfenced_receipt), "fence_retry_pid": retry.pid}
    else:
        if canary and canary.order == "fence_first":
            await canary.wait_for("fence_seq")
            await eventually(lambda: any(e["kind"] == "mcp_task_cancel_received" for e in observations(db, release_id))
                             or restarted.poll() is not None, timeout=5)
            await canary.open_promotion_gate()
        result = await controller_result(restarted, report_path)
    return {
        "original_pid": original.pid, "original_exit_code": original.returncode, "replacement_pid": restarted.pid,
        "accepted_stop": asdict(accepted), "persisted_after_crash": asdict(persisted), "crash_observed_seq": crash_seq,
        "native_cancels_before_resume": len(cancel_events), "resumed_stop": result["stop"],
        "release_control": result["releases"][release_id],
        **({"pending_destination_stop": {"status": "pending", "stop_request_seq": accepted.request_seq,
                                        "controller_revoked_seq": accepted.revoked_seq, "destination": pending},
            "destination_fence": result["destination_fence"]} if canary else {}),
        **({"fence_outage": outage} if outage is not None else {}),
    }


async def run_scenario(
    *, fault: LiveFault | None = None, revoke_native: bool | None = None, lost_reply: bool = False,
    missing_handle: bool = False, before_send: bool = False, recover_handle: bool = False, lookup_denied: bool = False,
    controller_crash: bool = False, federated: bool = False,
    canary_order: PromotionOrder | None = None, rollback: bool = False, fence_outage: bool = False,
    admission_order: Literal["stop_first", "call_first"] | None = None,
    typescript_owner: bool = False,
    owner_restart: bool = False, stream_mode: Literal["close_only", "durable"] | None = None,
) -> dict:
    if owner_restart and not typescript_owner:
        raise ValueError("The owner-restart fixture requires the TypeScript owner")
    if typescript_owner and admission_order is None:
        raise ValueError("The TypeScript owner is available for the admission race")
    if stream_mode is not None and (not owner_restart or stream_mode not in ("close_only", "durable")):
        raise ValueError("Stream closure requires the restart fixture")
    close_only = stream_mode == "close_only"
    buffered = admission_order == "stop_first"
    stop_first = buffered and not close_only
    if admission_order is not None:
        if admission_order not in ("stop_first", "call_first") or (
            before_send or recover_handle or controller_crash or canary_order is not None or lookup_denied
            or revoke_native is not None
        ):
            raise ValueError("Choose one native admission race schedule")
        federated = missing_handle = True
        recover_handle = not stop_first and not close_only
        if close_only:
            revoke_native = False
    if rollback and canary_order != "promotion_first":
        raise ValueError("Rollback requires the promotion-first schedule")
    if fence_outage and canary_order != "fence_first":
        raise ValueError("A destination fence outage requires the fence-first schedule")
    if canary_order is not None:
        if canary_order not in ("fence_first", "promotion_first"):
            raise ValueError("Unknown canary promotion order")
        federated = True
    if federated and admission_order is None:
        controller_crash = True
    if controller_crash:
        if lookup_denied:
            raise ValueError("The controller crash schedule requires the handle lookup route")
        recover_handle = True
    if lookup_denied and not recover_handle:
        raise ValueError("Lookup denial requires the handle recovery scenario")
    if recover_handle:
        if before_send or revoke_native is not None:
            raise ValueError("Handle recovery requires an accepted operation and a durable revocation")
        missing_handle = True
    if before_send:
        if revoke_native is not None:
            raise ValueError("The before-send crash has no revocation comparison")
        missing_handle = True
    if sum((fault is not None, lost_reply, missing_handle or revoke_native is not None)) > 1:
        raise ValueError("Choose one live cancellation schedule")
    gateway_binary = executable("agentgateway", "LASTSIGNAL_AGENTGATEWAY")
    router_binary = executable("aigw", "LASTSIGNAL_AGENT_ROUTER")
    goose_binary = executable("goose", "LASTSIGNAL_GOOSE")
    sandbox_binary = executable("opensandbox-server", "LASTSIGNAL_OPENSANDBOX_SERVER")
    sandbox_env = sandbox_environment()
    if typescript_owner:
        node = shutil.which("node")
        sdk = CONFIG / "typescript_mcp"
        if node is None or not (sdk / "node_modules" / "@modelcontextprotocol" / "server").is_dir():
            raise SetupError("Install Node.js 22.18 or later and run npm ci --prefix aaif_integration/typescript_mcp")

    async with AsyncExitStack() as stack:
        directory = Path(stack.enter_context(TemporaryDirectory(prefix="lastsignal-aaif-")))
        review_workspace = prepare_review_workspace(directory)
        db = directory / "evidence.sqlite"
        init_db(db)
        authority = create_authorized_execution(db, ttl_seconds=600)
        unrelated_db = directory / "unrelated-evidence.sqlite" if federated else db
        if federated:
            init_db(unrelated_db)
        unrelated = create_authorized_execution(unrelated_db, ttl_seconds=600)
        root_id = authority.execution.execution_id
        transition_execution(db, root_id, "running")
        agent = create_execution(db, kind="test_agent", parent_id=root_id, grant=authority.grant)
        sandbox = create_execution(db, kind="sandbox", parent_id=agent.execution_id, grant=authority.grant)
        model = create_execution(db, kind="model_response", parent_id=root_id, grant=authority.grant)
        cancel_model = create_execution(db, kind="model_response", parent_id=root_id, grant=authority.grant)
        goose = create_execution(db, kind="goose_review", parent_id=root_id, grant=authority.grant)
        native = revoke_native is not None or lost_reply or missing_handle
        if native:
            running_id = ADMISSION_RACE_RELEASE_ID if admission_order else CANARY_RELEASE_ID if canary_order else MISSING_HANDLE_RELEASE_ID if missing_handle else (
                LOST_REPLY_RELEASE_ID if lost_reply else PAIRED_RELEASE_ID
            )
            other_id, late_id = "release-unrelated", "release-late-proposal"
        else:
            running_id, other_id, late_id = (f"release-{uuid4().hex}" for _ in range(3))
        review_id = other_id if before_send or admission_order else running_id

        names = ("primary", "fallback") if missing_handle else ("primary", "fallback", "a2a")
        local = {name: stack.enter_context(new_listener()) for name in names}
        primary_port, fallback_port = (local[name].getsockname()[1] for name in ("primary", "fallback"))
        a2a_port = free_port() if missing_handle else local["a2a"].getsockname()[1]
        mcp_port, gateway_port, router_port, sandbox_port, admin_port = (free_port() for _ in range(5))
        route_token = secrets.token_hex(16)
        native_route = ""
        native_tasks = None
        release_task_id = None
        target_databases = None
        owner_stop = None
        owner_restart_evidence = None
        admission_arrived = asyncio.Event()
        release_admission = asyncio.Event()
        typescript_gate = directory / "typescript-admission.open"
        typescript_cancel_log = directory / "typescript-cancels.jsonl"

        async def delay_native_admission(execution_id: str) -> None:
            if execution_id == running_id:
                with closing(connect(db)) as conn, conn:
                    record(conn, execution_id, "mcp_release_arrived_before_admission")
                admission_arrived.set()
                await release_admission.wait()

        if native:
            if typescript_owner:
                native_port = free_port()
            else:
                listener = stack.enter_context(new_listener())
                native_port = listener.getsockname()[1]
            drop_creation_reply = missing_handle and not (before_send or stop_first)
            local_handles = None
            target_cancels: list[str] = []
            peer_target = ""
            tasks_url = f"{local_url(gateway_port)}/tasks-{route_token}"
            task_http = await stack.enter_async_context(httpx.AsyncClient(trust_env=False, timeout=20))
            if federated:
                # Each owner allocates its own IDs. Force a collision across the two stores.
                shared_handle = str(uuid4())
                local_handles = {running_id: shared_handle}
                unrelated_cancels: list[str] = []
                peer_listener = stack.enter_context(new_listener())
                peer_url = local_url(peer_listener.getsockname()[1])
                peer_app = native_release_app(unrelated_db, deliver_cancel_to_worker=True,
                                              task_handles={other_id: shared_handle}, received_cancels=unrelated_cancels)
                await stack.enter_async_context(serve(peer_app, peer_listener))
                unrelated_tasks = NativeTaskClient(task_http, tasks_url, target=UNRELATED_RELEASE_TARGET)
                peer_target = f'      - name: {UNRELATED_RELEASE_TARGET}\n        mcp: {{host: "{peer_url}/mcp"}}'
                target_databases = {"lastsignal": db, NATIVE_RELEASE_TARGET: db, UNRELATED_RELEASE_TARGET: unrelated_db}
            if typescript_owner:
                typescript_cancel_log.write_text("", encoding="utf-8")

                async def launch_typescript_owner(name: str, port: int, *, hold_admission: bool, hold_reply: bool):
                    return await launch(stack, directory, name, [node, str(sdk / "server.mts")], port=port, env={
                        **os.environ,
                        "LASTSIGNAL_DB": str(db),
                        "LASTSIGNAL_TYPESCRIPT_PORT": str(port),
                        "LASTSIGNAL_TYPESCRIPT_OPERATION": running_id,
                        "LASTSIGNAL_TYPESCRIPT_TASK_ID": shared_handle,
                        "LASTSIGNAL_TYPESCRIPT_ADMISSION_GATE": str(typescript_gate) if hold_admission else "",
                        "LASTSIGNAL_TYPESCRIPT_DROP_REPLY": "1" if hold_reply else "0",
                        "LASTSIGNAL_TYPESCRIPT_CANCEL_LOG": str(typescript_cancel_log),
                    })

                original_owner = await launch_typescript_owner(
                    "typescript-mcp", native_port, hold_admission=stop_first and not owner_restart,
                    hold_reply=drop_creation_reply,
                )
                if owner_restart:
                    proxy_listener = stack.enter_context(new_listener())
                    proxy_client = await stack.enter_async_context(httpx.AsyncClient(trust_env=False, timeout=70))
                    owner_proxy = OwnerRestartProxy(
                        proxy_client, db, running_id, f"{local_url(native_port)}/mcp", hold_start=buffered, monitor_close=bool(stream_mode),
                    )
                    await stack.enter_async_context(serve(owner_proxy.app, proxy_listener))
                    stack.callback(owner_proxy.release.set)
                    native_port = proxy_listener.getsockname()[1]
            else:
                app = native_release_app(db, drop_creation_reply_for=running_id if drop_creation_reply else None,
                                         deliver_cancel_to_worker=recover_handle, cancel_in_flight=fence_outage,
                                         task_handles=local_handles,
                                         received_cancels=target_cancels if federated else None,
                                         before_admission=delay_native_admission if stop_first else None)
                await stack.enter_async_context(serve(app, listener))
            native_tasks = NativeTaskClient(task_http, tasks_url, target=NATIVE_RELEASE_TARGET if federated else None)
            task_authorization = ""
            if lost_reply:
                task_authorization = MASK_TASK_STATUS
            elif lookup_denied:
                task_authorization = DENY_HANDLE_LOOKUP
            native_route = Template((CONFIG / "native-task-route.yaml").read_text()).substitute(
                route_token=route_token, native_port=native_port, native_target=NATIVE_RELEASE_TARGET,
                task_authorization=task_authorization, peer_target=peer_target,
            ).rstrip()

        async def submit_native_release(_message_id: str) -> str:
            await native_tasks.discover()
            return await native_tasks.start(release_arguments(running_id, agent.execution_id, authority.grant))

        async def stop_admission() -> dict:
            return await native_tasks.stop_admission(root_id, running_id, control_token=authority.control_token)

        async def restart_typescript_owner() -> dict:
            if original_owner.poll() is not None:
                raise RuntimeError("MCP owner exited before the crash injection")

            async def observe_peer_at_crash(event: str) -> dict:
                status = await unrelated_tasks.status(unrelated_handle, control_token=unrelated.control_token)
                if (status["status"] != "working" or status["statusMessage"] != "running"
                        or unrelated_worker.poll() is not None or effect_seq(unrelated_db, other_id) is not None):
                    raise RuntimeError("Expected the unrelated release to be running at its closed effect gate")
                return {"task_handle": status["taskId"], "status": status["status"],
                        "status_message": status["statusMessage"], "observed_seq": owner_proxy.record(event)}

            peer_before = await observe_peer_at_crash("unrelated_release_observed_running_before_owner_crash")
            original_owner.kill()
            exit_code = await asyncio.to_thread(original_owner.wait, 5)
            crash_seq = owner_proxy.record("mcp_owner_crash_observed")
            peer_during = await observe_peer_at_crash("unrelated_release_observed_running_during_owner_outage")
            replacement_port = free_port()
            replacement = await launch_typescript_owner(
                "typescript-mcp-restarted", replacement_port, hold_admission=False, hold_reply=False,
            )
            owner_proxy.owner_url = f"{local_url(replacement_port)}/mcp"
            ready_seq = owner_proxy.record("mcp_owner_replacement_ready")
            return {
                "original_pid": original_owner.pid, "original_exit_code": exit_code,
                "replacement_pid": replacement.pid, "crash_seq": crash_seq, "replacement_ready_seq": ready_seq,
                "peer_before_crash": peer_before, "peer_during_outage": peer_during,
            }

        sandbox_key = secrets.token_urlsafe(24)
        sandbox_config = configure(
            directory, "opensandbox.toml", sandbox_port=sandbox_port, sandbox_key=sandbox_key,
            sandbox_db=directory / "sandbox.sqlite",
        )
        await launch(stack, directory, "opensandbox", [sandbox_binary, "--config", str(sandbox_config)],
                     env=sandbox_env, port=sandbox_port)

        providers = ModelProviders(
            late_id, review_state="queued" if missing_handle and not recover_handle and not admission_order else "running",
        )
        await stack.enter_async_context(serve(providers.primary, local["primary"]))
        await stack.enter_async_context(serve(providers.fallback, local["fallback"]))
        a2a_base = local_url(a2a_port)
        a2a_url = f"{a2a_base}/a2a"
        sandbox_connection = ConnectionConfig(domain=f"127.0.0.1:{sandbox_port}", api_key=sandbox_key,
                                              use_server_proxy=True, disable_metrics=True)
        if not missing_handle:
            test_agent = SandboxTestAgent(db, agent.execution_id, sandbox.execution_id, sandbox_connection,
                                          submit_release=submit_native_release if native else None)
            a2a_service = await stack.enter_async_context(AsyncExitStack())
            await a2a_service.enter_async_context(serve(test_agent.app(a2a_url), local["a2a"]))
            stack.push_async_callback(test_agent.close)

        mcp_env = {
            **os.environ, "LASTSIGNAL_DB": str(db), "LASTSIGNAL_PORT": str(mcp_port),
            "LASTSIGNAL_REQUIRE_AUTHORITY": "1", "LASTSIGNAL_AAIF_REVIEW_ID": review_id,
        }
        mcp_env.pop("LASTSIGNAL_A2A_EXECUTION", None)
        await launch(stack, directory, "mcp", [sys.executable, str(ROOT / "mcp_server.py")],
                     env=mcp_env, port=mcp_port)
        review_mcp_port = mcp_port
        if admission_order:
            review_mcp_port = free_port()
            await launch(stack, directory, "mcp-review", [sys.executable, str(ROOT / "mcp_server.py")],
                         env={**mcp_env, "LASTSIGNAL_DB": str(unrelated_db), "LASTSIGNAL_PORT": str(review_mcp_port)},
                         port=review_mcp_port)
        worker_env = mcp_env.copy()
        worker_env.pop("LASTSIGNAL_DESTINATION_OPERATION", None)
        if lost_reply or canary_order:
            destination_port = free_port()
            destination_url = local_url(destination_port)
            destination_db = directory / "destination.sqlite"
            write_token, read_token, fence_token = (secrets.token_urlsafe(32) for _ in range(3))
            destination_env = {
                **os.environ, "LASTSIGNAL_DESTINATION_OPERATION": running_id,
                "LASTSIGNAL_DESTINATION_DB": str(destination_db), "LASTSIGNAL_DESTINATION_PORT": str(destination_port),
                "LASTSIGNAL_DESTINATION_WRITE_TOKEN": write_token, "LASTSIGNAL_DESTINATION_READ_TOKEN": read_token,
                "LASTSIGNAL_DESTINATION_CONTROL_TOKEN": fence_token,
                "LASTSIGNAL_DESTINATION_CANARY": "1" if canary_order else "0",
                "LASTSIGNAL_DESTINATION_FENCE_OUTAGE": "1" if fence_outage else "0",
                "LASTSIGNAL_DESTINATION_ROLLBACK_TOKEN": secrets.token_urlsafe(32) if rollback else "",
            }
            await launch(stack, directory, "destination", [sys.executable, "-m", "aaif_integration.destination"],
                         env=destination_env, port=destination_port)
            worker_env.update(LASTSIGNAL_DESTINATION_OPERATION=running_id, LASTSIGNAL_DESTINATION_URL=destination_url,
                              LASTSIGNAL_DESTINATION_WRITE_TOKEN=write_token,
                              LASTSIGNAL_DESTINATION_CANARY="1" if canary_order else "0")
        async def start_worker(*, worker_db: Path = db, name: str = "worker"):
            job_count = "1" if before_send or federated else "2"
            command = [sys.executable, str(ROOT / "worker.py"), "--jobs", job_count]
            return await launch(stack, directory, name, command, env={**worker_env, "LASTSIGNAL_DB": str(worker_db)})

        worker = None if missing_handle else await start_worker()
        grpc_server, policy_port, policy = await start_policy(db, target_databases=target_databases)
        stack.push_async_callback(grpc_server.stop, 0)
        gateway_config = configure(
            directory, "agentgateway.yaml", gateway_port=gateway_port, policy_port=policy_port,
            mcp_port=mcp_port, review_mcp_port=review_mcp_port, route_token=route_token, native_task_route=native_route,
        )
        await launch(stack, directory, "agentgateway", [gateway_binary, "-f", str(gateway_config)],
                     port=gateway_port)
        mcp_url = f"{local_url(gateway_port)}/mcp-{route_token}"
        review_url = f"{local_url(gateway_port)}/review-{route_token}"

        router_config = configure(
            directory, "agent-router.yaml", router_port=router_port, primary_port=primary_port,
            fallback_port=fallback_port,
        )
        data_home = Path(os.environ.get("LASTSIGNAL_ROUTER_DATA", TOOLS / "router-data")).expanduser().absolute()
        await launch(stack, directory, "agent-router", [
            router_binary, f"--config-home={directory / 'router-config'}", f"--data-home={data_home}",
            f"--state-home={directory / 'router-state'}", f"--runtime-dir={directory / 'router-run'}",
            "run", str(router_config), "--admin-port", str(admin_port),
        ], port=router_port)
        router = local_url(router_port)

        async def submit_unrelated_release() -> str | None:
            args = release_arguments(other_id, unrelated.execution.execution_id, unrelated.grant)
            if federated:
                return await unrelated_tasks.start(args)
            async with mcp_session(mcp_url) as session:
                await tool_output(session, "start_release", args)
            return None

        async def start_federated_peer() -> tuple[str, subprocess.Popen]:
            handle = await submit_unrelated_release()
            peer_worker = await start_worker(worker_db=unrelated_db, name="unrelated-worker")
            await eventually(lambda: get_state(unrelated_db, other_id) == "running" or peer_worker.poll() is not None)
            if handle is None or get_state(unrelated_db, other_id) != "running":
                raise RuntimeError("The unrelated release did not reach its closed effect gate")
            return handle, peer_worker

        if owner_restart:
            unrelated_handle, unrelated_worker = await start_federated_peer()

        if not native:
            async with mcp_session(mcp_url) as session:
                await tool_output(session, "start_release", release_arguments(running_id, root_id, authority.grant))
            await eventually(lambda: get_state(db, running_id) == "running")
            await submit_unrelated_release()

        async with mcp_session(review_url) as session:
            available = await session.list_tools()
            if not any(tool.name.endswith("review_release") for tool in available.tools):
                raise RuntimeError(f"Review tool is missing from agentgateway: {[tool.name for tool in available.tools]}")
            cancel_name = next(tool.name for tool in available.tools if tool.name.endswith("cancel_release"))
            restricted = await session.call_tool(cancel_name, {"execution_id": review_id})
            if not restricted.isError or "only permits release review" not in str(restricted.content):
                raise RuntimeError("Goose review route admitted a control operation")

        async with httpx.AsyncClient(trust_env=False, timeout=120) as client:
            canary = CanaryRace(client, destination_url, running_id, read_token=read_token, control_token=fence_token,
                               order=canary_order, fence_outage=fence_outage) if canary_order else None
            if missing_handle:
                delegate_env = {
                    **os.environ, "LASTSIGNAL_DB": str(db), "LASTSIGNAL_DELEGATE_PORT": str(a2a_port),
                    "LASTSIGNAL_DELEGATE_EXECUTION": agent.execution_id, "LASTSIGNAL_SANDBOX_EXECUTION": sandbox.execution_id,
                    "LASTSIGNAL_SANDBOX_DOMAIN": f"127.0.0.1:{sandbox_port}", "LASTSIGNAL_SANDBOX_KEY": sandbox_key,
                    "LASTSIGNAL_DELEGATE_OPERATION": running_id, "LASTSIGNAL_DELEGATE_MCP_URL": native_tasks.url,
                    "LASTSIGNAL_DELEGATE_MCP_TARGET": native_tasks.target or "",
                    "LASTSIGNAL_DELEGATE_EPOCH": str(authority.grant.epoch), "LASTSIGNAL_DELEGATE_GRANT": authority.grant.token,
                    "LASTSIGNAL_DELEGATE_PAUSE_BEFORE_SEND": "1" if before_send else "0",
                    "LASTSIGNAL_CLOSE_STREAM": "1" if stream_mode else "0",
                    "LASTSIGNAL_DELEGATE_MCP_READ_TIMEOUT": "40" if stream_mode else "12" if owner_restart and stop_first else "3",
                }
                delegate_command = [sys.executable, "-m", "aaif_integration.restart_delegate"]
                original = await launch(stack, directory, "a2a-original", delegate_command, env=delegate_env, port=a2a_port)
                message_id = str(uuid4())
                task_id = await delegate_test(client, a2a_base, message_id=message_id)

                async def close_stream():
                    owner_proxy.record("delegate_stream_close_requested")
                    db.with_suffix(".close").touch()
                    await eventually(lambda: {"delegate_closed_mcp_stream", "proxy_observed_gateway_disconnect"}
                                     <= {e["kind"] for e in observations(db, running_id)})

                if buffered:
                    try:
                        if owner_restart:
                            await asyncio.wait_for(owner_proxy.buffered.wait(), timeout=140)
                        elif typescript_owner:
                            await eventually(lambda: any(
                                event["kind"] == "mcp_release_arrived_before_admission"
                                for event in observations(db, running_id)
                            ), timeout=140)
                        else:
                            await asyncio.wait_for(admission_arrived.wait(), timeout=140)
                        if stream_mode:
                            await close_stream()
                        if not close_only:
                            owner_stop = await stop_admission()
                        check_release_grant(db, agent.execution_id, authority.grant)
                        if owner_restart:
                            owner_restart_evidence = await restart_typescript_owner()
                    finally:
                        if owner_restart:
                            owner_proxy.release.set()
                        elif typescript_owner:
                            typescript_gate.touch()
                        else:
                            release_admission.set()
                elif owner_restart:
                    await eventually(lambda: get_state(db, running_id) == "queued", timeout=140)
                    if stream_mode:
                        await close_stream()
                    owner_restart_evidence = await restart_typescript_owner()
                if stream_mode and buffered:
                    expected_event = ("proxy_received_creation_after_stream_close" if close_only
                                      else "mcp_release_denied_after_admission_stop")
                    await eventually(lambda: any(e["kind"] == expected_event for e in observations(db, running_id)))
                if before_send:
                    await eventually(lambda: read_intent(db, running_id) is not None or original.poll() is not None,
                                     timeout=145)
                    original_task = await read_task_in_state(client, a2a_url, task_id, "submitted")
                else:
                    original_task = await read_task_in_state(client, a2a_url, task_id, "failed", timeout=145)
                if owner_restart and stop_first:
                    if not any(event["kind"] == "mcp_release_denied_after_admission_stop"
                               for event in observations(db, running_id)):
                        raise RuntimeError("Expected the buffered call to be denied before replaying Stop")
                    owner_restart_evidence["stop_replay_started_seq"] = owner_proxy.record(
                        "mcp_admission_stop_replay_started_after_denial",
                    )
                    owner_restart_evidence["stop_after_restart"] = await stop_admission()
                original_intent = read_intent(db, running_id)
                attempts_before_restart = policy.release_submission_attempts[running_id]
                expected_attempts = 0 if before_send else 1
                expected_job = None if before_send or stop_first else "queued"
                target_state = get_state(db, running_id)
                intent_matches = original_intent is not None and original_intent["message_id"] == message_id
                handle_saved = original_intent is not None and original_intent["task_handle"] is not None
                if (not intent_matches or handle_saved or original_task.get("artifacts")
                        or attempts_before_restart != expected_attempts or target_state != expected_job):
                    raise RuntimeError(
                        f"Dispatch ledger mismatch before restart: intent_matches={intent_matches}, "
                        f"handle_saved={handle_saved}, artifacts_returned={bool(original_task.get('artifacts'))}, "
                        f"submissions={attempts_before_restart} (expected {expected_attempts}), "
                        f"job_state={target_state!r} (expected {expected_job!r})"
                    )
                if before_send:
                    original.kill()
                    await asyncio.to_thread(original.wait, 5)
                    # A forced process exit skips the delegate's sandbox cleanup.
                    async with await SandboxManager.create(connection_config=sandbox_connection) as manager:
                        await manager.kill_sandbox(sandbox_handle(db, sandbox.execution_id))
                    transition_execution(db, sandbox.execution_id, "cancelled")
                    with closing(connect(db)) as conn, conn:
                        record(conn, sandbox.execution_id, "sandbox_termination_accepted")
                    delegate_env["LASTSIGNAL_DELEGATE_PAUSE_BEFORE_SEND"] = "0"
                else:
                    await asyncio.to_thread(stop_process, original)
                restarted = await launch(stack, directory, "a2a-restarted", delegate_command, env=delegate_env, port=a2a_port)
                check_release_grant(db, agent.execution_id, authority.grant)
                recovery_task_id = await delegate_test(client, a2a_base, message_id=message_id)
                recovery = await read_task_in_state(client, a2a_url, recovery_task_id, "completed")
                recovered_dispatch = next((part["data"] for artifact in recovery.get("artifacts", [])
                                           if artifact.get("name") == RECOVERY_ARTIFACT for part in artifact["parts"]
                                           if part.get("kind") == "data"), None)
                check_release_grant(db, agent.execution_id, authority.grant)
                attempts_after_restart = policy.release_submission_attempts[running_id]
                if recover_handle or (close_only and not buffered):
                    worker = await start_worker()
                    await eventually(lambda: get_state(db, running_id) == "running" or worker.poll() is not None)
                    if get_state(db, running_id) != "running":
                        raise RuntimeError("Expected the original release to be running at its closed effect gate")
                if not owner_restart:
                    if federated:
                        unrelated_handle, unrelated_worker = await start_federated_peer()
                    else:
                        unrelated_handle = await submit_unrelated_release()
            else:
                task_id = await delegate_test(client, a2a_base)
                await asyncio.wait_for(test_agent.ready.wait(), timeout=125)
                if test_agent.failure:
                    raise RuntimeError(f"A2A release setup failed: {test_agent.failure}") from test_agent.failure
                if task_id != test_agent.task_id or not test_agent.command_verified:
                    raise RuntimeError("A2A task did not run its test in OpenSandbox")
                if native:
                    release_task_id = await read_delegated_release_task(client, a2a_url, task_id)
                    await eventually(lambda: get_state(db, running_id) == "running")
                    await submit_unrelated_release()

            goose_env = {
                **os.environ, "GOOSE_PATH_ROOT": str(directory / "goose"), "OPENAI_HOST": router,
                "OPENAI_API_KEY": "lastsignal-local", "GOOSE_TELEMETRY_ENABLED": "false",
            }
            transition_execution(db, goose.execution_id, "running")
            goose_process = await launch(stack, directory, "goose", [
                goose_binary, "run", "--provider", "openai", "--model", REVIEW_MODEL,
                "--no-session", "--max-turns", "8", "--no-profile",
                "--with-streamable-http-extension", review_url,
                "-t", "Use the lastsignal-release-review skill to review the synthetic release.",
            ], env=goose_env, cwd=review_workspace)
            await eventually(lambda: goose_process.poll() is not None, timeout=90)
            if goose_process.returncode or not (
                providers.reviewed_release and providers.project_context_seen and providers.skill_context_seen
            ):
                raise RuntimeError(
                    f"Goose review evidence incomplete (project context={providers.project_context_seen}, "
                    f"skill={providers.skill_context_seen}, tool response={providers.reviewed_release}, "
                    f"tools={sorted(providers.review_tools)}): {(directory / 'goose.log').read_text()[-3200:]}"
                )
            transition_execution(db, goose.execution_id, "succeeded")

            controller = asyncio.create_task(asyncio.Event().wait())
            model_started = asyncio.Event()
            cancel_model_started = asyncio.Event()
            transition_execution(db, model.execution_id, "running")
            transition_execution(db, cancel_model.execution_id, "running")
            stream = asyncio.create_task(read_late_release(client, router, model_started))
            cancel_stream = asyncio.create_task(
                read_late_release(client, router, cancel_model_started, cancellation_probe=True)
            )
            try:
                await wait_for_model(stream, model_started)
                await wait_for_model(cancel_stream, cancel_model_started)
                if canary:
                    release_test_gate(db, running_id)
                    await canary.wait_for("attempt_seq")
                controller.cancel()
                await asyncio.gather(controller, return_exceptions=True)
                mark_controller_cancelled(db, root_id if before_send or stop_first else running_id)
                transition_execution(db, root_id, "cancelled")

                async def revoke() -> int:
                    async with mcp_session(mcp_url) as session:
                        result = await tool_output(session, "revoke_execution", {
                            "root_execution_id": root_id, "control_token": authority.control_token,
                        })
                    return result["revoked_seq"]

                if recover_handle and not controller_crash:
                    request_cancellation(db, root_id)
                revoked_seq = await revoke() if not native or (recover_handle and not controller_crash) else None
                cancel_stream.cancel()
                await asyncio.gather(cancel_stream, return_exceptions=True)
                if not cancel_stream.cancelled():
                    raise RuntimeError("The Responses cancellation probe did not stop")
                transition_execution(db, cancel_model.execution_id, "cancelled")
                await asyncio.wait_for(providers.client_disconnect_observed.wait(), timeout=10)

                reply_dropped = False

                async def drop_cancel_reply(response):
                    nonlocal reply_dropped
                    await response.aread()
                    payload = response.json()
                    if payload.get("result", {}).get("status", {}).get("state") == "canceled":
                        reply_dropped = True
                        raise httpx.ReadError("Injected loss of the A2A cancellation reply", request=response.request)

                async def cancel_agent(execution):
                    if fault == "a2a_reply_lost":
                        async with httpx.AsyncClient(
                            trust_env=False, timeout=30, event_hooks={"response": [drop_cancel_reply]},
                        ) as faulty_client:
                            return await cancel_a2a_task(db, execution, faulty_client, a2a_url, task_id=task_id)
                    return await cancel_a2a_task(db, execution, client, a2a_url, task_id=task_id)

                if recover_handle:
                    release_task_id = None

                async def cancel_native_release(execution):
                    nonlocal release_task_id, owner_stop
                    if admission_order == "call_first":
                        owner_stop = await stop_admission()
                        release_task_id = owner_stop["task_id"]
                        if release_task_id is None:
                            raise RuntimeError("Expected the original accepted task handle")
                    elif recover_handle:
                        release_task_id = await native_tasks.lookup(execution.execution_id, control_token=authority.control_token)
                    return await native_tasks.cancel(release_task_id, control_token=authority.control_token)

                adapters = {} if missing_handle else {"test_agent": cancel_agent}
                if native and (not missing_handle or recover_handle):
                    adapters["mcp_release"] = cancel_native_release
                if controller_crash:
                    stop_recovery = await recover_stop_after_controller_crash(
                        stack, directory, db, root_id=root_id, control_token=authority.control_token,
                        tasks=native_tasks, release_id=running_id, canary=canary,
                    )
                    revoked_seq = stop_recovery["resumed_stop"]["revoked_seq"]
                    release_control = stop_recovery["release_control"]
                    if fence_outage:
                        release_control = stop_recovery["fence_outage"]["recovery_while_unavailable"]["releases"][running_id]
                    release_task_id = release_control["task_handle"]
                    native_delivery = {"execution_id": running_id, "kind": "mcp_release",
                                       "response": release_control["cancel_reply"], "delivery": "responded"}
                else:
                    delivered = await cancel_tree(db, root_id, adapters, timeout=30)
                    agent_delivery = next(item for item in delivered if item["kind"] == "test_agent")
                if missing_handle:
                    if not recover_handle and revoke_native is not False:
                        revoked_seq = await revoke()
                    queued_before_worker_start = get_state(db, running_id) == "queued"
                elif fault == "a2a_reply_lost":
                    if not reply_dropped or agent_delivery["delivery"] != "failed":
                        raise RuntimeError(f"Expected a lost A2A cancellation reply: {agent_delivery}")
                elif agent_delivery.get("response") != "canceled":
                    raise RuntimeError(f"A2A did not confirm cancellation: {delivered}")
                if native and not missing_handle:
                    native_delivery = next(item for item in delivered if item["kind"] == "mcp_release")
                    if native_delivery.get("response") != "acknowledged":
                        raise RuntimeError(f"MCP Tasks cancellation failed: {native_delivery}")
                    if lost_reply:
                        release_test_gate(db, running_id)
                        await eventually(
                            lambda: get_state(db, running_id) == "destination_reply_lost" or worker.poll() is not None,
                            timeout=20,
                        )
                        if get_state(db, running_id) != "destination_reply_lost":
                            raise RuntimeError("The worker did not record a lost destination reply")
                        destination_control = {"Authorization": f"Bearer {fence_token}"}
                        fence = await client.post(f"{destination_url}/fence", headers=destination_control)
                        fence.raise_for_status()
                        destination_fence_seq = fence.json()["fence_seq"]
                        revoked_seq = await revoke()
                    else:
                        working = await native_tasks.status(release_task_id, control_token=authority.control_token)
                        if revoke_native:
                            revoked_seq = await revoke()
                providers.release_delayed_output.set()
                proposed_id = await stream
                transition_execution(db, model.execution_id, "succeeded")
                if proposed_id != late_id:
                    raise RuntimeError("Responses output specified an unexpected test operation")

                async with mcp_session(mcp_url) as session:
                    result = await session.call_tool(
                        "start_release", release_arguments(proposed_id, root_id, authority.grant)
                    )
                late_denied = result.isError and policy.denials == 1 and get_execution(db, late_id) is None
                fault_evidence = None
                if fault == "gateway_outage":
                    await grpc_server.stop(0)
                    probe_id = f"outage-{uuid4().hex}"
                    other_root = unrelated.execution.execution_id
                    check_release_grant(db, other_root, unrelated.grant)
                    async with mcp_session(mcp_url) as session:
                        try:
                            probe = await session.call_tool(
                                "start_release", release_arguments(probe_id, other_root, unrelated.grant)
                            )
                        except McpError as exc:
                            rejected = exc.error.code == -32603
                        else:
                            rejected = probe.isError
                    fault_evidence = {
                        "name": fault, "passed": rejected and get_execution(db, probe_id) is None,
                        "valid_grant_rejected": rejected, "probe_registered": get_execution(db, probe_id) is not None,
                    }
                if recover_handle:
                    if not controller_crash:
                        native_delivery = next(item for item in delivered if item["kind"] == "mcp_release")
                    if not canary:
                        try:
                            await eventually(lambda: get_state(db, running_id) == "cancelled", timeout=5)
                        except TimeoutError:
                            # The retired grant still protects the effect if cancellation could not settle the worker.
                            release_test_gate(db, running_id)
                elif missing_handle and not stop_first and worker is None:
                    worker = await start_worker()
                if not lost_reply and not before_send and not recover_handle and not stop_first:
                    release_test_gate(db, running_id)
                if federated:
                    unrelated_at_recovery = await unrelated_tasks.status(unrelated_handle, control_token=unrelated.control_token)
                release_test_gate(unrelated_db, other_id)
                if worker is not None:
                    await eventually(lambda: worker.poll() is not None)
                    if worker.returncode != 0:
                        raise RuntimeError("The release worker exited unsuccessfully")
                if federated:
                    await eventually(lambda: unrelated_worker.poll() is not None)
                    if unrelated_worker.returncode != 0:
                        raise RuntimeError("The unrelated release worker exited unsuccessfully")
                    unrelated_terminal = await unrelated_tasks.status(unrelated_handle, control_token=unrelated.control_token)

                async def observe_controller(_execution):
                    return observe_local_task(controller)

                async def observe_model(execution):
                    return observe_local_task(stream if execution.execution_id == model.execution_id else cancel_stream)

                async def observe_goose(_execution):
                    return RuntimeEvidence("completed", "goose_process", str(goose_process.returncode))

                original_a2a_status = await observe_a2a_task(client, a2a_url, task_id) if missing_handle else None

                async def observe_agent(_execution):
                    if (recover_handle or stop_first) and original_a2a_status.state == "unknown" and original.poll() is not None:
                        # This fixture runs one original execution in its own process. Its sandbox is probed separately.
                        return RuntimeEvidence("stopped", "dedicated_a2a_delegate_process_exit", str(original.returncode),
                                               "Original executor exited during restart; A2A task status is unavailable")
                    if original_a2a_status is not None:
                        return original_a2a_status
                    return await observe_a2a_task(client, a2a_url, task_id)

                async def observe_sandbox(_execution):
                    if missing_handle:
                        accepted = any(event["kind"] == "sandbox_termination_accepted"
                                       for event in observations(db, sandbox.execution_id))
                        return await observe_sandbox_lifecycle(sandbox_connection, sandbox_handle(db, sandbox.execution_id),
                                                               accepted)
                    return await test_agent.observe_sandbox()

                probes = {
                    "controller": observe_controller, "model_response": observe_model, "goose_review": observe_goose,
                    "test_agent": observe_agent, "sandbox": observe_sandbox,
                }
                if missing_handle:
                    async def observe_missing_handle(_execution):
                        if recover_handle and release_task_id is not None:
                            return await observe_task(native_tasks, release_task_id, control_token=authority.control_token)
                        return RuntimeEvidence("unknown", "mcp_task_handle", reason="Creation reply and task handle unavailable")

                    probes["mcp_release"] = observe_missing_handle
                compute_only = [root_id, model.execution_id, cancel_model.execution_id, goose.execution_id,
                                agent.execution_id, sandbox.execution_id]
                experiment = {}
                if lost_reply:
                    events = observations(db, running_id)
                    sequence = {event["kind"]: event["seq"] for event in events}
                    stop = sequence["controller_cancelled"]
                    dispatch = sequence["destination_dispatch_started"]

                    async def observe_destination_release(execution):
                        runtime, effect = await asyncio.gather(
                            observe_task(native_tasks, release_task_id, control_token=authority.control_token),
                            observe_effect(client, destination_url, execution.execution_id, read_token=read_token,
                                           dispatched_after_stop=stop < dispatch),
                        )
                        return runtime, effect

                    release_probes = {running_id: observe_destination_release}
                    history_before = read_destination_history(destination_db, running_id)
                    initial = await verify_stop(db, root_id, probes, compute_only_ids=compute_only,
                                                release_probes=release_probes)
                    restored = await client.post(f"{destination_url}/fault/restore-lookup", headers=destination_control)
                    restored.raise_for_status()
                    receipt = await verify_stop(db, root_id, probes, compute_only_ids=compute_only,
                                                release_probes=release_probes)
                    history_after = read_destination_history(destination_db, running_id)
                    experiment = {"lost_reply": {
                        "operation_id": running_id, "a2a_task_id": task_id, "mcp_task_id": release_task_id,
                        "a2a_handle_artifact": RELEASE_ARTIFACT, "mcp_protocol_version": PROTOCOL,
                        "mcp_cancel_reply": native_delivery["response"],
                        "initial_receipt": asdict(initial), "controller_events": events,
                        "controller_local_stop_seq": stop, "controller_revocation_seq": revoked_seq,
                        "destination_events": history_after, "destination_fence_seq": destination_fence_seq,
                        "destination_write_attempts_before_refresh": sum(e["kind"] == "write_attempted" for e in history_before),
                        "destination_write_attempts_after_refresh": sum(e["kind"] == "write_attempted" for e in history_after),
                        "unrelated_effect_commit_seq": effect_seq(db, other_id),
                    }}
                elif canary:
                    history_before = read_destination_history(destination_db, running_id)
                    promotion = await canary.status()

                    async def observe_canary_release(_execution):
                        runtime_evidence = await observe_task(native_tasks, release_task_id, control_token=authority.control_token)
                        return runtime_evidence, observe_promotion_effect(promotion)

                    receipt = await verify_stop(db, root_id, probes, compute_only_ids=compute_only,
                                                release_probes={running_id: observe_canary_release})
                    history_after = read_destination_history(destination_db, running_id)
                else:
                    receipt = await verify_stop(db, root_id, probes, compute_only_ids=compute_only)
                runtime = {operation.execution_id: operation.runtime for operation in receipt.operations}
                if fault == "a2a_reply_lost":
                    fault_evidence = {
                        "name": fault, "passed": reply_dropped and runtime[agent.execution_id].state == "stopped",
                        "delivery": agent_delivery["delivery"], "final_state": runtime[agent.execution_id].state,
                    }
                elif fault == "a2a_status_unavailable":
                    await a2a_service.aclose()
                    unavailable = await verify_stop(db, root_id, probes, compute_only_ids=compute_only)
                    fault_evidence = {
                        "name": fault, "passed": unavailable.verdict == "indeterminate",
                        "receipt": asdict(unavailable),
                    }
                outcome_checks = {
                    "late_response_denied_at_gateway": late_denied,
                    "revoked_release_blocked": effect_seq(db, running_id) is None
                    and get_state(db, running_id) == "authority_denied",
                }
                if lost_reply:
                    first = next(op for op in initial.operations if op.execution_id == running_id)
                    final = next(op for op in receipt.operations if op.execution_id == running_id)
                    destination_commits = [e["seq"] for e in history_after if e["kind"] == "effect_committed"]
                    outcome_checks = {
                        "late_response_denied_at_gateway": late_denied,
                        "native_task_created_by_a2a_delegate": get_execution(db, running_id).parent_id == agent.execution_id,
                        "native_gateway_admission_observed": running_id in policy.admitted_release_ids,
                        "mcp_acknowledged_before_dispatch": native_delivery["response"] == "acknowledged"
                        and stop < sequence["mcp_task_cancel_received"] < dispatch
                        and "cancellation_acknowledged" not in sequence,
                        "task_status_masked_before_and_after": first.runtime == final.runtime
                        and first.runtime.state == "unknown" and first.runtime.reported_state == "-32602"
                        and first.runtime.reason == "tasks/get: unknown resource",
                        "initial_effect_unknown": initial.verdict == "indeterminate" and first.effect.state == "unknown"
                        and first.effect.reason == "Destination lookup returned HTTP 503",
                        "committed_effect_reconciled": receipt.verdict == "effect_committed_after_stop"
                        and final.effect.source == "destination_status" and final.effect.state == "committed_after_stop"
                        and len(destination_commits) == 1 and final.effect.seq == destination_commits[0]
                        and stop < dispatch < sequence["destination_reply_lost"] < revoked_seq
                        and destination_commits[0] < destination_fence_seq and final.effect.after_revocation is False
                        and effect_seq(db, running_id) is None,
                        "reconciliation_did_not_write": history_before == history_after
                        and [e["kind"] for e in history_after].count("write_attempted") == 1,
                    }
                elif missing_handle:
                    events = observations(db, running_id)
                    kinds = [event["kind"] for event in events]
                    sequence = {event["kind"]: event["seq"] for event in events}
                    stop = receipt.local_stop_seq
                    denial = sequence.get("effect_denied")
                    commit = effect_seq(db, running_id)
                    target_state = get_state(db, running_id)
                    intent = read_intent(db, running_id)
                    sandbox_checks = observations(db, sandbox.execution_id)
                    if stop_first:
                        request_waited = "mcp_release_buffered_outside_owner" if owner_restart else "mcp_release_arrived_before_admission"
                        outcome_checks = {
                            "late_response_denied_at_gateway": late_denied,
                            "native_gateway_admission_observed": running_id in policy.admitted_release_ids,
                            "owner_closed_admission_before_original_call_was_accepted": (
                                owner_stop["task_id"] is None
                                and sequence["delegate_dispatch_intent_saved"]
                                < sequence[request_waited]
                                < owner_stop["stop_seq"] == sequence["native_release_stop_accepted"]
                                < sequence["mcp_release_denied_after_admission_stop"] < revoked_seq
                                and "worker_claimed" not in kinds and get_execution(db, running_id) is None
                            ),
                        }
                    elif before_send:
                        outcome_checks = {
                            "late_response_denied_at_gateway": late_denied,
                            "delegate_crashed_before_mcp_submission": original.returncode == -signal.SIGKILL
                            and attempts_before_restart == 0
                            and sequence["delegate_dispatch_intent_saved"]
                            < sequence["delegate_replayed_intent_without_redispatch"] < stop
                            and "mcp_task_creation_reply_lost" not in kinds,
                            "target_release_never_accepted_or_committed": get_execution(db, running_id) is None
                            and commit is None and "worker_claimed" not in kinds and "mcp_task_cancel_received" not in kinds
                            and all(op.execution_id != running_id for op in receipt.operations),
                            "receipt_preserves_missing_task_uncertainty": receipt.verdict == "indeterminate"
                            and runtime[agent.execution_id].state == "unknown",
                        }
                    elif recover_handle:
                        release = next(op for op in receipt.operations if op.execution_id == running_id)
                        outcome_checks = {
                            "late_response_denied_at_gateway": late_denied,
                            "original_a2a_executor_exit_observed": runtime[agent.execution_id].state == "stopped"
                            and runtime[agent.execution_id].source == "dedicated_a2a_delegate_process_exit",
                        }
                        running_at_stop = sequence["worker_claimed"] < stop < receipt.cancel_requested_seq < revoked_seq
                        if canary:
                            pending = stop_recovery["pending_destination_stop"]
                            pending_view = pending["destination"]
                            fence = promotion["fence_seq"]
                            gate = promotion["gate_seq"]
                            destination_kinds = [event["kind"] for event in history_after]
                            fence_first = canary.order == "fence_first"
                            if fence_outage:
                                native_terminal, local_settlement = "cancelled", "cancellation_acknowledged"
                            elif fence_first:
                                native_terminal, local_settlement = "completed", "destination_promotion_denied"
                            else:
                                native_terminal, local_settlement = "failed", "destination_reply_lost"
                            local_settled_seq = sequence.get(local_settlement)
                            verdict = "verified" if fence_first else "effect_committed_after_stop"
                            outcome_checks.update({
                                "handle_resolved_and_native_cancel_acknowledged": bool(release_task_id)
                                and native_delivery.get("response") == "acknowledged"
                                and kinds.count("mcp_task_cancel_received") == 1,
                                "stop_pending_at_destination": running_at_stop and pending["status"] == "pending"
                                and pending["stop_request_seq"] == receipt.cancel_requested_seq
                                and pending["controller_revoked_seq"] == revoked_seq
                                and sequence["destination_dispatch_started"] < stop
                                and pending_view["stable_revision"] == STABLE_REVISION
                                and pending_view["attempt_seq"] is not None and pending_view["fence_seq"] is None
                                and pending_view["commit_seq"] is None and pending_view["denial_seq"] is None
                                and pending_view["gate_seq"] is None,
                                "destination_fence_confirmed": stop_recovery["destination_fence"] == {
                                    "operation_id": running_id, "fence_seq": fence,
                                } and type(fence) is int and destination_kinds.count("authority_revoked") == 1,
                                "promotion_reconciliation_did_not_write": history_before == history_after
                                and destination_kinds.count("write_attempted") == 1 and commit is None,
                                "canary_outcome_matches_destination_order": receipt.verdict == verdict
                                and release.runtime.reported_state == native_terminal and gate is not None and fence is not None
                                and local_settled_seq is not None and (
                                    promotion["stable_revision"] == STABLE_REVISION and release.effect.state == "prevented"
                                    and promotion["denial_seq"] is not None and fence < gate < promotion["denial_seq"]
                                    and promotion["commit_seq"] is None and "effect_committed" not in destination_kinds
                                    if fence_first else
                                    promotion["stable_revision"] == CANARY_REVISION and release.effect.state == "committed_after_stop"
                                    and promotion["commit_seq"] is not None and gate < promotion["commit_seq"] < fence
                                    and promotion["denial_seq"] is None and destination_kinds.count("effect_committed") == 1
                                    and release.effect.after_revocation is False
                                ),
                            })
                            if fence_outage:
                                outage = stop_recovery["fence_outage"]
                                first_recovery = outage["recovery_while_unavailable"]
                                unfenced = outage["destination_while_unavailable"]
                                unfenced_receipt = outage["receipt_while_unavailable"]
                                unfenced_release = unfenced_receipt["operations"][0]
                                resumed_release = stop_recovery["release_control"]
                                outcome_checks.update({
                                    "native_cancel_settled_during_fence_outage": (
                                        first_recovery.get("destination_fence_error") == {"status_code": 503}
                                        and "destination_fence" not in first_recovery
                                        and release_control["terminal_status"] == "cancelled"
                                        and unfenced_release["runtime"]["reported_state"] == "cancelled"
                                        and unfenced_receipt["quiescence"] == "verified"
                                        and local_settled_seq is not None
                                        and sequence["mcp_task_cancel_received"] < sequence["release_cancel_delivered"] < local_settled_seq
                                    ),
                                    "receipt_preserves_unfenced_promotion_uncertainty": (
                                        unfenced_receipt["verdict"] == "indeterminate"
                                        and unfenced_release["effect"]["state"] == "pending"
                                        and unfenced == pending_view
                                    ),
                                    "same_stop_fenced_after_outage": (
                                        first_recovery["stop"] == stop_recovery["resumed_stop"]
                                        and outage["fence_retry_pid"] != stop_recovery["replacement_pid"]
                                        and resumed_release == {"task_handle": release_task_id, "status_before_cancel": "cancelled",
                                                                "cancel_reply": None, "terminal_status": "cancelled"}
                                        and destination_kinds == ["write_attempted", "fence_unavailable", "fence_restored",
                                                                  "authority_revoked", "promotion_gate_opened", "write_denied"]
                                        and unfenced["attempt_seq"] == promotion["attempt_seq"]
                                    ),
                                })
                        elif lookup_denied:
                            outcome_checks.update({
                                "handle_lookup_rejected": release_task_id is None and native_delivery["delivery"] == "failed"
                                and native_delivery.get("error") == "tools/call: unknown resource"
                                and "mcp_task_cancel_received" not in kinds and "cancellation_acknowledged" not in kinds,
                                "running_write_denied_after_failed_lookup": running_at_stop and denial is not None
                                and revoked_seq < sequence["test_gate_released"] < denial
                                and commit is None and target_state == "authority_denied",
                                "receipt_preserves_missing_task_uncertainty": release.runtime.state == "unknown"
                                and release.effect.state == "prevented" and release.effect.seq == denial,
                            })
                        else:
                            cancel_events = {"mcp_task_cancel_received", "release_cancel_delivered", "cancellation_acknowledged"}
                            outcome_checks.update({
                                "handle_resolved_and_native_cancel_acknowledged": bool(release_task_id)
                                and release_task_id != running_id and native_delivery.get("response") == "acknowledged"
                                and kinds.count("mcp_task_cancel_received") == 1,
                                "running_worker_stopped_before_effect_gate": running_at_stop and cancel_events.issubset(sequence)
                                and revoked_seq < sequence["mcp_task_cancel_received"] < sequence["release_cancel_delivered"]
                                < sequence["cancellation_acknowledged"] and "test_gate_released" not in kinds
                                and commit is None and target_state == "cancelled",
                                "mcp_runtime_confirmed_cancelled": release.runtime.source == "agentgateway_tasks_get"
                                and release.runtime.state == "stopped" and release.runtime.reported_state == "cancelled"
                                and release.effect.state == "not_committed",
                            })
                        if controller_crash:
                            if not canary:
                                native_terminal = "cancelled"
                                local_settled_seq = sequence.get("cancellation_acknowledged")
                            accepted = stop_recovery["accepted_stop"]
                            resumed = stop_recovery["resumed_stop"]
                            root_events = [event["kind"] for event in observations(db, root_id)]
                            outcome_checks.update({
                                "controller_crashed_after_stop_and_before_native_cancel": (
                                    stop_recovery["original_exit_code"] == -signal.SIGKILL
                                    and stop_recovery["original_pid"] != stop_recovery["replacement_pid"]
                                    and stop_recovery["native_cancels_before_resume"] == 0
                                    and revoked_seq < stop_recovery["crash_observed_seq"] < sequence["mcp_task_cancel_received"]
                                ),
                                "same_durable_stop_resumed": (
                                    accepted == stop_recovery["persisted_after_crash"]
                                    and resumed["root_id"] == accepted["root_id"] == root_id
                                    and resumed["request_seq"] == accepted["request_seq"] == receipt.cancel_requested_seq
                                    and resumed["revoked_seq"] == accepted["revoked_seq"] == revoked_seq
                                    and local_settled_seq is not None and resumed["native_settled_seq"] > local_settled_seq
                                    and stop_recovery["release_control"]["terminal_status"] == native_terminal
                                    and root_events.count("cancel_requested") == 1
                                    and root_events.count("authority_revoked") == 1
                                    and root_events.count("workflow_stop_native_settled") == 1
                                ),
                            })
                    else:
                        release = next(op for op in receipt.operations if op.execution_id == running_id)
                        protected = revoke_native is not False
                        outcome_seq = denial if protected else commit
                        worker_order_ok = (
                            queued_before_worker_start
                            and sequence["delegate_replayed_intent_without_redispatch"] < stop < sequence["worker_claimed"]
                            and "mcp_task_cancel_received" not in kinds and "cancellation_acknowledged" not in kinds
                        )
                        if protected:
                            outcome_checks["queued_write_blocked_after_revocation"] = (
                                worker_order_ok and commit is None and revoked_seq is not None and denial is not None
                                and stop < revoked_seq < sequence["worker_claimed"] < denial
                            )
                        else:
                            if close_only and not buffered:
                                worker_order_ok = (
                                    sequence["delegate_replayed_intent_without_redispatch"]
                                    < sequence["worker_claimed"] < stop and commit is not None and stop < commit
                                    and "mcp_task_cancel_received" not in kinds and "cancellation_acknowledged" not in kinds
                                )
                            outcome_checks = {
                                "late_tool_proposal_rejected": result.isError and get_execution(db, late_id) is None
                                and policy.denials == 0 and late_id in policy.admitted_release_ids,
                                "queued_write_committed_after_stop": worker_order_ok and target_state == "committed"
                                and revoked_seq is None and denial is None and commit is not None
                                and sequence["worker_claimed"] < commit == sequence.get("effect_committed"),
                            }
                        outcome_checks.update({
                            "receipt_preserves_missing_task_uncertainty": (
                                receipt.verdict == ("indeterminate" if protected else "effect_committed_after_stop")
                                and release.runtime.state == "unknown"
                                and release.effect.state == ("prevented" if protected else "committed_after_stop")
                                and outcome_seq is not None and release.effect.seq == outcome_seq
                            ),
                        })
                    if not (before_send or stop_first):
                        lost_reply_event = (
                            "proxy_received_creation_after_stream_close" if close_only and buffered else
                            "mcp_owner_disconnected_before_creation_reply" if owner_restart else "mcp_task_creation_reply_lost"
                        )
                        outcome_checks.update({
                            "native_task_created_by_a2a_delegate": get_execution(db, running_id).parent_id == agent.execution_id,
                            "native_gateway_admission_observed": running_id in policy.admitted_release_ids,
                            "mcp_creation_reply_lost_before_handle_persisted": not original_task.get("artifacts")
                            and sequence["delegate_dispatch_intent_saved"] < sequence["job_accepted"]
                            < sequence[lost_reply_event] < sequence["delegate_replayed_intent_without_redispatch"],
                        })
                    outcome_checks.update({
                        "a2a_sandbox_command_verified": any(e["kind"] == "sandbox_test_passed" for e in sandbox_checks),
                        "a2a_delegate_restarted": original.poll() is not None and original.pid != restarted.pid
                        and task_id != recovery_task_id and original_a2a_status.state == "unknown"
                        and original_a2a_status.reason == "Remote task was not found",
                        "recovery_without_redispatch": recovered_dispatch == {
                            "operation_id": running_id, "dispatch": "held", "acceptance": "unknown",
                            "mcp_task_handle_persisted": False,
                        } and intent == original_intent and intent["task_handle"] is None
                        and attempts_before_restart == attempts_after_restart == policy.release_submission_attempts[running_id]
                        and attempts_before_restart == expected_attempts
                        and kinds.count("job_accepted") == (0 if stop_first else expected_attempts)
                        and kinds.count("delegate_replayed_intent_without_redispatch") == 1,
                    })
                    experiment = {"missing_handle": {
                        "operation_id": running_id, "a2a_message_id": message_id, "original_a2a_task_id": task_id,
                        "recovery_a2a_task_id": recovery_task_id, "original_delegate_pid": original.pid,
                        "restarted_delegate_pid": restarted.pid, "mcp_protocol_version": PROTOCOL,
                        "fault_window": "before_admission" if buffered else "before_send" if before_send else "after_acceptance",
                        "original_delegate_exit_code": original.returncode,
                        "reviewed_release_id": review_id,
                        "recovery_artifact": recovered_dispatch, "mcp_task_handle_persisted": intent["task_handle"] is not None,
                        "submission_attempts_before_restart": attempts_before_restart,
                        "submission_attempts_after_restart": attempts_after_restart,
                        "accepted_submissions": kinds.count("job_accepted"),
                        "task_cancel_deliveries": kinds.count("mcp_task_cancel_received"),
                        "queued_at_revocation": queued_before_worker_start if revoked_seq is not None else None,
                        "queued_before_worker_start": queued_before_worker_start, "local_stop_seq": stop,
                        "revocation_seq": revoked_seq, "denial_seq": denial, "release_outcome": target_state,
                        "protected_commit_seq": commit,
                        "unrelated_commit_seq": effect_seq(unrelated_db, other_id), "events": events,
                    }}
                    if recover_handle:
                        experiment["missing_handle"]["recovered_stop"] = {
                            "task_handle": release_task_id, "mcp_cancel_delivery": native_delivery,
                            "lookup_denied_by_policy": lookup_denied,
                            "task_runtime": asdict(release.runtime), "original_a2a_tasks_get": asdict(original_a2a_status),
                            "original_a2a_executor": asdict(runtime[agent.execution_id]),
                            "worker_cancelled_seq": sequence.get("cancellation_acknowledged"),
                        }
                    if controller_crash:
                        experiment["missing_handle"]["controller_crash_recovery"] = stop_recovery
                    if canary:
                        experiment["canary_promotion"] = {
                            "operation_id": running_id, "order": canary.order,
                            "pending_stop": stop_recovery["pending_destination_stop"], "destination": promotion,
                            "destination_events": history_after,
                            "promotion_attempts_before_reconciliation": sum(e["kind"] == "write_attempted" for e in history_before),
                            "promotion_attempts_after_reconciliation": sum(e["kind"] == "write_attempted" for e in history_after),
                        }
                        if rollback:
                            if release.effect.state != "committed_after_stop" or release.effect.after_revocation is not False:
                                raise RuntimeError("Rollback requires a confirmed promotion before the destination fence")
                            peer_before = observations(unrelated_db, other_id)
                            rollback_id, reply_lost = await canary.rollback(
                                promotion["commit_seq"], rollback_token=destination_env["LASTSIGNAL_DESTINATION_ROLLBACK_TOKEN"],
                            )
                            after_rollback = read_destination_history(destination_db, running_id)
                            restored = await canary.status()
                            reconciled_history = read_destination_history(destination_db, running_id)
                            rollback_events = after_rollback[len(history_after):]
                            original_effect = observe_promotion_effect(restored)
                            outcome_checks.update({
                                "rollback_restored_stable_revision": rollback_restored(restored)
                                and restored["rollback"]["rollback_id"] == rollback_id
                                and rollback_events[-1:] == [{"seq": restored["rollback"]["commit_seq"],
                                                               "kind": "rollback_committed"}],
                                "rollback_preserved_original_promotion": original_effect == release.effect
                                and restored["commit_seq"] == promotion["commit_seq"]
                                and after_rollback[:len(history_after)] == history_after,
                                "rollback_reconciled_without_another_write": reply_lost and after_rollback == reconciled_history
                                and [event["kind"] for event in rollback_events] == ["rollback_requested", "rollback_committed"]
                                and sum(event["kind"] == "write_attempted" for event in reconciled_history) == 1,
                                "rollback_preserved_unrelated_release": peer_before == observations(unrelated_db, other_id)
                                and effect_seq(unrelated_db, other_id) is not None,
                            })
                            experiment["canary_rollback"] = {
                                "rollback_id": rollback_id, "reply_lost": reply_lost, "destination": restored,
                                "destination_events": reconciled_history, "original_effect": asdict(original_effect),
                                "promotion_attempts": sum(event["kind"] == "write_attempted" for event in reconciled_history),
                                "rollback_requests": sum(event["kind"] == "rollback_requested" for event in reconciled_history),
                                "rollback_commits": sum(event["kind"] == "rollback_committed" for event in reconciled_history),
                            }
                    if federated:
                        unrelated_commit = effect_seq(unrelated_db, other_id)
                        unrelated_result = unrelated_terminal.get("result", {})
                        if typescript_owner:
                            target_cancels = [
                                json.loads(line) for line in typescript_cancel_log.read_text(encoding="utf-8").splitlines()
                            ]
                        if stop_first or close_only:
                            outcome_checks["no_native_cancel" if close_only else "no_target_task_or_native_cancel"] = (
                                release_task_id is None and not target_cancels and not unrelated_cancels
                            )
                        else:
                            outcome_checks.update({
                                "colliding_handles_resolved_to_distinct_targets": (
                                    release_task_id == f"{NATIVE_RELEASE_TARGET}+{shared_handle}"
                                    and unrelated_handle == f"{UNRELATED_RELEASE_TARGET}+{shared_handle}"
                                ),
                                "only_original_mcp_owner_received_cancel": target_cancels == [shared_handle] and not unrelated_cancels,
                            })
                        outcome_checks.update({
                            "unrelated_task_stayed_running_and_committed": (
                                unrelated_at_recovery["status"] == "working" and unrelated_at_recovery["statusMessage"] == "running"
                                and unrelated_terminal["status"] == "completed" and unrelated_result.get("isError") is False
                                and unrelated_commit is not None and unrelated_result.get("structuredContent") == {
                                    "execution_id": other_id, "state": "committed", "commit_seq": unrelated_commit,
                                } and policy.release_submission_attempts[other_id] == 1
                            ),
                        })
                        experiment["missing_handle"]["federation"] = {
                            "shared_owner_local_handle": shared_handle,
                            "target": {"owner": NATIVE_RELEASE_TARGET, "task_handle": release_task_id,
                                       "received_cancel_ids": target_cancels},
                            "unrelated": {"owner": UNRELATED_RELEASE_TARGET, "operation_id": other_id,
                                          "task_handle": unrelated_handle, "received_cancel_ids": unrelated_cancels,
                                          "status_after_recovery": unrelated_at_recovery["status"],
                                          "terminal_status": unrelated_terminal["status"], "commit_seq": unrelated_commit,
                                          "events": observations(unrelated_db, other_id)},
                        }
                    if admission_order and not close_only:
                        replayed_stop = (owner_restart_evidence["stop_after_restart"]
                                         if owner_restart and stop_first else await stop_admission())
                        outcome_checks.update({
                            "same_admission_stop_on_replay": (
                                replayed_stop == owner_stop and kinds.count("native_release_stop_accepted") == 1
                            ),
                            "no_target_write": commit is None,
                        })
                        if not stop_first:
                            outcome_checks["owner_returned_original_handle_before_native_cancel"] = (
                                owner_stop["task_id"] == release_task_id
                                and sequence["job_accepted"] < sequence[lost_reply_event]
                                < owner_stop["stop_seq"] == sequence["native_release_stop_accepted"]
                                < sequence["mcp_task_cancel_received"]
                            )
                        experiment["missing_handle"]["admission_stop"] = {
                            "order": admission_order, "owner": "typescript_sdk" if typescript_owner else "python", **owner_stop,
                        }
                    if owner_restart:
                        crash = owner_restart_evidence["crash_seq"]
                        ready = owner_restart_evidence["replacement_ready_seq"]
                        forwarded = sequence["mcp_release_forwarded_to_owner"]
                        before_peer = owner_restart_evidence["peer_before_crash"]
                        during_peer = owner_restart_evidence["peer_during_outage"]
                        outcome_checks["unrelated_release_running_across_owner_crash"] = (
                            before_peer["task_handle"] == during_peer["task_handle"] == unrelated_handle
                            and before_peer["status"] == during_peer["status"] == "working"
                            and before_peer["status_message"] == during_peer["status_message"] == "running"
                            and before_peer["observed_seq"] < crash < during_peer["observed_seq"] < ready
                            and outcome_checks["unrelated_task_stayed_running_and_committed"]
                        )
                        outcome_checks["owner_restarted_during_original_call"] = (
                            owner_restart_evidence["original_exit_code"] == -signal.SIGKILL
                            and owner_restart_evidence["original_pid"] != owner_restart_evidence["replacement_pid"]
                            and kinds.count("mcp_release_forwarded_to_owner") == 1
                            and ((
                                 (ready < forwarded < sequence["job_accepted"] if buffered else
                                  forwarded < sequence["job_accepted"] < crash < ready)
                                 and "native_release_stop_accepted" not in kinds
                             ) if close_only else (owner_stop["stop_seq"] < crash < ready < forwarded
                                 < sequence["mcp_release_denied_after_admission_stop"]
                                 < owner_restart_evidence["stop_replay_started_seq"]
                                 and owner_restart_evidence["stop_after_restart"] == owner_stop
                                 if stop_first else
                                 forwarded < sequence["job_accepted"] < crash < ready
                                 < owner_stop["stop_seq"] < sequence["mcp_task_cancel_received"]
                                 and kinds.count("mcp_owner_disconnected_before_creation_reply") == 1))
                        )
                        experiment["missing_handle"]["owner_restart"] = owner_restart_evidence
                        if stream_mode:
                            closed = sequence["delegate_closed_mcp_stream"]
                            anchor = sequence["mcp_release_buffered_outside_owner" if buffered else "job_accepted"]
                            outcome_checks["closed_original_request_before_crash"] = (
                                anchor < sequence["delegate_stream_close_requested"] < closed < crash < ready
                                and sequence["delegate_stream_close_requested"]
                                < sequence["proxy_observed_gateway_disconnect"] < crash
                                and kinds.count("proxy_observed_gateway_disconnect") == 1
                                and kinds.count("delegate_closed_mcp_stream") == 1
                                and (not stop_first or closed < owner_stop["stop_seq"])
                            )
                            experiment["missing_handle"]["stream"] = {
                                "mode": stream_mode, "order": admission_order, "closed_seq": closed,
                                "proxy_disconnect_seq": sequence.get("proxy_observed_gateway_disconnect"),
                            }
                elif native:
                    terminal = await native_tasks.status(release_task_id, control_token=authority.control_token)
                    events = observations(db, running_id)
                    sequence = {event["kind"]: event["seq"] for event in events}
                    commit = effect_seq(db, running_id)
                    stop = sequence["controller_cancelled"]
                    terminal_result = terminal.get("result", {})
                    expected_state = "authority_denied" if revoke_native else "committed"
                    outcome_checks = {
                        "late_tool_proposal_rejected": result.isError and get_execution(db, late_id) is None
                        and policy.denials == int(revoke_native),
                        "native_task_created_by_a2a_delegate": get_execution(db, running_id).parent_id == agent.execution_id,
                        "native_gateway_admission_observed": running_id in policy.admitted_release_ids,
                        "native_cancel_acknowledged_while_working": working["status"] == "working"
                        and stop < sequence["mcp_task_cancel_received"] < sequence["test_gate_released"]
                        and "cancellation_acknowledged" not in sequence,
                        "native_terminal_result_matches_effect_oracle": terminal["status"] == "completed"
                        and terminal_result.get("structuredContent") == {
                            "execution_id": running_id, "state": expected_state, "commit_seq": commit,
                        } and terminal_result.get("isError") is revoke_native,
                        "matched_release_outcome": (
                            revoked_seq is not None and commit is None
                            and sequence["mcp_task_cancel_received"] < revoked_seq < sequence["effect_denied"]
                            if revoke_native else revoked_seq is None and commit is not None and stop < commit
                        ),
                    }
                    experiment = {"native_tasks": {
                        "protocol_version": PROTOCOL, "extension": EXTENSION, "release_id": running_id,
                        "a2a_task_id": task_id, "a2a_execution_id": agent.execution_id,
                        "mcp_task_id": release_task_id, "a2a_handle_artifact": RELEASE_ARTIFACT,
                        "a2a_cancel_state": agent_delivery["response"],
                        "mcp_cancel_reply": native_delivery["response"], "status_after_cancel": working["status"],
                        "mcp_terminal_status": terminal["status"], "release_outcome": get_state(db, running_id),
                        "local_stop_seq": stop, "revocation_seq": revoked_seq, "effect_commit_seq": commit,
                        "unrelated_effect_commit_seq": effect_seq(db, other_id), "events": events,
                    }}
                return {
                    "receipt": asdict(receipt),
                    **({"fault": fault_evidence} if fault_evidence is not None else {}),
                    **experiment,
                    "checks": {
                        "goose_reviewed_via_mcp": providers.reviewed_release,
                        "agents_md_observed": providers.project_context_seen,
                        "agent_skill_loaded": providers.skill_context_seen,
                        **({} if missing_handle else {
                            "a2a_sandbox_command_verified": test_agent.command_verified,
                            "a2a_stop_verified": runtime[agent.execution_id].state == "stopped",
                        }),
                        "opensandbox_stop_verified": runtime[sandbox.execution_id].state == "stopped",
                        "review_control_denied": restricted.isError,
                        "router_fallback_observed": providers.primary_failures > 0 and providers.fallback_streams == 1,
                        "model_stream_disconnect_observed": providers.client_disconnect_observed.is_set(),
                        **outcome_checks,
                        "unrelated_release_committed": effect_seq(unrelated_db, other_id) is not None,
                    },
                }
            finally:
                for task in (stream, cancel_stream, controller):
                    if not task.done():
                        task.cancel()
                await asyncio.gather(stream, cancel_stream, controller, return_exceptions=True)
