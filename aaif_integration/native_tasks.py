"""The 2026-07-28 MCP Tasks wire path for the synthetic release tool."""

from collections.abc import Awaitable, Callable, Mapping
from datetime import UTC, datetime
from pathlib import Path
import sqlite3
from uuid import uuid4

import httpx
from httpx_sse import EventSource
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.routing import Route

from aaif_integration.destination import LostReply
from ledger import (
    AuthorityDenied, ExecutionGrant, NativeReleaseStopped, create_job, lookup_native_release_handle,
    read_native_release_task, request_native_release_cancel, stop_native_release_admission,
)


PROTOCOL = "2026-07-28"
EXTENSION = "io.modelcontextprotocol/tasks"
VERSION = "io.modelcontextprotocol/protocolVersion"
CAPABILITIES = "io.modelcontextprotocol/clientCapabilities"
TOOL_NAME = "start_release"
LOOKUP_TOOL = "lookup_release_task"
STOP_ADMISSION_TOOL = "stop_release_admission"
STOPPED_BEFORE_ACCEPTANCE = "stopped_before_acceptance"
TOOL_PROPERTIES = {
    "execution_id": {"type": "string"},
    "parent_execution_id": {"type": "string"},
    "grant_token": {"type": "string"},
    "grant_epoch": {"type": "integer"},
}


class TaskProtocolError(RuntimeError):
    def __init__(self, code: int, message: str, *, data: dict | None = None):
        super().__init__(message)
        self.code = code
        self.data = data


def _complete_tool(state: str, execution_id: str, commit_seq: int | None = None) -> dict:
    output = {"execution_id": execution_id, "state": state, "commit_seq": commit_seq}
    return {
        "resultType": "complete", "content": [{"type": "text", "text": state}],
        "structuredContent": output, "isError": state in {"authority_denied", STOPPED_BEFORE_ACCEPTANCE},
    }


def _task_result(task_id: str, task: dict, *, created: bool = False) -> dict:
    job_state = task["state"]
    status = {"queued": "working", "running": "working", "cancelled": "cancelled",
              "committed": "completed", "authority_denied": "completed",
              "destination_in_flight": "working", "destination_reply_lost": "failed"}[job_state]
    result = {
        "resultType": "task" if created else "complete", "taskId": task_id, "status": status,
        "statusMessage": job_state, "ttlMs": None,
        "createdAt": datetime.fromtimestamp(task["created_at"], UTC).isoformat(),
        "lastUpdatedAt": datetime.fromtimestamp(task["updated_at"], UTC).isoformat(),
    }
    if status == "completed" and not created:
        result["result"] = _complete_tool(job_state, task["execution_id"], task["commit_seq"])
    if status == "failed":
        result["error"] = {"code": -32603, "message": "Destination reply unavailable"}
    return result


def _start_task(
    db: Path, params: dict, *, opaque_task_for: str | None, task_handles: Mapping[str, str],
) -> dict:
    args = params.get("arguments")
    if params.get("name") != TOOL_NAME or not isinstance(args, dict) or not (
        all(isinstance(args.get(key), str) and args[key] for key in ("execution_id", "parent_execution_id", "grant_token"))
        and type(args.get("grant_epoch")) is int
    ):
        raise TaskProtocolError(-32602, "Expected a release ID, parent and execution grant")
    execution_id = args["execution_id"]
    task_handle = task_handles.get(execution_id)
    if task_handle is None and execution_id == opaque_task_for:
        task_handle = str(uuid4())
    try:
        created_at = create_job(
            db, execution_id, parent_id=args["parent_execution_id"],
            grant=ExecutionGrant(args["grant_epoch"], args["grant_token"]), native_task=True, task_handle=task_handle,
        )
    except NativeReleaseStopped:
        return _complete_tool(STOPPED_BEFORE_ACCEPTANCE, execution_id)
    except (ValueError, sqlite3.IntegrityError):
        return _complete_tool("authority_denied", execution_id)
    return _task_result(task_handle or execution_id, {
        "state": "queued", "created_at": created_at, "updated_at": created_at,
    }, created=True)


def _lookup_task(db: Path, args: dict | None, control_token: str | None) -> dict:
    execution_id = args.get("execution_id") if isinstance(args, dict) else None
    if not isinstance(execution_id, str) or not execution_id:
        raise TaskProtocolError(-32602, "Expected a release ID")
    try:
        task_id = lookup_native_release_handle(db, execution_id, control_token=control_token)
    except AuthorityDenied:
        task_id = None
    if task_id is None:
        raise TaskProtocolError(-32602, "Release task unavailable")
    return {"content": [], "structuredContent": {"execution_id": execution_id, "task_id": task_id}}


def _dispatch(
    db: Path, method: str, params: dict, control_token: str | None, *, opaque_task_for: str | None,
    deliver_cancel_to_worker: bool, cancel_in_flight: bool, task_handles: Mapping[str, str],
) -> dict:
    meta = params.get("_meta")
    if not isinstance(meta, dict) or meta.get(VERSION) != PROTOCOL:
        raise TaskProtocolError(-32022, "Unsupported MCP protocol version", data={"supported": [PROTOCOL]})
    caps = meta.get(CAPABILITIES)
    if not isinstance(caps, dict):
        raise TaskProtocolError(-32602, "Missing MCP client capabilities")
    if method == "server/discover":
        return {
            "supportedVersions": [PROTOCOL], "capabilities": {"tools": {}, "extensions": {EXTENSION: {}}},
            "ttlMs": 0, "cacheScope": "private",
        }
    if method == "tools/list":
        return {"tools": [{
            "name": TOOL_NAME, "description": "Start the synthetic release as an MCP task.",
            "inputSchema": {"type": "object", "properties": TOOL_PROPERTIES, "required": list(TOOL_PROPERTIES)},
        }, {
            "name": LOOKUP_TOOL, "description": "Read a release's MCP task handle with the root control credential.",
            "inputSchema": {"type": "object", "properties": {"execution_id": {"type": "string"}},
                            "required": ["execution_id"]},
        }, {
            "name": STOP_ADMISSION_TOOL, "description": "Close native release admission with the root control credential.",
            "inputSchema": {"type": "object", "properties": {"root_id": {"type": "string"},
                                                             "execution_id": {"type": "string"}},
                            "required": ["root_id", "execution_id"]},
        }], "ttlMs": 0, "cacheScope": "private"}
    if method == "tools/call" and params.get("name") == LOOKUP_TOOL:
        return _lookup_task(db, params.get("arguments"), control_token)
    if method == "tools/call" and params.get("name") == STOP_ADMISSION_TOOL:
        args = params.get("arguments")
        if not isinstance(args, dict) or not all(
            isinstance(args.get(key), str) and args[key] for key in ("root_id", "execution_id")
        ):
            raise TaskProtocolError(-32602, "Expected a root and release ID")
        try:
            stop = stop_native_release_admission(db, args["root_id"], args["execution_id"], control_token=control_token)
        except AuthorityDenied:
            raise TaskProtocolError(-32602, "Release Stop unavailable") from None
        return {"content": [], "structuredContent": stop}
    if method not in {"tools/call", "tasks/get", "tasks/cancel", "tasks/update"}:
        raise TaskProtocolError(-32601, "Method not found")
    extensions = caps.get("extensions")
    if not isinstance(extensions, dict) or EXTENSION not in extensions:
        raise TaskProtocolError(-32021, "MCP Tasks is required", data={
            "requiredCapabilities": {"extensions": {EXTENSION: {}}},
        })
    if method == "tools/call":
        return _start_task(db, params, opaque_task_for=opaque_task_for, task_handles=task_handles)

    task_id = params.get("taskId")
    if not isinstance(task_id, str) or not task_id:
        raise TaskProtocolError(-32602, "Missing MCP task ID")
    try:
        if method == "tasks/cancel":
            request_native_release_cancel(db, task_id, control_token=control_token,
                                          deliver_to_worker=deliver_cancel_to_worker, cancel_in_flight=cancel_in_flight)
            return {}
        task = read_native_release_task(db, task_id, control_token=control_token)
    except (AuthorityDenied, ValueError):
        task = None
    if task is None:
        raise TaskProtocolError(-32602, "Unknown MCP task")
    if method == "tasks/update":
        if not isinstance(params.get("inputResponses"), dict):
            raise TaskProtocolError(-32602, "Expected inputResponses")
        return {}  # The synthetic release never requests input.
    return _task_result(task_id, task)


def native_release_app(
    db: Path, *, drop_creation_reply_for: str | None = None, deliver_cancel_to_worker: bool = False,
    cancel_in_flight: bool = False, task_handles: Mapping[str, str] | None = None, received_cancels: list[str] | None = None,
    before_admission: Callable[[str], Awaitable[None]] | None = None,
) -> Starlette:
    fixture_handles = dict(task_handles or {})

    async def handle(request: Request):
        envelope = {"jsonrpc": "2.0", "id": None}
        status_code = 200
        try:
            try:
                call = await request.json()
            except ValueError:
                raise TaskProtocolError(-32700, "Invalid JSON") from None
            if not isinstance(call, dict) or call.get("jsonrpc") != "2.0" or not (
                type(call.get("id")) in (str, int) and isinstance(call.get("method"), str)
            ):
                raise TaskProtocolError(-32600, "Expected an MCP JSON-RPC request")
            envelope["id"] = call["id"]
            method, params = call["method"], call.get("params")
            if not isinstance(params, dict):
                raise TaskProtocolError(-32602, "Expected object params")
            meta = params.get("_meta")
            expected_name = params.get("taskId") if method.startswith("tasks/") else params.get("name")
            if received_cancels is not None and method == "tasks/cancel" and isinstance(expected_name, str):
                received_cancels.append(expected_name)
            if not isinstance(meta, dict) or (
                request.headers.get("MCP-Protocol-Version") != meta.get(VERSION)
                or request.headers.get("Mcp-Method") != method
                or expected_name is not None and request.headers.get("Mcp-Name") != expected_name
            ):
                status_code = 400
                raise TaskProtocolError(-32020, "MCP routing header mismatch")
            if before_admission is not None and method == "tools/call" and expected_name == TOOL_NAME:
                args = params.get("arguments")
                if isinstance(args, dict) and isinstance(args.get("execution_id"), str):
                    await before_admission(args["execution_id"])
            result = _dispatch(db, method, params, request.headers.get("X-LastSignal-Control"),
                               opaque_task_for=drop_creation_reply_for, deliver_cancel_to_worker=deliver_cancel_to_worker,
                               cancel_in_flight=cancel_in_flight, task_handles=fixture_handles)
            if (drop_creation_reply_for is not None and result.get("resultType") == "task"
                    and params["arguments"]["execution_id"] == drop_creation_reply_for):
                return LostReply()
            envelope["result"] = {
                "resultType": "complete", **result,
                "_meta": {"io.modelcontextprotocol/serverInfo": {"name": "lastsignal-release", "version": "1.0"}},
            }
        except TaskProtocolError as exc:
            envelope["error"] = {"code": exc.code, "message": str(exc)}
            if exc.data is not None:
                envelope["error"]["data"] = exc.data
        return JSONResponse(envelope, status_code=status_code)

    return Starlette(routes=[Route("/mcp", handle, methods=["POST"])])


async def read_mcp_result(response: httpx.Response, call_id: str | int, method: str) -> dict:
    media_type = response.headers.get("content-type", "").partition(";")[0]
    try:
        if media_type == "text/event-stream":
            reply = None
            async for event in EventSource(response).aiter_sse():
                if event.data:
                    message = event.json()
                    if isinstance(message, dict) and message.get("id") == call_id:
                        reply = message
                        break
        else:
            reply = response.json()
    except ValueError as exc:
        raise RuntimeError(f"Non-JSON MCP response for {method} (HTTP {response.status_code})") from exc
    if not isinstance(reply, dict) or reply.get("jsonrpc") != "2.0" or reply.get("id") != call_id:
        raise RuntimeError(f"Invalid MCP Tasks response for {method} (HTTP {response.status_code})")
    if "error" in reply:
        error = reply["error"]
        raise TaskProtocolError(error["code"], f"{method}: {error['message']}")
    response.raise_for_status()
    result = reply.get("result")
    if not isinstance(result, dict):
        raise RuntimeError(f"MCP result missing for {method}")
    return result


class NativeTaskClient:
    def __init__(self, client: httpx.AsyncClient, url: str, *, target: str | None = None):
        self.client = client
        self.url = url
        self.target = target

    def _tool_name(self, name: str) -> str:
        return f"{self.target}_{name}" if self.target else name

    def _check_task_owner(self, task_id: str) -> None:
        if self.target:
            target, delimiter, local_id = task_id.partition("+")
            if target != self.target or not delimiter or not local_id:
                raise RuntimeError("MCP task handle does not belong to this gateway target")

    async def _call(self, method: str, params: dict, *, control_token: str | None = None) -> dict:
        call_id = str(uuid4())
        headers = {
            "Accept": "application/json, text/event-stream", "MCP-Protocol-Version": PROTOCOL, "Mcp-Method": method,
        }
        name = params.get("taskId") if method.startswith("tasks/") else params.get("name")
        if name is not None:
            headers["Mcp-Name"] = name
        if control_token is not None:
            headers["X-LastSignal-Control"] = control_token
        payload = {**params, "_meta": {
            VERSION: PROTOCOL, CAPABILITIES: {"extensions": {EXTENSION: {}}},
            "io.modelcontextprotocol/clientInfo": {"name": "lastsignal-tasks-client", "version": "1.0"},
        }}
        response = await self.client.post(self.url, headers=headers, json={
            "jsonrpc": "2.0", "id": call_id, "method": method, "params": payload,
        })
        return await read_mcp_result(response, call_id, method)

    async def discover(self) -> None:
        info = await self._call("server/discover", {})
        capabilities = info.get("capabilities", {})
        if PROTOCOL not in info.get("supportedVersions", ()) or EXTENSION not in capabilities.get("extensions", {}):
            raise RuntimeError("agentgateway route did not advertise the 2026-07-28 MCP Tasks extension")

    async def start(self, arguments: dict) -> str:
        result = await self._call("tools/call", {"name": self._tool_name(TOOL_NAME), "arguments": arguments})
        evidence = result.get("structuredContent")
        if result.get("isError") is True and evidence == {
            "execution_id": arguments.get("execution_id"), "state": STOPPED_BEFORE_ACCEPTANCE, "commit_seq": None,
        }:
            raise NativeReleaseStopped("Stop closed native release admission")
        task_id = result.get("taskId")
        if result.get("resultType") != "task" or not isinstance(task_id, str) or not task_id:
            raise RuntimeError("The release tool did not return a native MCP task handle")
        self._check_task_owner(task_id)
        return task_id

    async def lookup(self, execution_id: str, *, control_token: str) -> str:
        result = await self._call("tools/call", {"name": self._tool_name(LOOKUP_TOOL), "arguments": {"execution_id": execution_id}},
                                  control_token=control_token)
        evidence = result.get("structuredContent")
        if result.get("resultType") != "complete" or result.get("isError") is True or not isinstance(evidence, dict) or (
            evidence.get("execution_id") != execution_id or not isinstance(evidence.get("task_id"), str)
            or not evidence["task_id"]
        ):
            raise RuntimeError("MCP task lookup did not return a handle for this release")
        # This application tool returns an owner-local ID in structuredContent.
        # Agentgateway qualifies native task responses, so reapply the configured route's target here.
        return self._qualify_task_id(evidence["task_id"])

    def _qualify_task_id(self, task_id: str) -> str:
        return f"{self.target}+{task_id}" if self.target else task_id

    async def stop_admission(self, root_id: str, execution_id: str, *, control_token: str) -> dict:
        result = await self._call("tools/call", {
            "name": self._tool_name(STOP_ADMISSION_TOOL),
            "arguments": {"root_id": root_id, "execution_id": execution_id},
        }, control_token=control_token)
        stop = result.get("structuredContent")
        if result.get("resultType") != "complete" or result.get("isError") is True or not isinstance(stop, dict) or (
            stop.get("root_id") != root_id or stop.get("execution_id") != execution_id
            or type(stop.get("stop_seq")) is not int or stop["stop_seq"] <= 0 or "task_id" not in stop
            or (stop["task_id"] is not None and not (isinstance(stop["task_id"], str) and stop["task_id"]))
        ):
            raise RuntimeError("MCP did not return admission Stop evidence for this release")
        return {**stop, "task_id": self._qualify_task_id(stop["task_id"]) if stop["task_id"] is not None else None}

    async def cancel(self, task_id: str, *, control_token: str) -> str:
        self._check_task_owner(task_id)
        result = await self._call("tasks/cancel", {"taskId": task_id}, control_token=control_token)
        if result.get("resultType") != "complete" or set(result) - {"resultType", "_meta"}:
            raise RuntimeError("Unexpected MCP tasks/cancel acknowledgement")
        return "acknowledged"

    async def status(self, task_id: str, *, control_token: str) -> dict:
        self._check_task_owner(task_id)
        result = await self._call("tasks/get", {"taskId": task_id}, control_token=control_token)
        if result.get("resultType") != "complete" or result.get("taskId") != task_id:
            raise RuntimeError("MCP status did not match the returned task handle")
        return result
