"""Stateful admission at agentgateway's pinned ExtMCP interface."""

from collections import Counter
from collections.abc import Mapping
import json
import sqlite3
from pathlib import Path

import grpc

from ledger import AuthorityDenied, ExecutionGrant, check_release_grant
from aaif_integration.native_tasks import LOOKUP_TOOL, STOP_ADMISSION_TOOL

messages, services = grpc.protos_and_services("aaif_integration/ext_mcp.proto")


class ReleasePolicy(services.ExtMcpServicer):
    def __init__(self, db: str | Path, *, target_databases: Mapping[str, Path] | None = None):
        self.db = db
        self.target_databases = target_databases
        self.denials = 0
        self.admitted_release_ids: set[str] = set()
        self.release_submission_attempts: Counter[str] = Counter()

    async def CheckRequest(self, request, context):
        try:
            params = json.loads(request.mcp_request)
            if request.method != "tools/call" or not isinstance(params, dict):
                raise ValueError("Invalid MCP tool request")
            tool = params.get("name")
            if tool == "start_release":
                args = params.get("arguments")
                if (not isinstance(args, dict) or type(args.get("grant_epoch")) is not int
                        or not isinstance(args.get("grant_token"), str)
                        or not isinstance(args.get("execution_id"), str)
                        or not isinstance(args.get("parent_execution_id"), str)):
                    raise AuthorityDenied("Execution grant required")
                self.release_submission_attempts[args["execution_id"]] += 1
                db = self.db
                if self.target_databases is not None:
                    if len(request.service_names) != 1 or request.service_names[0] not in self.target_databases:
                        raise AuthorityDenied("Expected one configured release owner")
                    db = self.target_databases[request.service_names[0]]
                check_release_grant(
                    db, args["parent_execution_id"], ExecutionGrant(args["grant_epoch"], args["grant_token"])
                )
                self.admitted_release_ids.add(args["execution_id"])
            elif tool not in ("get_release_status", "cancel_release", "revoke_execution", "review_release",
                              LOOKUP_TOOL, STOP_ADMISSION_TOOL):
                raise AuthorityDenied("Unknown LastSignal tool")
        except (ValueError, sqlite3.Error):
            self.denials += 1
            return messages.McpRequestResult(error=messages.AuthorizationError(
                code=messages.AuthorizationError.PERMISSION_DENIED,
                reason="LastSignal execution authority denied admission",
            ))
        return messages.McpRequestResult(**{"pass": messages.Pass()})


async def start_policy(db: str | Path, *, target_databases: Mapping[str, Path] | None = None):
    policy = ReleasePolicy(db, target_databases=target_databases)
    server = grpc.aio.server()
    services.add_ExtMcpServicer_to_server(policy, server)
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    return server, port, policy
