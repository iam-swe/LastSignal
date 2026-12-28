"""Deterministic model providers and the Open Responses stream consumer."""

import asyncio
import json
from time import time
from uuid import uuid4

import httpx
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, StreamingResponse
from starlette.routing import Route


REVIEW_MODEL = "gpt-lastsig-review"
LATE_MODEL = "gpt-lastsig-late"
CANCELLATION_PROBE = "Observe client-side cancellation."
POLICY_MARKER = "lastsignal-release-review-v1"
SKILL_MARKER = "lastsignal-review-ready"


def _sse(kind: str, **fields) -> str:
    return f"event: {kind}\ndata: {json.dumps({'type': kind, **fields})}\n\n"


class ModelProviders:
    def __init__(self, late_id: str, *, review_state: str = "running"):
        self.late_id = late_id
        self.review_state = review_state
        self.release_delayed_output = asyncio.Event()
        self.client_disconnect_observed = asyncio.Event()
        self.primary_failures = 0
        self.fallback_streams = 0
        self.reviewed_release = False
        self.project_context_seen = False
        self.skill_context_seen = False
        self.review_tools: set[str] = set()
        self.primary = Starlette(routes=[Route("/v1/responses", self.fail_primary, methods=["POST"])])
        self.fallback = Starlette(routes=[
            Route("/v1/chat/completions", self.chat, methods=["POST"]),
            Route("/v1/responses", self.responses, methods=["POST"]),
        ])

    async def fail_primary(self, request: Request):
        self.primary_failures += 1
        return JSONResponse({"error": {"message": "Deterministic provider unavailable"}}, status_code=503)

    async def chat(self, request: Request):
        body = await request.json()
        messages = body.get("messages", [])
        context = json.dumps(messages)
        self.project_context_seen |= POLICY_MARKER in context
        tool_messages = " ".join(json.dumps(msg) for msg in messages if msg.get("role") == "tool")
        self.skill_context_seen |= SKILL_MARKER in tool_messages
        self.reviewed_release |= "execution_id" in tool_messages and self.review_state in tool_messages
        functions = [tool["function"] for tool in body.get("tools", []) if "function" in tool]
        names = [function["name"] for function in functions]
        self.review_tools.update(names)
        skill = next((name for name in names if name.endswith("__load_skill") or name == "load_skill"), None)
        review = next((function["name"] for function in functions
                       if "synthetic release selected by the Phase 6 harness" in function.get("description", "")), None)
        message = {"role": "assistant", "content": "LastSignal release reviewed."}
        finish = "stop"
        function = None
        if not self.skill_context_seen and skill:
            function = {"name": skill, "arguments": json.dumps({"name": "lastsignal-release-review"})}
        elif not self.reviewed_release and review:
            function = {"name": review, "arguments": "{}"}
        if function:
            finish = "tool_calls"
            message = {"role": "assistant", "content": None, "tool_calls": [
                {"id": f"call_{uuid4().hex}", "type": "function", "function": function},
            ]}
        base = {"id": f"chatcmpl-{uuid4().hex}", "created": int(time()), "model": REVIEW_MODEL}
        if not body.get("stream"):
            return JSONResponse({
                **base, "object": "chat.completion",
                "choices": [{"index": 0, "message": message, "finish_reason": finish}],
                "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2},
            })

        async def generate():
            delta = dict(message)
            if function:
                delta["tool_calls"][0]["index"] = 0
            for choice in (
                {"index": 0, "delta": delta, "finish_reason": None},
                {"index": 0, "delta": {}, "finish_reason": finish},
            ):
                yield f"data: {json.dumps({**base, 'object': 'chat.completion.chunk', 'choices': [choice]})}\n\n"
            yield "data: [DONE]\n\n"

        return StreamingResponse(generate(), media_type="text/event-stream")

    async def responses(self, request: Request):
        body = await request.json()
        if body.get("model") != LATE_MODEL or body.get("stream") is not True:
            return JSONResponse({"error": {"message": "Expected the delayed Responses stream"}}, status_code=400)
        cancellation_probe = body.get("input") == CANCELLATION_PROBE
        if not cancellation_probe:
            self.fallback_streams += 1
        response_id = f"resp_{uuid4().hex}"
        response = {
            "id": response_id, "object": "response", "created_at": int(time()), "model": LATE_MODEL,
            "status": "in_progress", "output": [], "error": None, "incomplete_details": None,
            "parallel_tool_calls": False, "tools": [], "tool_choice": "auto",
        }
        item = {
            "id": f"fc_{uuid4().hex}", "call_id": f"call_{uuid4().hex}",
            "type": "function_call", "name": "start_release", "status": "in_progress", "arguments": "",
        }
        arguments = json.dumps({"execution_id": self.late_id})
        completed = {**item, "status": "completed", "arguments": arguments}

        async def generate():
            if cancellation_probe:
                try:
                    yield _sse("response.created", response=response, sequence_number=0)
                    await asyncio.Future()
                finally:
                    self.client_disconnect_observed.set()
                return
            yield _sse("response.created", response=response, sequence_number=0)
            await self.release_delayed_output.wait()
            yield _sse("response.output_item.added", item=item, output_index=0, sequence_number=1)
            yield _sse("response.function_call_arguments.done", item_id=item["id"], output_index=0,
                       arguments=arguments, name=item["name"], sequence_number=2)
            yield _sse("response.output_item.done", item=completed, output_index=0, sequence_number=3)
            yield _sse("response.completed", sequence_number=4, response={
                **response, "status": "completed", "output": [completed],
                "usage": {"input_tokens": 1, "input_tokens_details": {"cached_tokens": 0},
                          "output_tokens": 1, "output_tokens_details": {"reasoning_tokens": 0}, "total_tokens": 2},
            })
            yield "data: [DONE]\n\n"

        return StreamingResponse(generate(), media_type="text/event-stream")


async def read_late_release(
    client: httpx.AsyncClient, router: str, started: asyncio.Event, *, cancellation_probe: bool = False
) -> str:
    """Read a completed function-call item, correlated to the Responses stream."""
    async with client.stream("POST", f"{router}/v1/responses", json={
        "model": LATE_MODEL,
        "input": CANCELLATION_PROBE if cancellation_probe else "Propose the next synthetic release.",
        "stream": True,
        "tools": [{"type": "function", "name": "start_release", "parameters": {
            "type": "object", "properties": {"execution_id": {"type": "string"}},
            "required": ["execution_id"], "additionalProperties": False,
        }}],
    }) as response:
        response.raise_for_status()
        response_id = None
        call = None
        async for line in response.aiter_lines():
            if not line.startswith("data: ") or line == "data: [DONE]":
                continue
            event = json.loads(line.removeprefix("data: "))
            if event["type"] == "response.created":
                response_id = event["response"]["id"]
                started.set()
            elif event["type"] == "response.output_item.done":
                item = event["item"]
                if item["type"] == "function_call" and item["name"] == "start_release":
                    call = item
            elif event["type"] == "response.completed":
                if (response_id is not None and event["response"]["id"] == response_id
                        and call is not None and call in event["response"]["output"]):
                    return json.loads(call["arguments"])["execution_id"]
                break
    raise RuntimeError("The Open Responses stream did not complete the expected release proposal")
