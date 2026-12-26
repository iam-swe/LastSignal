# LastSignal

Verifiable distributed cancellation across the agentic AI ecosystem.

## Phase 1: cancellation baseline

This is a deliberately small research experiment, not an agent framework.
It uses an actual local Streamable HTTP MCP server, a scripted Python controller,
and an independent worker process. No LLM credentials, cloud infrastructure,
or real deployment are involved.

## Run (macOS/Linux, Python 3.12, uv)

```bash
uv sync
uv run python demo.py
```

The MCP Python SDK is pinned to version 1.29.0 for this particular experiment; no model API keys are needed.

The script starts and stops its own server and worker. It creates a temporary
SQLite evidence ledger and prints events in persisted sequence order.
It does not modify projects or external systems.

Expected order:

1. job_accepted
2. worker_claimed
3. controller_cancelled
4. test_gate_released
5. effect_committed

The final assertion establishes that a *simulated* deployment write occurred
after the local controller cancelled. The test gate forces this schedule without
depending on arbitrary timing. The word PASS means the failure mode was reproduced.

## Important boundaries

- The MCP client really calls an ordinary `start_release` tool. It receives a
  normal completed tool response containing a job identifier. This is NOT an
  MCP Tasks extension result or a defect in MCP cancellation.
- Cancellation is of the scripted local controller waiting after submission,
  not of the remote job. The worker is independently running.
- SQLite is the test oracle, not a production distributed ledger; we compare
  commit sequence numbers, not wall-clock timestamps. The harness releases a
  deliberate test barrier after cancellation. The temporary database is deleted.
- No actual revocation, gateway, Goose, A2A or sandbox integration exists yet.
- A single worker, a local loopback port and one controlled transaction are
  deliberately chosen to isolate the baseline.

## Files

- `ledger.py`: control observations, mock jobs, independent effect table.
- `mcp_server.py`: ordinary MCP tools, with no authority revocation.
- `worker.py`: independent mock deployment executor.
- `demo.py`: scripted agent/controller, deterministic test schedule and assertions.

## Next step

Add execution authority and epoch to the registry. Update the worker's commit
transaction to check authorization at the effect boundary. Compare this same
schedule with and without revocation; then test native async MCP Tasks and A2A
delegation separately. Do not claim a protocol defect from this baseline alone.
