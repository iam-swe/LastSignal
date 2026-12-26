# LastSignal

Verifiable distributed cancellation across the agentic AI ecosystem.

## Phase 2: execution registry and lineage

```bash
uv sync
uv run python demo.py --lineage
```

The demo registers a controller and two scripted branches. The test branch
records a simulated sandbox run. The release branch submits a simulated release
through MCP, passing the release agent's execution ID as its parent.

```text
controller
├── test_agent
│   └── sandbox
└── release_agent
    └── mcp_release
```

When the controller stops, its registry state is `cancelled` and the release job
is still `running`. The test gate then lets the worker commit the effect and
record the job as `succeeded`. The demo prints the complete tree from SQLite,
including each execution's ID, parent ID, root ID, kind, and final state.

The registry API in `ledger.py` provides `create_execution`,
`transition_execution`, `get_execution`, and `descendants`. Call `init_db` with
a SQLite path before using it. Executions start `queued`, can move to `running`,
and finish as `succeeded`, `failed`, or `cancelled`. Queued executions can
also be cancelled directly. Descendant lookup works for any execution ID and
returns descendants at every depth, with parents listed first.
With a retained database, a new process can query the same tree.

The MCP `start_release` tool accepts an optional `parent_execution_id`. Omitting
it creates a standalone release execution. The worker updates the job and its
registry entry together, while the existing status tool still reports a
successful simulated deployment as `committed`. Initialization registers any
pre-existing Phase 1 jobs as standalone executions.

## Phase 1: cancellation baseline

This is a deliberately small research experiment, not an agent framework.
It uses an actual local Streamable HTTP MCP server, a scripted Python controller,
and an independent worker process. No LLM credentials, cloud infrastructure,
or real deployment are involved.

### Run (macOS/Linux, Python 3.12, uv)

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
- Registry transitions record local lifecycle changes. Distributed cancellation
  propagation and execution authority are later phases. The demo uses scripted
  agents and a simulated sandbox entry.
- A single worker, a local loopback port and one controlled transaction are
  deliberately chosen to isolate the baseline.

## Files

- `ledger.py`: execution registry, job lifecycle transactions, and effect evidence.
- `mcp_server.py`: ordinary MCP tools that accept a parent execution ID.
- `worker.py`: independent mock deployment executor.
- `demo.py`: scripted agent/controller, deterministic test schedule and assertions.

## Tests

```bash
uv run python -m unittest discover -s tests
```

Phase 3 will use the registered lineage to propagate cancellation to delegated work.
