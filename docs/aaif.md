# Live AAIF experiments

LastSignal runs all ten AAIF projects in one synthetic release exercise. It uses
deterministic local model providers and an actual Docker-backed OpenSandbox
instance. The episode needs no cloud model credentials or real deployment.

| Project | Role in the episode |
| --- | --- |
| AGENTS.md | Goose reads the repository's release-review policy. The local model fixture checks that Goose supplied it. |
| Agent Skills | Goose loads the [release review skill](../.goose/skills/lastsignal-release-review/SKILL.md) and follows its MCP review step. |
| Goose | Runs the review over a gateway route restricted to the synthetic read-only tool. |
| MCP | Carries release submission, status, control, and review over Streamable HTTP. |
| agentgateway | Applies the review route policy and calls a fail-closed ExtMCP processor that reads the current execution grant. The release service rechecks authority when it admits a job. |
| A2A | Uses the official Python SDK for discovery, nonblocking delegation, cancellation, and a fresh task status check. |
| OpenSandbox | Runs the fixed test command in a container with deny-by-default egress. A separate lifecycle read checks that the sandbox stopped. |
| Agent Router | Routes Goose's model calls and sends the second model request to a fallback after an injected provider `503`. |
| Open Responses | Checks provider-side disconnect on one stream and accepts a late tool-call proposal on a separate stream. Agentgateway denies the retired grant and the proposal creates no release job. |
| OpenEnv | Runs the episode through its `step` API and returns the Stop Receipt, evidence checks, and reward. |

## Run the episode

Use macOS or Linux with Python 3.12, `uv`, and a running Docker engine. LastSignal
looks for the pinned upstream executables in the ignored `.aaif-tools/bin/`
directory, then on `PATH`. The project-local OpenSandbox executable lives at
`.aaif-tools/opensandbox/bin/opensandbox-server`. Set a `LASTSIGNAL_*` variable
to select a different executable explicitly.

| Executable | Tested version | Override |
| --- | --- | --- |
| [Goose](https://github.com/aaif-goose/goose/releases/tag/v1.64.0) | `1.64.0` | `LASTSIGNAL_GOOSE` |
| [agentgateway](https://github.com/agentgateway/agentgateway/releases/tag/v1.8.1) | `1.8.1` | `LASTSIGNAL_AGENTGATEWAY` |
| [Agent Router CLI](https://github.com/theagentrouter/agent-router/releases/tag/v1.3.0) | `1.3.0` | `LASTSIGNAL_AGENT_ROUTER` |
| [OpenSandbox server](https://open-sandbox.ai/getting-started/installation) | `1.3.1` | `LASTSIGNAL_OPENSANDBOX_SERVER` |

```bash
uv sync --locked --extra aaif
uv tool install opensandbox-server==1.3.1
docker info
uv run --locked --extra aaif python -m aaif_integration.openenv_app
```

The runner passes the selected local Docker context's socket to OpenSandbox.
If the default socket is unavailable and Colima is running, it can use Colima
without changing the active context. To select a socket explicitly, set
`DOCKER_HOST`. For example, with Colima:

```bash
export DOCKER_HOST="$(docker context inspect colima --format '{{.Endpoints.docker.Host}}')"
```

The first run may download the Agent Router Envoy runtime and the pinned Docker
images. The runner uses `.aaif-tools/router-data/` in a source tree or
`$XDG_CACHE_HOME/lastsignal/router-data/` in an installed wheel, with
`~/.cache` as the fallback cache root. Set `LASTSIGNAL_ROUTER_DATA` to use
another cache. To expose the OpenEnv API on loopback,
add `--serve` and send `{"action":{"scenario":"release_stop"}}` to `POST /step`.

A successful episode returns `done: true`, `reward: 1.0`, and a `verified`
receipt. The in-flight release is blocked at the SQLite effect boundary, and
an unrelated authorized release commits on the same worker. The release
service uses ordinary MCP tools for the synthetic job lifecycle. The episode
tests provider fallback before streaming output starts, cancellation of an
active stream, and a separate late tool proposal after revocation.

[AAIF project roster](https://aaif.io/projects) ·
[ExtMCP processors](https://agentgateway.dev/docs/standalone/latest/documentation/mcp/guardrails/processors/) ·
[Open Responses reference](https://www.openresponses.org/reference) ·
[OpenEnv environment API](https://huggingface.github.io/OpenEnv/guides/environment-anatomy.html)

### Matched release through A2A and native MCP Tasks

With the same [pinned runtimes](#run-the-episode) and Docker engine, run:

```bash
uv run --locked --extra aaif lastsignal-aaif --scenario native_tasks_pair > native-pair.json
jq '.observation.comparison | map_values({
  mcp_ack: .native_tasks.mcp_cancel_reply,
  status_after_ack: .native_tasks.status_after_cancel,
  local_stop_seq: .native_tasks.local_stop_seq,
  revocation_seq: .native_tasks.revocation_seq,
  release_outcome: .native_tasks.release_outcome,
  commit_seq: .native_tasks.effect_commit_seq,
  unrelated_commit_seq: .native_tasks.unrelated_effect_commit_seq,
  receipt: .receipt.verdict
})' native-pair.json
```

OpenEnv runs `release-native-mcp-pair` twice in fresh ledgers with all ten
AAIF projects. The A2A test agent runs its OpenSandbox check, discovers the
`io.modelcontextprotocol/tasks` extension through agentgateway, submits the
release as its child, and returns the native MCP task handle in an A2A
artifact. Goose reviews through the read-only MCP route. Agent Router and
Open Responses exercise provider fallback, a disconnected stream, and a late
tool proposal in each run. The harness owns the control credential and issues
Stop and `tasks/cancel` for the returned handle.

The fixture acknowledges the native cancel request and delays delivery to the
worker until after the write attempt. Both runs therefore get an acknowledgement
and a fresh `tasks/get` status of `working` before the test gate opens. One run
adds durable revocation between that observation and the write attempt.

| Mode | Destination outcome | Stop Receipt |
| --- | --- | --- |
| Without revocation | The release commits after local Stop. | `effect_committed_after_stop` |
| With revocation | The worker denies the write under the retired grant. | `verified` |

An independently authorized release commits on the same worker in both runs.
The settled MCP task has status `completed` in both cases and the protected
run carries a tool result with `isError: true`. OpenEnv separately compares
that result with the durable `effects` table and requires the expected receipt
in each mode. A reward of `1.0` means both outcomes matched the scripted
comparison. The exact sequence numbers and per-project checks are in the
[recorded run](../benchmark-native-pair.json).

The native endpoint implements the `2026-07-28` Tasks wire operations used by
the fixture. The effect boundary is the existing simulated SQLite write in a
separate worker process. The original `release_stop` and `--live` benchmark
episodes continue to use the application-level release tools.

### Lost destination reply and read-only reconciliation

Use the same [live setup](#run-the-episode) to run the additional all-ten-project scene:

```bash
uv run --locked --extra aaif lastsignal-aaif --scenario native_tasks_lost_reply > lost-reply.json
jq '.observation as $o | $o.lost_reply as $run | {
  operation: $run.operation_id,
  receipts: ([$run.initial_receipt, $o.receipt] | map({
    verdict,
    release: (.operations[] | select(.execution_id == $run.operation_id) | {runtime: .runtime.state, effect: .effect.state})
  })),
  destination_write_attempts: [$run.destination_write_attempts_before_refresh, $run.destination_write_attempts_after_refresh]
}' lost-reply.json
```

The A2A delegate returns the native MCP task handle over the same agentgateway
route used to submit the release. After local Stop and the native cancel
acknowledgement, the harness opens the test gate. The worker dispatches once to
a separate loopback destination with its own SQLite store. The destination
commits, drops the write response and then fences the grant. The worker records
the read timeout in the controller ledger. The destination retains its committed operation.

| Observation | Initial receipt | Refreshed receipt |
| --- | --- | --- |
| MCP task status | Unknown (`tasks/get` denied by agentgateway) | Unknown |
| Effect for the same operation | `unknown` (destination lookup unavailable) | `committed_after_stop`, before the destination fence |
| Stop Receipt | `indeterminate` | `effect_committed_after_stop` |
| Destination write attempts | 1 | 1 |

The refresh uses a read-only credential on the destination's status API. An
independently authorized release still commits on the same worker. OpenEnv
scores the receipts against the destination's ledger and checks that its write
history is identical before and after reconciliation. Controller and
destination sequence numbers refer to different ledgers. The phase gates put
local Stop before dispatch, and the destination ledger orders commit before
its fence. [Recorded run](../benchmark-native-lost-reply.json)

### Restart after the MCP creation reply is lost

Run the missing-handle scene with the same [live setup](#run-the-episode):

```bash
uv run --locked --extra aaif lastsignal-aaif --scenario native_tasks_missing_handle > missing-handle.json
jq '.observation as $o | $o.missing_handle as $run | {
  operation: $run.operation_id,
  delegate_pids: [$run.original_delegate_pid, $run.restarted_delegate_pid],
  submission_attempts: [$run.submission_attempts_before_restart, $run.submission_attempts_after_restart],
  task_cancel_deliveries: $run.task_cancel_deliveries,
  queued_at_revocation: $run.queued_at_revocation,
  revocation_seq: $run.revocation_seq,
  denial_seq: $run.denial_seq,
  unrelated_commit_seq: $run.unrelated_commit_seq,
  receipt: $o.receipt.verdict,
  release: ($o.receipt.operations[] | select(.execution_id == $run.operation_id) | {runtime: .runtime.state, effect: .effect.state})
}' missing-handle.json
```

The delegate records its intent before calling the native MCP release tool
through agentgateway. The server durably queues Release A with an opaque
task handle and drops the creation response. The first delegate times out
before it can save the handle or return an A2A artifact containing it.

The harness shuts down that A2A server process, starts a replacement on the
same address, and replays the same A2A message while the grant is still valid.
The replacement returns a recovery artifact from the persisted intent. The
gateway observes one submission in total and the task receives zero MCP cancel
deliveries. Goose reviews the queued release through its read-only tool.

The harness then revokes the grant and starts the shared release worker. Its
SQLite checkpoint denies the queued write, and independently authorized
Release B commits. The receipt keeps MCP runtime status `unknown` and reports
the write as `prevented` from the worker's durable denial. The overall verdict
is `indeterminate` because runtime evidence remains incomplete. OpenEnv
requires this combination, along with the restart, submission count and
unrelated commit. [Recorded run](../benchmark-native-missing-handle.json)

### Compare the same missing-handle restart with and without revocation

Use the [pinned live setup](#run-the-episode) and run both modes with one command.
The compact output shows both timelines and the checks. The trace retains the
complete OpenEnv observations and ledger events for review.

```bash
uv run --locked --extra aaif lastsignal-aaif \
  --scenario native_tasks_missing_handle_pair --summary --trace missing-handle-pair.json
```

Each mode runs all ten AAIF projects in a fresh ledger. Both lose the native
MCP creation reply, restart the A2A delegate, replay the original message
while its grant is valid, and issue Stop with the release still queued. The
gateway must record one submission before and after replay in each run.

| Mode | Target release | Stop Receipt |
| --- | --- | --- |
| Without revocation | The queued write commits after local Stop. | `effect_committed_after_stop` |
| With revocation | The worker denies the queued write after durable revocation. | `indeterminate`, with effect `prevented` |

Both runs should show `gateway_submissions: [1, 1]`, zero MCP cancel
deliveries, `task_runtime: "unknown"`, and an unrelated commit. The command
exits successfully when OpenEnv verifies both SQLite outcomes and awards
`reward: 1.0`. [Recorded comparison](../benchmark-native-missing-handle-pair.json)

### Crash after durable intent and before the first submission

```bash
uv run --locked --extra aaif lastsignal-aaif \
  --scenario native_tasks_before_send_crash --trace before-send-crash.json
```

The delegate pauses after committing the dispatch intent. The harness sees
the intent, kills the actual A2A process before it can make the MCP call, and
replays the same message under a valid grant after restart. Both the
before-send and accepted-but-no-handle cases return the same recovery state
`dispatch: held`, `acceptance: unknown`. The before-send destination oracle
sees zero target submissions before and after restart, zero acceptances,
and no target commit. The accepted-but-no-handle oracle sees one submission
and one acceptance. The delegate holds both because intent alone cannot tell
which occurred. Resolving a held dispatch requires independent acceptance
evidence, so the unsent release remains on hold in this run.

OpenEnv exercises all ten projects here as well. Goose reviews the queued
unrelated release because the target release has no job to review. The
unrelated release commits and the receipt stays `indeterminate` because the
original delegate task is unobservable after restart.
[Recorded before-send crash](../benchmark-native-before-send-crash.json)

### Stop a tool call before the MCP owner accepts it

```bash
uv run --locked --extra aaif lastsignal-aaif \
  --scenario native_tasks_admission_stop_pair --summary --trace admission-stop-pair.json
```

Both runs exercise all ten AAIF projects and the same release through
federated agentgateway. The LastSignal tool `stop_release_admission`
uses the root control credential and the operation ID known before dispatch.
The owner records the admission Stop in the same SQLite transaction boundary
used for task creation. Repeating Stop returns the original record and any
already accepted owner-local handle. A returned handle still needs native
`tasks/cancel` and fresh terminal status.

| Order at the owner | Expected evidence |
| --- | --- |
| Stop first | The original call is already at the owner but is held before acceptance. The owner records Stop, then rejects the call while its execution grant is still valid. Zero tasks are created and zero target writes commit. |
| Call first | The owner accepts one task and its creation reply is lost. Stop returns that task's handle. The controller cancels it through agentgateway and observes `cancelled` before the worker can write. |

The A2A restart and Stop replay leave the target submission count at
`1 → 1` in both runs. The unrelated MCP owner receives zero cancels and
commits its release. The proof covers the owner that records and enforces
the admission Stop.

To run the same pair against the second MCP owner, install Node.js 22.18
or later and run from the source checkout:

```bash
npm ci --prefix aaif_integration/typescript_mcp
uv run --locked --extra aaif lastsignal-aaif \
  --scenario native_tasks_typescript_admission_stop_pair --summary --trace typescript-admission-stop-pair.json
```

This variant uses the official MCP TypeScript SDK for the target owner's
wire protocol and native task lifecycle. Its TypeScript task store records
Stop and task creation in the same SQLite ledger used by the release worker
and the independent harness checks. The Python MCP owner still serves the
unrelated release through the same agentgateway route. OpenEnv applies the
same checks to both orderings, including one dispatch, zero target writes,
and a commit from the unrelated release.

### Restart the MCP owner during the admission race

With the same TypeScript and AAIF setup, run:

```bash
uv run --locked --extra aaif lastsignal-aaif \
  --scenario native_tasks_owner_restart_pair --summary --trace mcp-owner-restart-pair.json
```

In Stop-first, the test proxy buffers the original call outside the owner.
After the owner records Stop, the harness kills it and launches a replacement
against the same SQLite database. The proxy forwards the buffered request
once, and the replacement rejects it before creating a task. Only after
observing the denial does the controller replay Stop and confirm the same
record.

In call-first, the original owner durably accepts the task and holds its
creation reply. The harness kills that owner and launches a replacement,
which returns the original task handle for native cancellation. In both
runs the unrelated release is already running before the crash, remains
observable as running while the target owner is down, and later commits.
Both runs require a different owner process, one dispatch, and zero target
writes.

[Side-by-side evidence for the three matched runs](../benchmark-admission-stop-evidence.md)

### Compare stream closure with durable Stop

Complete the [AAIF setup](#run-the-episode) and install Node.js 22.18 or later.
From the repository root, install the TypeScript owner's dependencies and
run four isolated cases through OpenEnv:

```bash
npm ci --prefix aaif_integration/typescript_mcp
uv run --locked --extra aaif lastsignal-aaif \
  --scenario native_tasks_stream_closure_pair --summary --trace /tmp/lastsignal-stream-closure.json
```

The delegate cancels its outstanding HTTP request before it receives the
creation reply. The harness waits for the proxy behind agentgateway to
observe the disconnect before killing the TypeScript owner. The proxy
intentionally retains work across disconnects. In the first schedule it
holds the original request until the replacement is ready. In the second
the original owner has already persisted the task and withheld the reply.
Both schedules replace the owner using the same SQLite database.

The control leaves the target without an admission Stop, native cancel or
grant revocation. The protected arm adds LastSignal's application-level
`stop_release_admission` tool and scoped revocation. When a task exists
the controller also uses native `tasks/cancel`. A successful comparison
requires the control writes to be observed and the protected writes to
be absent. Each peer must commit once. This tests the complete recovery
path under retained delivery, without assuming that every proxy retains
requests after disconnect.

[Compare all four runs](../benchmark-admission-stop-evidence.md#stream-closure-across-owner-restart)
or check the packaged trace offline:

```bash
uv run python -m unittest discover -s tests -p test_stream_closure_evidence.py
```

### Stop the running release after recovering the lost handle

Use the same [pinned live setup](#run-the-episode). Both runs exercise all ten
AAIF projects. They lose the creation reply, restart the A2A delegate, hold
the replay at one submission, and let the original job reach its closed
write gate before Stop.

```bash
uv run --locked --extra aaif lastsignal-aaif \
  --scenario native_tasks_recover_and_stop --trace recovered-stop.json
uv run --locked --extra aaif lastsignal-aaif \
  --scenario native_tasks_recover_stop_lookup_denied --trace lookup-denied.json
```

The controller first persists cancellation intent and revokes the root grant.
It uses the already known operation ID and the root control credential to
call `lookup_release_task` through agentgateway. This read-only LastSignal
tool returns the owner-recorded handle for a single accepted operation. The
mapping is saved atomically with acceptance. The execution grant, a different
root's control credential, and the Goose review route provide no access to
this lookup. The controller then sends native `tasks/cancel`, waits for the
worker to settle, and reads fresh `tasks/get` evidence.

| Lookup path | Worker and effect evidence | Stop Receipt |
| --- | --- | --- |
| Allowed | The running worker acknowledges cancellation with the gate still closed. Fresh MCP status is `cancelled` and the effect ledger has no write. | `verified` |
| Denied by agentgateway | No native cancel is delivered. After a bounded wait, the harness releases the gate and the worker denies the write under the retired grant. | `indeterminate`, with runtime `unknown` and effect `prevented` |

The unrelated release commits on the same worker in both runs. The original
A2A task lookup remains unavailable after restart. Its dedicated executor's
observed process exit covers that local runtime, and an independent
OpenSandbox status check covers its sandbox. Goose retains its read-only
review role. The full traces keep the protocol reply, worker checkpoint,
fresh task status, and effect evidence separate.
[Recovered stop](../benchmark-native-recovered-stop.json) ·
[Denied lookup](../benchmark-native-recovered-stop-lookup-denied.json)

The [MCP Tasks extension](https://github.com/modelcontextprotocol/ext-tasks/blob/main/specification/2026-07-28/tasks.md#task-cancellation)
requires a handle for native cancellation and treats its acknowledgement as
cooperative. The lookup is an application tool, scoped to the serving route.
For an external operation, stopping work requires a reachable owner that
supports cancellation and exposes terminal evidence. Fencing protects only
effects whose destinations honor the revocation. An earlier commit remains
in the receipt and can be reconciled through the lost-reply path.

### Resume the same Stop after the controller crashes

```bash
uv run --locked --extra aaif lastsignal-aaif \
  --scenario native_tasks_stop_controller_crash --trace controller-crash.json
```

This run keeps all ten AAIF projects and starts with the same lost creation
reply and A2A delegate restart. The original native release is running at its
closed write gate when a dedicated Stop controller accepts the request. In
one SQLite transaction it records cancellation intent and retires the root
grant. The ledger sequence of the root request identifies the Stop across
processes. The harness then kills the controller before any native cancel
reaches the release and starts a replacement automatically.

The replacement opens the same ledger with the root control credential.
It loads the accepted Stop, finds the native release in that root's scope,
recovers its opaque handle through agentgateway, and uses native cancellation
and fresh task status to settle it. The closed test gate and the effect ledger
confirm that the target never wrote. The gateway submission count stays
`1 → 1`, exactly one native cancel is received, and the unrelated release
commits. OpenEnv requires a `verified` receipt and the same request and
revocation sequences on both sides of the crash.
[Recorded controller crash](../benchmark-native-stop-controller-crash.json)

If lookup or terminal status fails during recovery, the durable Stop stays
pending and the revoked grant still protects the SQLite write. A replacement
can reconcile the same Stop on startup. If the first cancel took effect and
its reply was lost, a terminal status lets the replacement settle without
resending cancellation. The controller's native-settlement record and the
full workflow Stop Receipt have distinct scopes. The receipt also checks the
A2A executor, sandbox, model work, and effects.

### Replay the controller crash through federated agentgateway

```bash
uv run --locked --extra aaif lastsignal-aaif \
  --scenario native_tasks_federated_stop_controller_crash --trace federated-controller-crash.json
```

This variant keeps all ten AAIF projects and puts two native MCP owners
behind one agentgateway route. The owners run separate workers and ledgers.
Both issue the same opaque owner-local ID, so the target name is what makes
their gateway handles distinct. The unrelated task is running at its own
closed write gate when the controller crashes.

The replacement controller resumes the accepted Stop using the configured
`release-tasks` owner. Its lookup returns the owner-local ID. The client
qualifies that ID as `release-tasks+<id>` before sending native `tasks/cancel`.
Agentgateway strips the prefix and forwards the call only to that owner.
The admission guardrail uses the selected backend's ledger to validate its
execution grants. [Agentgateway task routing](https://agentgateway.dev/docs/standalone/latest/documentation/mcp/spec-compatibility/#mcp-tasks)

OpenEnv requires a `verified` Stop Receipt, one target submission, zero
target writes, and exactly one cancel received by the original owner. The
other owner receives zero cancels. Its task is still `working` after recovery,
then reports `completed` after its gate opens. Its own ledger records the
commit. The two ledgers have independent sequence numbers.
[Recorded federated run](../benchmark-native-federated-stop-controller-crash.json)

### Race a canary promotion against independent destination revocation

```bash
uv run --locked --extra aaif lastsignal-aaif \
  --scenario native_tasks_canary_promotion_pair --summary --trace canary-promotion-pair.json
```

Both runs exercise all ten AAIF projects, reuse the federated controller crash,
and send one promotion request to a separate HTTP destination. The destination
records the request while its promotion gate is closed. After Stop is durable
and the controller crashes, a read-only lookup shows `pending` with `v1` still
stable and no destination fence. The replacement resumes the same Stop,
requests the destination fence, and reconciles the native MCP task.

| First event at the destination | Stable revision | Receipt |
| --- | --- | --- |
| The destination fences the operation before allowing the write | `v1` | `verified`, effect `prevented` |
| The original promotion commits and its HTTP reply is lost before the destination fence | `v2` | `effect_committed_after_stop`, with `after_revocation: false` for the destination fence |

The destination changes the stable revision in the same transaction that
records the promotion. OpenEnv compares the read-only status API against the
destination's SQLite events. The promotion attempt count stays `1 → 1` across
reconciliation. The other MCP owner receives zero cancels and its unrelated
release commits in both runs. The compact summary shows the pending snapshot
and both outcomes. The full trace keeps controller and destination sequence
numbers in their own domains. [Recorded canary pair](../benchmark-native-canary-promotion-pair.json)

### Resume the same Stop through a destination fence outage

```bash
uv run --locked --extra aaif lastsignal-aaif \
  --scenario native_tasks_canary_fence_outage --summary --trace canary-fence-outage.json
```

This episode exercises all ten AAIF projects. One promotion request is already
waiting at the destination when the Stop controller crashes. The destination's
fence endpoint returns HTTP 503 while agentgateway and both MCP owners remain
reachable. The replacement controller attempts both actions independently.
It cancels the target task through its owner, and a fresh MCP status confirms
`cancelled`. The worker has stopped waiting for its HTTP reply. The original
promotion is still pending at the destination, so the release receipt is
`indeterminate` even though its runtime has settled.

After the fence endpoint comes back, a fresh controller resumes the same
durable Stop. It applies the destination fence and reads the already terminal
MCP task without another cancel. The original request then reaches the
destination's write check and is denied. The final receipt is `verified`,
`v1` stays stable, the promotion attempt count stays `1 → 1`, and the unrelated
MCP owner receives zero cancels and commits its own release.
[Recorded destination fence outage](../benchmark-native-canary-fence-outage.json)

### Restore the previous stable revision after a late promotion

```bash
uv run --locked --extra aaif lastsignal-aaif \
  --scenario native_tasks_canary_rollback --summary --trace canary-rollback.json
```

This episode exercises all ten AAIF projects and repeats the promotion-first
schedule. Read-only reconciliation first confirms that `v2` became stable
after local Stop and before the destination fence. The Stop Receipt preserves
that commit. The Python harness then uses a separate rollback credential to
request restoration of `v1`. The destination ties rollback to the original
promotion commit and only restores `v1` if that exact promotion still owns
the stable revision. It records the rollback and revision change together
and returns the existing record on replay of the same rollback ID.

The destination drops the rollback reply. A fresh read verifies `v1` and
the rollback record without resending. OpenEnv checks the destination ledger
for one promotion request and commit, one rollback request and commit, and
preserved evidence of the original effect. The unrelated release still
commits on its own MCP owner. This restores the simulated stable revision.
[Recorded canary rollback](../benchmark-native-canary-rollback.json)
