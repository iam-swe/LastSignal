# LastSignal

Verifiable distributed cancellation across the agentic AI ecosystem.

LastSignal is a research prototype for answering what happened after **Stop**.
The experiments start with a controller that stops while an independent worker
still commits a simulated release. They add lineage, cooperative cancellation,
revocable authority, and a Stop Receipt backed by runtime and effect evidence.
The [release notes](CHANGELOG.md) cover the first packaged version, `0.1.0`.
LastSignal's own code is [MIT licensed](LICENSE). The bundled agentgateway
ExtMCP protocol definition carries its upstream [Apache 2.0 license](LICENSES/agentgateway-Apache-2.0.txt).

## Quickstart

Use Python 3.12 and [uv](https://docs.astral.sh/uv/) on macOS or Linux. Run from
a checkout or the extracted Python source distribution. The local experiments
use loopback services and temporary SQLite databases. They need no Docker,
model credentials, or deployment target.

```bash
uv sync --locked
uv run --locked lastsignal-demo
uv run --locked lastsignal-demo --revoke-authority
uv run --locked lastsignal-verify
uv run --locked lastsignal-benchmark --case T03 --repetitions 1
```

| Experiment | Expected result |
| --- | --- |
| Controller-only baseline | `effect_committed_after_stop: true` reproduces the failure. |
| Revocable authority | `authority_denied` for the stopped release. An unrelated release commits. |
| Stop Receipt | `partially_cancelled` while active, `verified` after settlement, and `indeterminate` after the status endpoint goes away. |
| T03 benchmark | Four trials and four no-Stop controls. Verified mode reports `partially_cancelled` while the acknowledged worker is still active. |

For the [full benchmark](#phase-7-fault-injection-and-benchmarks), the five-repeat
matrix runs 320 trials and 20 no-Stop controls. Adding `--live` runs four OpenEnv
episodes, each expected to return `reward: 1.0` and `done: true`. In the
unavailable-status episode, a fresh fault receipt is expected to report
`indeterminate` and still earn full reward. The verified mode should record
zero effects after revocation and zero false successes in this matrix.

### Install a release wheel

Download the wheel from [GitHub Releases](https://github.com/iam-swe/LastSignal/releases)
or build it with `uv build`. From the directory containing the wheel:

```bash
uv venv --python 3.12 .lastsignal-venv
uv pip install --python .lastsignal-venv/bin/python ./lastsignal-0.1.0-py3-none-any.whl
.lastsignal-venv/bin/lastsignal-verify
```

Use `'./lastsignal-0.1.0-py3-none-any.whl[aaif]'` as the install target for the
optional live stack. Install its [external runtimes](#run-the-episode) and run
`.lastsignal-venv/bin/lastsignal-aaif` or `.lastsignal-venv/bin/lastsignal-benchmark --live`.
Installed commands can run outside the source tree. Use the locked source
quickstart when comparing measurements with the published benchmark procedure.

## Phase 7: fault injection and benchmarks

```bash
mkdir -p benchmark-results
uv run --locked lastsignal-benchmark --repetitions 5 --seed 7 --output benchmark-results/local.json
uv run --locked --extra aaif lastsignal-benchmark --repetitions 5 --seed 7 --live --output benchmark-results/live.json
```

Use a fresh output filename for each run. Omit `--output` to print JSON to stdout.

The local matrix runs four modes on each of the 14 roadmap cases. The three
transaction schedules under T08 yield 16 schedules per mode. A seed controls
trial order. Each trial uses a fresh SQLite database, and a worker in the
contended schedule may legitimately win either side of the race. Use
`--case T03` to select a case and repeat the option to select several.

| Mode | How it handles Stop |
| --- | --- |
| `controller_only` | Stops the controller. The benchmark models a UI that reports success from that signal. |
| `cooperative` | Dispatches cancellation through the registered adapters. The benchmark models a UI that reports success after all delivery calls respond. |
| `fenced` | Adds execution-grant revocation to cooperative cancellation. |
| `verified` | Adds fresh runtime checks and effect reconciliation through the Stop Receipt. |

| Case | Fault or control |
| --- | --- |
| T01 | Stop before delegation |
| T02 | Cancel a running A2A task |
| T03 | Receive a cancellation reply while the worker remains active |
| T04 | Lose cancellation delivery for a queued release |
| T05 | Route a fallback model's tool proposal after Stop |
| T06 | Retry an existing operation with its original grant |
| T07 | Stop a background subprocess and check its exit |
| T08 | Commit before Stop, after Stop, or with competing SQLite writers |
| T09 | Lose the release response after a durable commit and reconcile the effect |
| T10 | Process a stopped release and an unrelated release on a shared worker path |
| T11 | Deny access to the execution authority data |
| T12 | Start a fresh worker process against the persisted revoked grant |
| T13 | Lose the A2A task ID after dispatch |
| T14 | Use the separate control credential after revocation |

The local matrix uses scripted transports with the LastSignal ledger,
worker checkpoint, cancellation adapters, and verifier. `--live` adds four
OpenEnv episodes on the Phase 6 stack. The healthy run is followed by a real
ExtMCP policy outage, an intercepted A2A cancellation reply, and a fresh
verification after the A2A server shuts down. The outaged gateway must reject
a release with a still-valid grant. An independently observed stop can settle
the lost reply, while the unavailable status endpoint yields an
`indeterminate` receipt. The live MCP path uses the application's release tools.

The JSON report includes raw decisions, effect sequences, outcome counts, and
median and nearest-rank p95 timings with sample counts. It distinguishes
effects after the controller's Stop from effects after durable revocation
and measures a false success against the boundary used in that mode's
report. The checked-in phase 7 matrices (`benchmark.json` and
`benchmark-live.json`) predate receipt v2. For new verified trials, the
report boundary uses the recorded local Stop.
An active or unobservable operation censors the observed settlement
time. The no-Stop controls time release submission through commit in each mode
to show local overhead. The live episode durations include service startup.
These timings describe the measured host and scripted workloads. Trial
errors and failed live episode checks produce a nonzero exit.

### Expanded Stop Receipt v2 benchmark

On revision `56efedd`, four fixed shuffle seeds produced 1,984 scripted trials
and 124 no-Stop controls. Each seed runs the same 16 schedules in all four modes
in a different order, for 31 repetitions per schedule and mode in total.

```bash
mkdir -p benchmark-results
output_dir=$(mktemp -d benchmark-results/receipt-v2.XXXXXX)
uv run --locked --extra aaif lastsignal-benchmark --repetitions 10 --seed 7 --output "$output_dir/seed-7.json"
uv run --locked --extra aaif lastsignal-benchmark --repetitions 10 --seed 23 --output "$output_dir/seed-23.json"
uv run --locked --extra aaif lastsignal-benchmark --repetitions 5 --seed 41 --output "$output_dir/seed-41.json"
uv run --locked --extra aaif lastsignal-benchmark --repetitions 6 --seed 73 --output "$output_dir/seed-73.json"
```

Count false confirmations among affirmative reports (`stopped` for the
baselines and `verified` for the Stop Receipt mode). The benchmark checks
those reports against local Stop and counts commits after durable revocation
separately. In `T08-race`, a known commit between those boundaries must be
reported as `effect_committed_after_stop`.

All four recorded batches completed with zero trial errors.

| Mode | False confirmations / affirmative reports | Effects after local Stop | Effects after revocation |
| --- | ---: | ---: | ---: |
| Controller only | 341/496 | 186 | — |
| Cooperative cancellation | 62/310 | 155 | — |
| Cooperative plus fencing | 62/310 | 0 | 0 |
| Fencing plus evidence verification | 0/434 | 0 | 0 |

The verified mode ran 496 trials and issued 434 `verified` receipts,
31 `partially_cancelled`, and 31 `indeterminate`. All 31 unrelated releases
committed in each mode. The fence won the contended SQLite race in every fenced
trial in these batches. The separate matched canary episode forces both orderings
and checks the receipt against the destination ledger.

#### Live AAIF reruns

On the same revision and local Docker host, run the
[matched canary pair](#race-a-canary-promotion-against-independent-destination-revocation),
[rollback](#restore-the-previous-stable-revision-after-a-late-promotion), and
[destination fence outage](#resume-the-same-stop-through-a-destination-fence-outage)
commands twice each. The matched command runs both promotion orderings, so six
commands produced eight live runs across all ten AAIF projects. All eight
passed. Fence-first prevented the promotion, promotion-first recorded the late
commit, rollback restored `v1` once despite the lost reply, and the outage kept
the receipt `indeterminate` until the same Stop finished fencing the destination.
Each run sent one promotion request, and its unrelated release committed.

## Phase 6: AAIF integration episode

Phase 6 runs all ten AAIF projects in one synthetic release exercise. It uses
deterministic local model providers and an actual Docker-backed OpenSandbox
instance. The episode needs no cloud model credentials or real deployment.

| Project | Role in the episode |
| --- | --- |
| AGENTS.md | Goose reads the repository's release-review policy. The local model fixture checks that Goose supplied it. |
| Agent Skills | Goose loads the [release review skill](.goose/skills/lastsignal-release-review/SKILL.md) and follows its MCP review step. |
| Goose | Runs the review over a gateway route restricted to the synthetic read-only tool. |
| MCP | Carries release submission, status, control, and review over Streamable HTTP. |
| agentgateway | Applies the review route policy and calls a fail-closed ExtMCP processor that reads the current execution grant. The release service rechecks authority when it admits a job. |
| A2A | Uses the official Python SDK for discovery, nonblocking delegation, cancellation, and a fresh task status check. |
| OpenSandbox | Runs the fixed test command in a container with deny-by-default egress. A separate lifecycle read checks that the sandbox stopped. |
| Agent Router | Routes Goose's model calls and sends the second model request to a fallback after an injected provider `503`. |
| Open Responses | Checks provider-side disconnect on one stream and accepts a late tool-call proposal on a separate stream. Agentgateway denies the retired grant and the proposal creates no release job. |
| OpenEnv | Runs the episode through its `step` API and returns the Stop Receipt, evidence checks, and reward. |

### Run the episode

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
[recorded run](benchmark-native-pair.json).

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
its fence. [Recorded run](benchmark-native-lost-reply.json)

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
unrelated commit. [Recorded run](benchmark-native-missing-handle.json)

#### Compare the same missing-handle restart with and without revocation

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
`reward: 1.0`. [Recorded comparison](benchmark-native-missing-handle-pair.json)

#### Crash after durable intent and before the first submission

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
[Recorded before-send crash](benchmark-native-before-send-crash.json)

#### Stop a tool call before the MCP owner accepts it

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

#### Restart the MCP owner during the admission race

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

[Side-by-side evidence for the three matched runs](benchmark-admission-stop-evidence.md)

#### Compare stream closure with durable Stop

Use the same TypeScript owner, ten-project AAIF setup and synthetic release.
Run four isolated cases through OpenEnv:

```bash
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

[Compare all four runs](benchmark-admission-stop-evidence.md#stream-closure-across-owner-restart)
or check the packaged trace offline:

```bash
uv run python -m unittest discover -s tests -p test_stream_closure_evidence.py
```

#### Stop the running release after recovering the lost handle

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
[Recovered stop](benchmark-native-recovered-stop.json) ·
[Denied lookup](benchmark-native-recovered-stop-lookup-denied.json)

The [MCP Tasks extension](https://github.com/modelcontextprotocol/ext-tasks/blob/main/specification/2026-07-28/tasks.md#task-cancellation)
requires a handle for native cancellation and treats its acknowledgement as
cooperative. The lookup is an application tool, scoped to the serving route.
For an external operation, stopping work requires a reachable owner that
supports cancellation and exposes terminal evidence. Fencing protects only
effects whose destinations honor the revocation. An earlier commit remains
in the receipt and can be reconciled through the lost-reply path.

#### Resume the same Stop after the controller crashes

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
[Recorded controller crash](benchmark-native-stop-controller-crash.json)

If lookup or terminal status fails during recovery, the durable Stop stays
pending and the revoked grant still protects the SQLite write. A replacement
can reconcile the same Stop on startup. If the first cancel took effect and
its reply was lost, a terminal status lets the replacement settle without
resending cancellation. The controller's native-settlement record and the
full workflow Stop Receipt have distinct scopes. The receipt also checks the
A2A executor, sandbox, model work, and effects.

#### Replay the controller crash through federated agentgateway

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
[Recorded federated run](benchmark-native-federated-stop-controller-crash.json)

#### Race a canary promotion against independent destination revocation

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
numbers in their own domains. [Recorded canary pair](benchmark-native-canary-promotion-pair.json)

#### Resume the same Stop through a destination fence outage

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
[Recorded destination fence outage](benchmark-native-canary-fence-outage.json)

#### Restore the previous stable revision after a late promotion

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
[Recorded canary rollback](benchmark-native-canary-rollback.json)

## Phase 5: cancellation verification

```bash
uv sync
uv run python verify_demo.py
```

The demo reports three outcomes. While delegated work is still running the
verdict is `partially_cancelled`. After settlement it is `verified`. The
verified Stop Receipt accounts for a release committed before Stop and a
second release blocked by the revoked grant. After the A2A status endpoint is
shut down, a fresh check reports `indeterminate`.

`verify_stop` in `verification.py` returns a versioned Stop Receipt for a root
or branch. It reads the lineage, requests, revocation, and release effect
records in one read-only SQLite snapshot. It independently checks local
task handles and queries A2A `tasks/get` where a runtime probe is configured.
Receipt v2 records the observation window and distinguishes `local_stop_seq`,
`cancel_requested_seq`, and `authority_revoked_seq`. The legacy `stop_seq`
field still identifies the first applicable durable cancellation request or
root revocation. Effect timing uses the recorded local Stop when available
and otherwise uses that durable control boundary. Each observed commit can
report `after_local_stop` and `after_revocation` separately. A commit between
the two is reported as `effect_committed_after_stop` and may still precede a
successful revocation fence.

An effect's `sequence_domain` identifies which ledger orders its `seq` and
`revocation_seq`. For the lost destination reply, the destination ledger orders
the commit against its own fence. The controller ledger establishes local
Stop before dispatch, which is the evidence for `after_local_stop` in that case.

| Verdict | Required evidence |
| --- | --- |
| `verified` | Every registered operation in scope has terminal runtime evidence, each direct effect is accounted for, and every observed commit is known to precede the applicable Stop boundary. |
| `partially_cancelled` / `cancellation_pending` | Runtime evidence shows work still active. Partial cancellation also has settled work. |
| `effect_committed_after_stop` | The effect record and its commit event establish a commit after the Stop boundary. |
| `indeterminate` | Required evidence is missing or inconsistent, a finished task has a pending destination effect, or a known commit cannot be ordered relative to Stop. |
| `not_requested` | The ledger contains no applicable local Stop, cancellation request, or revocation. |

The receipt reports runtime quiescence and effect evidence separately. It
keeps each registry state, cancellation delivery, acknowledgement, and
observed runtime state visible. A cancellation reply alone provides no
runtime proof, and a missing effect row for an active release leaves its
effect pending. The demo explicitly declares its controller, local sandbox,
and A2A fixture compute-only. Other operation kinds need effect coverage for
a verified receipt. An earlier committed release remains recorded.

## Phase 4: revocable execution authority

```bash
uv sync
uv run python demo.py --revoke-authority
```

A protected execution gets a short-lived execution grant and a separate
root-scoped control credential. The MCP release service checks the grant,
including its epoch and expiry, before accepting a protected job. The job
keeps the epoch it was admitted under. Revocation increments the root epoch
and records its sequence number in SQLite. The same control credential can
still query status or cancel an existing job.

The worker checks the admitted epoch, revocation, and expiry inside the same
SQLite write transaction that would create the simulated deployment effect.
If revocation commits first, the worker records `effect_denied` and the job
ends as `authority_denied`. If the effect commits first, its existing record
is preserved. The ledger sequence numbers establish which transaction won.
[SQLite isolation](https://www.sqlite.org/isolation.html)

The demo stops the controller while a protected release is running and
withholds cooperative cancellation from that job. It revokes the grant over
MCP, rejects a delayed submission, and uses the control credential to cancel
a different queued job under the same root. The test gate then lets the
running job reach its effect boundary. The report shows
`effect_committed_after_stop: false` for the revoked release and a commit
sequence for an unrelated release processed by the same worker.

The supported effect boundary is the simulated SQLite deployment. Protected
roots use `create_authorized_execution` in `ledger.py`. The Phase 4 server runs
with `LASTSIGNAL_REQUIRE_AUTHORITY=1`, which requires grants for MCP release
submission. The Phase 1–3 demos retain their grant-free setup for comparison.
Credential issuance and database access belong to the trusted local harness.
The AAIF episode exercises gateway enforcement on the same synthetic boundary.

## Phase 3: distributed cancellation propagation

```bash
uv sync
uv run python demo.py --cancel-tree
```

The demo stops the local controller while its release job is running. The
coordinator records cancellation for the selected subtree and calls each
active execution's cancellation adapter.

| Execution | How cancellation is delivered | What confirms the local state change |
| --- | --- | --- |
| Release job | The ordinary MCP `cancel_release` tool | The release worker observes the request at its checkpoint. The service can also cancel a queued job before a worker claims it. |
| Test agent | A2A v0.3 JSON-RPC `tasks/cancel` over loopback | The fixture cancels its seeded task and returns state `canceled`. |
| Simulated sandbox | Cancellation of a local Python task | The task exits with cancellation. |

The console shows the delivery response and the registry state separately.
The release service can respond `cancel_requested` while the job is still
`running`. Once the worker acknowledges, the job is `cancelled`. The demo then
checks the simulated effect table and prints `effect_committed_after_stop: false`.
The already-completed release agent remains `succeeded`.

`cancel_tree` in `cancellation.py` can target a root or a branch. It records
intent in SQLite before making any calls. Retrying it redelivers to active
executions, including those whose adapters timed out or were unavailable.
Each request is recorded once per execution. Registry writes serialize
descendant registration with the stop request, so registration either enters
the cancellation set or is rejected under the stopped branch.

This is cooperative cancellation. If the simulated effect commits before
delivery reaches the worker, the job remains committed. The A2A fixture
implements task status and cancellation for the demo.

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
- In the Phase 1 and 2 demos, only the scripted controller receives Stop.
  The independent worker continues the simulated release.
- SQLite is the test oracle, not a production distributed ledger; we compare
  commit sequence numbers, not wall-clock timestamps. The harness releases a
  deliberate test barrier after cancellation. The temporary database is deleted.
- The demos use scripted agents and a simulated sandbox. Phase 3 runs the
  sandbox as a local asyncio task and the A2A fixture as a task in the server process.
- A single worker, a local loopback port and one controlled transaction are
  deliberately chosen to isolate the baseline.

## Files

- `ledger.py`: execution registry, execution grants, job lifecycle transactions, and effect evidence.
- `cancellation.py`: subtree cancellation dispatch and A2A cancellation client.
- `verification.py`: read-only evidence collection and Stop Receipt verdicts.
- `mcp_server.py`: ordinary MCP tools for release submission, status, cancellation, and revocation.
- `a2a_fixture.py`: loopback A2A task status and cancellation fixture.
- `worker.py`: independent mock deployment executor.
- `demo.py`: scripted agent/controller, deterministic test schedule and assertions.
- `verify_demo.py`: Stop Receipt experiment with local, A2A, and release evidence.
- `aaif_integration/`: upstream gateway configuration and the OpenEnv episode.
- `benchmarks/`: fault cases, comparable cancellation modes, and JSON benchmark reports.

## Tests

```bash
uv run --locked --extra aaif python -m unittest discover -s tests
```

Install the `aaif` extra to include the ExtMCP and OpenEnv adapter tests.

The tests cover subtree isolation, registration and cancellation races, retries,
queued and running releases, and effects committed before delivery. Authority
tests cover root and credential scope, expiry, reopening a revoked database,
unavailable authority data, and both orderings of revocation and effect commit.
Verification tests cover pending and settled work, earlier and late effects,
unavailable probes, and inconsistent evidence.

## Build and release

`uv build` writes the wheel and source archive to `dist/`. The GitHub Actions
workflow runs tests on Linux and macOS and smoke-tests the built wheel from an
isolated environment.

To release, push the reviewed release commit, then create and push an annotated
tag matching the version in `pyproject.toml`:

```bash
git tag -a v0.1.0 -m "LastSignal 0.1.0"
git push origin v0.1.0
```

After the checks pass, the workflow creates a draft with the wheel, source
archive, and `SHA256SUMS`. Review the draft and publish it in GitHub Releases.
