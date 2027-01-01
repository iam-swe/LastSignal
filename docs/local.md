# Local experiments

Run the [quickstart](../README.md#quickstart) from the repository root. These demos
use local services, a temporary SQLite database and a simulated release.
The baseline uses an ordinary MCP tool that returns a job ID. The
[live experiments](aaif.md) also exercise native MCP Tasks.

| Command | What to inspect |
| --- | --- |
| `uv run --locked lastsignal-demo --lineage` | Follow the release job back to its parent agent and controller. |
| `uv run --locked lastsignal-demo --cancel-tree` | Compare the cancellation request with each worker's acknowledgement. |
| `uv run --locked lastsignal-demo --revoke-authority` | Check whether the grant was still valid when the worker tried to commit. |
| `uv run --locked lastsignal-verify` | Compare receipt verdicts as runtime evidence changes. |

## Reading a Stop Receipt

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

## Revocable execution authority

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
roots use `create_authorized_execution` in `ledger.py`. The protected server runs
with `LASTSIGNAL_REQUIRE_AUTHORITY=1`, which requires grants for MCP release
submission. The baseline, lineage and cooperative demos retain their grant-free setup for comparison.
Credential issuance and database access belong to the trusted local harness.
The AAIF episode exercises gateway enforcement on the same synthetic boundary.

## Cancellation propagation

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

## Install a release wheel

Download the wheel from [GitHub Releases](https://github.com/iam-swe/LastSignal/releases)
or build it with `uv build`. From the directory containing the wheel:

```bash
uv venv --python 3.12 .lastsignal-venv
uv pip install --python .lastsignal-venv/bin/python ./lastsignal-0.1.0-py3-none-any.whl
.lastsignal-venv/bin/lastsignal-verify
```

Use `'./lastsignal-0.1.0-py3-none-any.whl[aaif]'` as the install target for the
optional live stack. Install its [external runtimes](aaif.md#run-the-episode) and run
`.lastsignal-venv/bin/lastsignal-aaif` or `.lastsignal-venv/bin/lastsignal-benchmark --live`.
Installed commands can run outside the source tree. Use the locked source
quickstart when comparing measurements with the published benchmark procedure.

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
