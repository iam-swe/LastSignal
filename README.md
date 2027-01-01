# LastSignal

**Can a release still ship after you press Stop?** LastSignal is a reproducible
experiment in stopping delegated work across A2A, agentgateway and MCP Tasks.
It simulates a canary promotion and checks what the release destination actually
committed, even when the caller never received a task ID.

## What survived a restart

In four runs, the delegate closed its HTTP stream and a test proxy observed
the disconnect. The proxy deliberately retained the work while the harness
killed the TypeScript MCP server and restarted it against the same SQLite database.

| When the stream closed | Stream closure alone | Stream closure with durable Stop |
| --- | --- | --- |
| Before the server accepted the call | Release committed | Replacement rejected the delayed call before Stop was replayed |
| After acceptance, before the reply | Release committed | Replacement recovered the original task for cancellation |

Every run dispatched the target call once. An unrelated release stayed active
during the outage and committed in all four runs.

[Compare the evidence](benchmark-admission-stop-evidence.md) ·
[Inspect the four traces](benchmark-native-stream-closure-pair.json) ·
[Reproduce the comparison](docs/aaif.md#compare-stream-closure-with-durable-stop)

## Quickstart

Use Python 3.12 and [uv](https://docs.astral.sh/uv/) on macOS or Linux.
Run from the repository root. The local demos need no Docker or cloud credentials.

```bash
uv sync --locked
uv run --locked lastsignal-demo
uv run --locked lastsignal-demo --revoke-authority
uv run --locked lastsignal-verify
```

1. **Reproduce the failure.** The controller stops while the worker commits the release. Look for `effect_committed_after_stop: true`.
2. **Block the write.** The worker reports `authority_denied` for the revoked release. The unrelated release commits.
3. **Check the receipt.** Watch the verdict change from `partially_cancelled` to `verified`. When the status endpoint disappears, a fresh check returns `indeterminate`.

## How Stop works

The caller assigns an operation ID before dispatch. LastSignal's authenticated
`stop_release_admission` tool records Stop under that ID at the MCP server.
The server serializes Stop and task creation in SQLite. A late call is rejected.
If a task already exists, the controller recovers its handle and requests
native `tasks/cancel` through agentgateway.

The worker checks its authority again before committing. A **Stop Receipt**
distinguishes the request, the runtime acknowledgement and the observed effect.
If MCP reports `cancelled` while the destination still shows a pending promotion,
the receipt stays `indeterminate`. A promotion that already committed remains
in the record even if a later rollback restores the previous revision.

This prototype requires participating servers and destinations. The restart
tests preserve storage, and the proxy models a system that retains work after
disconnect. All deployments are simulated.

## Experiments and results

- [Live AAIF setup and demos](docs/aaif.md) cover all ten projects, Python and TypeScript MCP servers, controller recovery, destination outages and rollback.
- [Local experiments and receipt verdicts](docs/local.md) explain cancellation, write authorization, tests and installation.
- [Benchmark method and results](docs/benchmarks.md#expanded-stop-receipt-v2-benchmark) cover 1,984 scripted trials and 124 no-Stop controls on revision `56efedd`. The verifier issued 434 affirmative receipts with zero false confirmations. This evaluation predates the stream-closure comparison.

[Contributing](CONTRIBUTING.md) · [Release notes](CHANGELOG.md) ·
[MIT license](LICENSE) · [Bundled agentgateway definition license](LICENSES/agentgateway-Apache-2.0.txt)
