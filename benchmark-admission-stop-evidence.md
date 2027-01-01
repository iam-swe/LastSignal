# Stopping an in-flight MCP tool call

The matched release runs all ten AAIF projects through the same A2A,
agentgateway, MCP, and release worker path. The target owner is tested in
Python, with the official MCP TypeScript SDK, and with the TypeScript
owner killed and replaced during the race. The unrelated release uses a
separate MCP owner and ledger.

| Target owner | Ordering | Original dispatches | Target tasks accepted | Native cancels | Target writes | Unrelated writes | Stop Receipt |
| --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| Python | Stop first | 1 | 0 | 0 | 0 | 1 | verified |
| Python | Call first | 1 | 1 | 1 | 0 | 1 | verified |
| TypeScript SDK | Stop first | 1 | 0 | 0 | 0 | 1 | verified |
| TypeScript SDK | Call first | 1 | 1 | 1 | 0 | 1 | verified |
| TypeScript SDK, owner restarted | Stop first | 1 | 0 | 0 | 0 | 1 | verified |
| TypeScript SDK, owner restarted | Call first | 1 | 1 | 1 | 0 | 1 | verified |

Each dispatch count stays at one across the A2A delegate restart. In every
call-first run, a fresh native status read reports `cancelled` for the
original task. The unrelated MCP owner receives zero cancels in all six runs.

## Stream closure across owner restart

[Full four-run trace](benchmark-native-stream-closure-pair.json) ·
[Run it locally](docs/aaif.md#compare-stream-closure-with-durable-stop) ·
[Offline checks](tests/test_stream_closure_evidence.py)

| When the delegate closed its HTTP request | Additional protection | Dispatches | Tasks accepted | Native cancels | Target writes | Peer writes | Receipt |
| --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| Before admission | None | 1 | 1 | 0 | 1 | 1 | Committed after Stop |
| Before admission | Durable Stop | 1 | 0 | 0 | 0 | 1 | Verified |
| After acceptance, before reply | None | 1 | 1 | 0 | 1 | 1 | Committed after Stop |
| After acceptance, before reply | Durable Stop | 1 | 1 | 1 | 0 | 1 | Verified |

In each run the proxy behind agentgateway observed the disconnect before
the owner was killed. The proxy deliberately keeps buffered work and
outstanding owner requests alive after disconnect. This models retained
delivery. It does not measure how often a gateway retains work or how an
owner that directly observes a disconnect would respond.

* **Before admission** (`stop_first` in the trace). The proxy forwarded the
  original call once after replacement. With durable Stop the replacement
  rejected it before the controller replayed Stop. The control created a task.
* **After acceptance** (`call_first`). Both workers reached a closed write
  gate after replacement. With durable Stop the controller obtained the
  original handle from the replacement and cancelled that task. The control
  worker committed when the gate opened.

The control still performs the common local workflow shutdown. The receipt
uses that local Stop as its time reference. The protected runs add an
authenticated application tool, scoped revocation and native cancellation
when applicable. These four synthetic runs compare the combined behaviors.
They are separate from the historical scripted receipt benchmark. Peer
commits are verified in a separate ledger.

## What survived the owner restart

**Stop first.** The original request was buffered outside the owner at
target ledger event 3. The owner recorded Stop at event 4. The harness
observed its exit at event 6 and the replacement coming up at event 8.
The proxy forwarded the original request once at event 9, and admission was
denied at event 10. Only then did the controller replay Stop at event 11
and get back the original record at event 4.

**Call first.** The original owner accepted the task at target ledger
event 4. The proxy observed the connection close before the creation reply
at event 6. The harness observed the owner exit at event 7 and the replacement
become ready at event 9. The replacement returned the original handle with
Stop at event 22. Native cancellation reached the worker at events 23–24,
and the worker acknowledged it at event 25.

In both restart runs the original owner exited under SIGKILL and the
replacement had a different PID. The unrelated release was already running
before the crash. A fresh native status read confirmed the same peer task
was still running while the target owner was down, before the replacement
started. Those observations appear at target ledger events 5 and 7 in
Stop-first and events 5 and 8 in call-first. The unrelated commit is checked
in its own ledger.
The restart test demonstrates process recovery with the same persistent
database.

[Full owner-restart trace](benchmark-native-owner-restart-pair.json) ·
[Reproduction commands](docs/aaif.md#stop-a-tool-call-before-the-mcp-owner-accepts-it)
