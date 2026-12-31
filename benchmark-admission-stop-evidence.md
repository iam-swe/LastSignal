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

## What survived the owner restart

**Stop first.** The original request was buffered outside the owner at
target ledger event 3. The owner recorded Stop at event 4 and was killed
at event 5. After the replacement came up at event 6, replaying Stop
returned the same record at event 4. The proxy then forwarded the original
request once at event 7, and admission was denied at event 8.

**Call first.** The original owner accepted the task at target ledger
event 4. The proxy observed the connection close before the creation reply
at event 5. The harness observed the owner exit at event 6 and the replacement
become ready at event 7. The replacement returned the original handle with
Stop at event 20. Native cancellation reached the worker at events 21–22,
and the worker acknowledged it at event 23.

In both restart runs the original owner exited under SIGKILL and the
replacement had a different PID. These sequences come from the target
ledger of each run. The unrelated commit is checked in its own ledger.
The restart test demonstrates process recovery with the same persistent
database.

[Full owner-restart trace](benchmark-native-owner-restart-pair.json) ·
[Reproduction commands](README.md#stop-a-tool-call-before-the-mcp-owner-accepts-it)
