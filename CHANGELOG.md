# Changelog

## 0.2.0

### Durable Stop across A2A and MCP Tasks

- Stop delegated operations before the caller receives an MCP task ID.
- Recover accepted tasks without dispatching the original operation again.
- Preserve Stop decisions across controller and MCP owner restarts.
- Compare MCP stream closure with durable Stop under retained delivery.
- Exercise matched cancellation scenarios with Python and TypeScript MCP servers.
- Verify task ownership and cancellation through federated agentgateway.
- Reconcile lost replies and recover from destination outages.
- Demonstrate matched canary promotion races and guarded rollback.
- Strengthen Stop Receipts when effect timing or destination outcomes are unknown.
- Include reproducible fault-injection experiments and supporting traces
  across all ten AAIF projects.

## 0.1.0

- Reproduce a simulated release committing after the controller stops. Trace the
  controller, agents, sandbox, and release through a durable execution registry.
- Compare cooperative cancellation, revocable execution grants, and Stop Receipts
  that reconcile runtime observations with the recorded effect.
- Run a synthetic cancellation episode across all ten AAIF projects with local
  model fixtures and a Docker-backed sandbox.
- Compare four Stop strategies across 16 local fault schedules and four live
  OpenEnv episodes. Export raw outcomes and latency measurements as JSON.
- Distribute the demos and benchmark as a Python wheel and a source archive, with
  the MIT project license and the upstream license for the bundled ExtMCP protocol
  definition. The source archive includes the dependency lockfile and tests.
