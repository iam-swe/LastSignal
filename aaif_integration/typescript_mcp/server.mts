import { appendFileSync, existsSync } from "node:fs";
import { createServer } from "node:http";
import { setTimeout } from "node:timers/promises";
import { localhostHostValidation, localhostOriginValidation, toNodeHandler } from "@modelcontextprotocol/node";
import { createMcpHandler, McpServer } from "@modelcontextprotocol/server";
import { TasksExtension } from "@modelcontextprotocol/server/ext/tasks";
import { z } from "zod/v4";
import { AdmissionStopped, digest, ReleaseDenied, releaseArguments, releaseResult, ReleaseStore } from "./release_store.mts";

function required(name: string): string {
    const value = process.env[name];
    if (!value) throw new Error(`${name} is required`);
    return value;
}

const operationId = required("LASTSIGNAL_TYPESCRIPT_OPERATION");
const cancelLog = required("LASTSIGNAL_TYPESCRIPT_CANCEL_LOG");
const gate = process.env.LASTSIGNAL_TYPESCRIPT_ADMISSION_GATE;
const dropReply = process.env.LASTSIGNAL_TYPESCRIPT_DROP_REPLY === "1";
const store = new ReleaseStore(required("LASTSIGNAL_DB"), required("LASTSIGNAL_TYPESCRIPT_TASK_ID"));

const handler = createMcpHandler(({ requestInfo }) => {
    const token = requestInfo?.headers.get("X-LastSignal-Control");
    const principal = token ? digest(token).toString("hex") : undefined;
    const tasks = new TasksExtension(store, { principal: () => principal });
    const server = new McpServer({ name: "lastsignal-typescript-release", version: "1.0.0" }, { extensions: [tasks] });

    server.registerTool("start_release", {
        description: "Start the synthetic release as an MCP task.",
        inputSchema: releaseArguments,
    }, async (args, context) => {
        if (args.execution_id !== operationId) return releaseResult(args.execution_id, "authority_denied");
        if (gate) {
            store.record(operationId, "mcp_release_arrived_before_admission");
            while (!existsSync(gate)) await setTimeout(10, undefined, { signal: requestInfo?.signal });
        }
        try {
            const task = await tasks.create(context, { ttlMs: null, context: args });
            if (dropReply) {
                // The delegate times out while the durable task is already visible to Stop.
                await setTimeout(60_000, undefined, { signal: requestInfo?.signal });
            }
            return { ...task, content: [] };
        } catch (error) {
            if (error instanceof AdmissionStopped) return releaseResult(args.execution_id, "stopped_before_acceptance");
            if (error instanceof ReleaseDenied) return releaseResult(args.execution_id, "authority_denied");
            throw error;
        }
    });

    server.registerTool("stop_release_admission", {
        description: "Close native release admission with the root control credential.",
        inputSchema: z.object({ root_id: z.string().min(1), execution_id: z.string().min(1) }),
    }, ({ root_id, execution_id }) => {
        try {
            if (execution_id !== operationId) throw new ReleaseDenied();
            return { content: [], structuredContent: store.stopAdmission(root_id, execution_id, principal) };
        } catch (error) {
            if (!(error instanceof ReleaseDenied)) throw error;
            return { content: [{ type: "text", text: "Release Stop unavailable" }], isError: true };
        }
    });
    return server;
}, { legacy: "reject" });

const handleNodeRequest = toNodeHandler(handler);
const validateHost = localhostHostValidation();
const validateOrigin = localhostOriginValidation();
createServer((request, response) => {
    if (!validateHost(request, response) || !validateOrigin(request, response)) return;
    if (request.url !== "/mcp") {
        response.writeHead(404).end();
        return;
    }
    const taskId = request.headers["mcp-name"];
    if (request.headers["mcp-method"] === "tasks/cancel" && typeof taskId === "string") {
        appendFileSync(cancelLog, JSON.stringify(taskId) + "\n");
    }
    void handleNodeRequest(request, response).catch((error: unknown) => response.destroy(
        error instanceof Error ? error : new Error(String(error)),
    ));
}).listen(Number(required("LASTSIGNAL_TYPESCRIPT_PORT")), "127.0.0.1");
