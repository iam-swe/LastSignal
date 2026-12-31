import { createHash, timingSafeEqual } from "node:crypto";
import { DatabaseSync } from "node:sqlite";
import type { CreateTaskParams, DetailedTask, Task, TaskAccess, TaskStore } from "@modelcontextprotocol/server/ext/tasks";
import { z } from "zod/v4";

export const releaseArguments = z.object({
    execution_id: z.string().min(1),
    parent_execution_id: z.string().min(1),
    grant_token: z.string().min(1),
    grant_epoch: z.number().int(),
});

export class ReleaseDenied extends Error {}
export class AdmissionStopped extends Error {}

export function digest(token: string): Buffer {
    return createHash("sha256").update(token).digest();
}

function matchesDigest(stored: Uint8Array, presented: string | undefined): boolean {
    if (presented === undefined) return false;
    const candidate = Buffer.from(presented, "hex");
    return candidate.length === stored.length && timingSafeEqual(stored, candidate);
}

type Authority = {
    root_id: string;
    control_digest: Uint8Array;
    grant_digest: Uint8Array;
    epoch: number;
    expires_at: number;
    revoked_seq: number | null;
};

type Release = {
    execution_id: string;
    state: "queued" | "running" | "cancelled" | "committed" | "authority_denied";
    created_at: number;
    updated_at: number;
    cancel_received_seq: number | null;
    request_seq: number | null;
    release_delivery_seq: number | null;
    commit_seq: number | null;
    control_digest: Uint8Array;
};

export function releaseResult(executionId: string, state: string, commitSeq: number | null = null) {
    return {
        content: [{ type: "text" as const, text: state }],
        structuredContent: { execution_id: executionId, state, commit_seq: commitSeq },
        isError: state === "authority_denied" || state === "stopped_before_acceptance",
    };
}

// Share the release ledger format with the AAIF harness and worker. The SDK routes
// all native task methods to this store. No Python server handles the target task.
export class ReleaseStore implements TaskStore {
    private readonly db: DatabaseSync;
    private readonly taskId: string;

    constructor(path: string, taskId: string) {
        this.db = new DatabaseSync(path);
        this.db.exec("PRAGMA foreign_keys = ON; PRAGMA busy_timeout = 5000");
        this.taskId = taskId;
    }

    record(executionId: string, kind: string): number {
        return Number(this.db.prepare("INSERT INTO events (execution_id, kind) VALUES (?, ?)")
            .run(executionId, kind).lastInsertRowid);
    }

    private transaction<T>(action: () => T): T {
        this.db.exec("BEGIN IMMEDIATE");
        try {
            const result = action();
            this.db.exec("COMMIT");
            return result;
        } catch (error) {
            this.db.exec("ROLLBACK");
            throw error;
        }
    }

    async create(params: CreateTaskParams): Promise<Task> {
        const args = releaseArguments.parse(params.context);
        return this.transaction(() => {
            const authority = this.db.prepare(
                `SELECT a.* FROM executions e JOIN execution_authorities a USING (root_id)
                 WHERE e.execution_id = ?`,
            ).get(args.parent_execution_id) as Authority | undefined;
            if (!authority || authority.epoch !== args.grant_epoch || authority.revoked_seq !== null
                || Date.now() / 1000 >= authority.expires_at
                || !matchesDigest(authority.grant_digest, digest(args.grant_token).toString("hex"))) {
                throw new ReleaseDenied();
            }
            if (this.db.prepare(
                "SELECT 1 FROM native_release_stops WHERE root_id = ? AND execution_id = ?",
            ).get(authority.root_id, args.execution_id)) {
                throw new AdmissionStopped();
            }
            if (this.db.prepare(
                `WITH RECURSIVE ancestors(execution_id, parent_id) AS (
                    SELECT execution_id, parent_id FROM executions WHERE execution_id = ?
                    UNION ALL
                    SELECT e.execution_id, e.parent_id FROM executions e JOIN ancestors a ON e.execution_id = a.parent_id
                 )
                 SELECT 1 FROM ancestors JOIN cancellation_requests USING (execution_id) LIMIT 1`,
            ).get(args.parent_execution_id) || this.db.prepare(
                "SELECT 1 FROM executions WHERE execution_id = ?",
            ).get(args.execution_id)) {
                throw new ReleaseDenied();
            }

            const now = Date.now();
            this.db.prepare(
                "INSERT INTO executions VALUES (?, ?, ?, 'mcp_release', 'queued')",
            ).run(args.execution_id, args.parent_execution_id, authority.root_id);
            this.db.prepare("INSERT INTO jobs (execution_id, state) VALUES (?, 'queued')").run(args.execution_id);
            this.db.prepare("INSERT INTO release_grants VALUES (?, ?)").run(args.execution_id, authority.epoch);
            this.record(args.execution_id, "job_accepted");
            this.db.prepare(
                "INSERT INTO native_release_tasks (execution_id, created_at, updated_at) VALUES (?, ?, ?)",
            ).run(args.execution_id, now / 1000, now / 1000);
            this.db.prepare("INSERT INTO native_task_handles VALUES (?, ?)").run(this.taskId, args.execution_id);
            const timestamp = new Date(now).toISOString();
            return {
                taskId: this.taskId, status: "working", statusMessage: "queued",
                createdAt: timestamp, lastUpdatedAt: timestamp, ttlMs: null,
            };
        });
    }

    stopAdmission(rootId: string, executionId: string, principal: string | undefined) {
        return this.transaction(() => {
            const authority = this.db.prepare("SELECT control_digest FROM execution_authorities WHERE root_id = ?")
                .get(rootId) as Pick<Authority, "control_digest"> | undefined;
            if (!authority || !matchesDigest(authority.control_digest, principal)) throw new ReleaseDenied();
            const existing = this.db.prepare("SELECT stop_seq FROM native_release_stops WHERE root_id = ? AND execution_id = ?")
                .get(rootId, executionId) as { stop_seq: number } | undefined;
            let stopSeq = existing?.stop_seq;
            if (stopSeq === undefined) {
                stopSeq = this.record(executionId, "native_release_stop_accepted");
                this.db.prepare("INSERT INTO native_release_stops VALUES (?, ?, ?)").run(rootId, executionId, stopSeq);
            }
            const accepted = this.db.prepare(
                `SELECT h.task_id FROM native_task_handles h JOIN executions e USING (execution_id)
                 WHERE e.root_id = ? AND e.execution_id = ?`,
            ).get(rootId, executionId) as { task_id: string } | undefined;
            return { root_id: rootId, execution_id: executionId, stop_seq: stopSeq, task_id: accepted?.task_id ?? null };
        });
    }

    private findRelease(taskId: string, access?: TaskAccess): Release | undefined {
        const release = this.db.prepare(
            `SELECT t.*, j.state, a.control_digest, c.request_seq, c.release_delivery_seq, f.commit_seq
             FROM native_task_handles h
             JOIN native_release_tasks t USING (execution_id)
             JOIN jobs j USING (execution_id)
             JOIN executions e USING (execution_id)
             JOIN execution_authorities a USING (root_id)
             LEFT JOIN cancellation_requests c USING (execution_id)
             LEFT JOIN effects f USING (execution_id)
             WHERE h.task_id = ?`,
        ).get(taskId) as Release | undefined;
        if (!release || !matchesDigest(release.control_digest, access?.principal)) return undefined;
        return release;
    }

    async get(taskId: string, access?: TaskAccess): Promise<DetailedTask | undefined> {
        const release = this.findRelease(taskId, access);
        if (!release) return undefined;
        const task = {
            taskId, ttlMs: null, statusMessage: release.state,
            createdAt: new Date(release.created_at * 1000).toISOString(),
            lastUpdatedAt: new Date(release.updated_at * 1000).toISOString(),
        };
        if (release.state === "cancelled") return { ...task, status: "cancelled" };
        if (release.state === "queued" || release.state === "running") return { ...task, status: "working" };
        return { ...task, status: "completed", result: releaseResult(release.execution_id, release.state, release.commit_seq) };
    }

    async update(taskId: string, _inputResponses: unknown, access?: TaskAccess): Promise<boolean> {
        // This release tool never requests client input.
        return this.findRelease(taskId, access) !== undefined;
    }

    async cancel(taskId: string, access?: TaskAccess): Promise<boolean> {
        return this.transaction(() => {
            const release = this.findRelease(taskId, access);
            if (!release) return false;
            if (release.state !== "running" && release.state !== "queued") return true;
            const id = release.execution_id;
            if (release.request_seq === null) {
                const seq = this.record(id, "cancel_requested");
                this.db.prepare("INSERT INTO cancellation_requests (execution_id, request_seq) VALUES (?, ?)").run(id, seq);
            }
            if (release.cancel_received_seq === null) {
                const seq = this.record(id, "mcp_task_cancel_received");
                this.db.prepare("UPDATE native_release_tasks SET cancel_received_seq = ? WHERE execution_id = ?").run(seq, id);
            }
            if (release.release_delivery_seq === null) {
                const seq = this.record(id, "release_cancel_delivered");
                this.db.prepare("UPDATE cancellation_requests SET release_delivery_seq = ? WHERE execution_id = ?").run(seq, id);
            }
            if (release.state === "queued") {
                this.db.prepare("UPDATE jobs SET state = 'cancelled' WHERE execution_id = ?").run(id);
                this.db.prepare("UPDATE executions SET state = 'cancelled' WHERE execution_id = ?").run(id);
                this.db.prepare("UPDATE native_release_tasks SET updated_at = ? WHERE execution_id = ?").run(Date.now() / 1000, id);
                this.record(id, "cancellation_acknowledged");
            }
            return true;
        });
    }
}
