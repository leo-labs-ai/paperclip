import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, heartbeatRuns, type Db } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { heartbeatService } from "../services/heartbeat.ts";

const support = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = support.supported ? describe : describe.skip;

type Session = { prepareQuery: (query: { sql: string }, ...rest: unknown[]) => { execute: (...args: unknown[]) => Promise<unknown> } };

/** Record the ids of every full-row heartbeat_runs row (the ones carrying context_snapshot) a query loads. */
function watchFullRunLoads(db: Db) {
  const loaded: string[] = [];
  const session = Reflect.get(db, "session") as Session;
  const prepare = session.prepareQuery.bind(session);
  session.prepareQuery = (query, ...rest) => {
    const prepared = prepare(query, ...rest);
    if (!/from "heartbeat_runs"/.test(query.sql) || !/"context_snapshot"/.test(query.sql.split(" from ")[0] ?? "")) return prepared;
    const execute = prepared.execute.bind(prepared);
    prepared.execute = async (...args) => {
      const rows = await execute(...args) as unknown[];
      for (const row of rows ?? []) loaded.push(String(Array.isArray(row) ? row[0] : (row as { id: string }).id));
      return rows;
    };
    return prepared;
  };
  return { loaded, restore: () => { session.prepareQuery = prepare; } };
}

describeEmbeddedPostgres("agentInvocationStopBlocker loads only runs that can still block a stop", () => {
  let db!: ReturnType<typeof createDb>;
  let tempDb: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let companyId: string;

  beforeAll(async () => {
    tempDb = await startEmbeddedPostgresTestDatabase("paperclip-stop-blocker-bounded-");
    db = createDb(tempDb.connectionString);
    companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Bounded stop", issuePrefix: `B${companyId.replace(/-/g, "").slice(0, 6).toUpperCase()}` });
  }, 60_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await tempDb?.cleanup();
  });

  async function agent(name: string) {
    const [row] = await db.insert(agents).values({ companyId, name, role: "engineer", status: "paused", lifecycleState: "pausing",
      adapterType: "process", adapterConfig: {}, runtimeConfig: {}, permissions: {} }).returning();
    return row!;
  }

  async function run(agentId: string, status: string, extra: Partial<typeof heartbeatRuns.$inferInsert> = {}) {
    const [row] = await db.insert(heartbeatRuns).values({ companyId, agentId, invocationSource: "on_demand", status,
      runtimeMode: "legacy", startedAt: new Date(Date.now() - 3_600_000), finishedAt: status === "running" || status === "queued" ? null : new Date(Date.now() - 3_000_000),
      resultJson: { stdout: "x".repeat(4096) }, contextSnapshot: { paperclipWake: { blob: "y".repeat(4096) } }, ...extra }).returning();
    return row!.id;
  }

  async function blockerFor(agentId: string) {
    const heartbeat = heartbeatService(db);
    const watch = watchFullRunLoads(db);
    try {
      const blocker = await heartbeat.agentInvocationStopBlocker([agentId], "bounded stop test");
      return { blocker, loaded: watch.loaded };
    } finally {
      watch.restore();
    }
  }

  it("never loads terminal historical runs and still reports no blocker", async () => {
    const { id } = await agent("History");
    const history: string[] = [];
    for (let i = 0; i < 3; i++) for (const status of ["succeeded", "failed", "timed_out", "interrupted"]) history.push(await run(id, status));
    const { blocker, loaded } = await blockerFor(id);
    expect(blocker).toBeNull();
    expect(loaded.filter(runId => history.includes(runId))).toEqual([]);
  });

  it("keeps blocking while a live run is still being stopped and loads only that run", async () => {
    const { id } = await agent("Active");
    const history = [await run(id, "succeeded"), await run(id, "failed")];
    const live = await run(id, "running");
    const { blocker, loaded } = await blockerFor(id);
    // The stop cancels the live run first, so it is now a cancelled legacy run with no stop proof.
    expect(blocker).toBe("legacy_stop_unproven");
    expect(loaded).toContain(live);
    expect(loaded.filter(runId => history.includes(runId))).toEqual([]);
  });

  it("keeps blocking on a terminal run whose controller lease is still live", async () => {
    const { id } = await agent("Leased");
    const history = [await run(id, "succeeded")];
    const leased = await run(id, "failed", { controllerLeaseExpiresAt: new Date(Date.now() + 60_000) });
    const expired = await run(id, "failed", { controllerLeaseExpiresAt: new Date(Date.now() - 60_000) });
    const { blocker, loaded } = await blockerFor(id);
    expect(blocker).toBe("run_controller_lease_held");
    expect(loaded).toContain(leased);
    expect(loaded.filter(runId => [...history, expired].includes(runId))).toEqual([]);
  });
});
