import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, type Db } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../../__tests__/helpers/embedded-postgres.js";
import { configureAgentLifecycle, createAgentLifecycle } from "../../../services/agent-lifecycle.js";
import { LIFECYCLE_PENDING_ATTENTION_PASSES, LIFECYCLE_PENDING_MAX_MS, lifecyclePendingRetryDelayMs } from "../adapters/postgres.js";
import { wakeStoppingAgentLifecycle } from "../../../services/environment-lease-release-deferral.js";

const support = await getEmbeddedPostgresTestSupport();

describe("lifecycle pending retry delay", () => {
  it("doubles the wait between passes up to a 15 minute cap", () => {
    expect(LIFECYCLE_PENDING_MAX_MS).toBe(15 * 60_000);
    const delays = Array.from({ length: 14 }, (_, index) => lifecyclePendingRetryDelayMs(index + 1));
    expect(delays.slice(0, 5)).toEqual([2_000, 4_000, 8_000, 16_000, 32_000]);
    for (let i = 1; i < delays.length; i++) expect(delays[i]).toBeGreaterThanOrEqual(delays[i - 1]!);
    expect(Math.max(...delays)).toBe(LIFECYCLE_PENDING_MAX_MS);
    expect(lifecyclePendingRetryDelayMs(10)).toBe(LIFECYCLE_PENDING_MAX_MS);
    expect(lifecyclePendingRetryDelayMs(500)).toBe(LIFECYCLE_PENDING_MAX_MS);
  });
});

(support.supported ? describe : describe.skip)("lifecycle host step that stays pending", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: Db;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-lifecycle-pending-backoff-");
    db = createDb(database.connectionString);
  }, 60_000);

  afterAll(async () => {
    await database?.cleanup();
  });

  it("records why termination is waiting and spaces out its passes", async () => {
    const companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Lifecycle", issuePrefix: `P${companyId.slice(0, 7)}` });
    const [agent] = await db.insert(agents).values({ companyId, name: "Stuck", role: "engineer", status: "idle",
      adapterType: "process", adapterConfig: {}, runtimeConfig: {}, permissions: {} }).returning();
    let hostCalls = 0;
    const worker = configureAgentLifecycle(db, { requiredPluginIds: async () => [], runPlugin: async () => "complete",
      runHost: async () => { hostCalls += 1; return { pending: "environment_lease_unreleased" }; } });
    try {
      await createAgentLifecycle(db).terminateAgent(agent!.id);
      const delays: number[] = [];
      for (let pass = 1; pass <= LIFECYCLE_PENDING_ATTENTION_PASSES + 1; pass++) {
        const before = Date.now();
        await worker.process(agent!.id);
        await worker.process(agent!.id);
        const [current] = await db.select().from(agents).where(eq(agents.id, agent!.id));
        expect(current!.lifecycleState).toBe("terminating");
        expect(current!.lifecycleOperation).toMatchObject({ pendingReason: "environment_lease_unreleased", pendingPasses: pass });
        // The error shows only after the bounded number of passes; it never replaces the retry.
        if (pass < LIFECYCLE_PENDING_ATTENTION_PASSES) expect(current!.lifecycleError).toBeNull();
        else expect(current!.lifecycleError).toContain("Still waiting after " + pass + " checks: environment_lease_unreleased");
        delays.push(Date.parse(current!.lifecycleOperation!.retryAt!) - before);
        await db.update(agents).set({ lifecycleOperation: { ...current!.lifecycleOperation!, retryAt: new Date(0).toISOString() } })
          .where(eq(agents.id, agent!.id));
      }
      expect(hostCalls).toBe(LIFECYCLE_PENDING_ATTENTION_PASSES + 1);
      for (const [index, delay] of delays.entries()) {
        expect(delay).toBeGreaterThanOrEqual(lifecyclePendingRetryDelayMs(index + 1) - 1_000);
        expect(delay).toBeLessThanOrEqual(lifecyclePendingRetryDelayMs(index + 1) + 1_000);
      }
      expect(delays.at(-1)).toBeGreaterThanOrEqual(LIFECYCLE_PENDING_MAX_MS - 1_000);
      expect(delays.at(-1)).toBeLessThanOrEqual(LIFECYCLE_PENDING_MAX_MS + 1_000);
    } finally {
      await worker.stop();
    }
  }, 60_000);

  it("finishes a stop at once when its blocker clears, without waiting out the backoff", async () => {
    const companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Lifecycle", issuePrefix: `W${companyId.slice(0, 7)}` });
    const [agent] = await db.insert(agents).values({ companyId, name: "Waiting", role: "engineer", status: "idle",
      adapterType: "process", adapterConfig: {}, runtimeConfig: {}, permissions: {} }).returning();
    let blocked = true;
    const worker = configureAgentLifecycle(db, { requiredPluginIds: async () => [], runPlugin: async () => "complete",
      runHost: async () => blocked ? { pending: "environment_lease_unreleased" } : "complete" });
    try {
      await createAgentLifecycle(db).terminateAgent(agent!.id);
      for (let pass = 1; pass <= 11; pass++) {
        await worker.process(agent!.id);
        const [current] = await db.select().from(agents).where(eq(agents.id, agent!.id));
        if (pass < 11) await db.update(agents).set({ lifecycleOperation: { ...current!.lifecycleOperation!,
          retryAt: new Date(0).toISOString() } }).where(eq(agents.id, agent!.id));
      }
      const [waiting] = await db.select().from(agents).where(eq(agents.id, agent!.id));
      expect(Date.parse(waiting!.lifecycleOperation!.retryAt!)).toBeGreaterThan(Date.now() + 30_000);
      blocked = false;
      expect(await db.transaction(tx => wakeStoppingAgentLifecycle(tx as unknown as Db, agent!.id))).toBe(true);
      await worker.process(agent!.id);
      expect((await db.select().from(agents).where(eq(agents.id, agent!.id)))[0]!.lifecycleState).toBe("terminated");
    } finally {
      await worker.stop();
    }
  }, 60_000);
});
