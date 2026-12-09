import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents,
  companies,
  createDb,
  heartbeatRuns,
  type Db,
} from "@paperclipai/db";
import { agentExecutionStopBlocker, UNPROVEN_STOP_GRACE_MS } from "../services/agent-execution-stop.js";
import { resolveExternalTestDatabaseUrl } from "./helpers/external-test-database.js";
import {
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "./helpers/embedded-postgres.js";

const externalUrl = resolveExternalTestDatabaseUrl("PAPERCLIP_EXECUTION_STOP_TEST_DATABASE_URL");
const embeddedPostgresSupport = externalUrl
  ? { supported: true, reason: undefined }
  : await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

describeEmbeddedPostgres("agentExecutionStopBlocker", () => {
  let db: ReturnType<typeof createDb>;
  let tempDb: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let companyId: string;

  beforeAll(async () => {
    if (externalUrl) {
      db = createDb(externalUrl);
    } else {
      tempDb = await startEmbeddedPostgresTestDatabase("paperclip-agent-execution-stop-");
      db = createDb(tempDb.connectionString);
    }
    const [company] = await db
      .insert(companies)
      .values({ name: "Stop Blocker Co", issuePrefix: `SB${randomUUID().slice(0, 6).toUpperCase()}` })
      .returning();
    companyId = company!.id;
  }, 60_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await tempDb?.cleanup();
  });

  async function createAgent(name: string) {
    const [agent] = await db
      .insert(agents)
      .values({ companyId, name, status: "idle", lifecycleState: "pausing" })
      .returning();
    return agent!;
  }

  it("ignores historical pre-boot cancelled legacy runs with no PID (prevents pausing deadlock #188)", async () => {
    const agent = await createAgent("Legacy Historical");
    const bootAt = new Date("2026-12-04T10:00:00Z");
    const preBootFinishedAt = new Date("2026-05-06T08:00:00Z");
    await db.insert(heartbeatRuns).values({
      companyId,
      agentId: agent.id,
      status: "cancelled",
      invocationSource: "on_demand",
      runtimeMode: "legacy",
      executionStage: "running",
      startedAt: new Date("2026-05-06T07:55:00Z"),
      finishedAt: preBootFinishedAt,
      processPid: null,
      processGroupId: null,
      resultJson: { legacyPayload: "x".repeat(4096) },
    });

    const blocker = await agentExecutionStopBlocker(db, [agent.id], { bootAt });
    expect(blocker).toBeNull();
  });

  it("still blocks on recent post-boot cancelled legacy runs without cancellation acknowledgement", async () => {
    const agent = await createAgent("Legacy PostBoot");
    const bootAt = new Date("2026-12-04T10:00:00Z");
    const now = new Date("2026-12-04T10:05:00Z");
    const postBootFinishedAt = new Date(now.getTime() - 60_000);
    await db.insert(heartbeatRuns).values({
      companyId,
      agentId: agent.id,
      status: "cancelled",
      invocationSource: "on_demand",
      runtimeMode: "legacy",
      executionStage: "running",
      startedAt: new Date("2026-12-04T10:01:00Z"),
      finishedAt: postBootFinishedAt,
      processPid: null,
      processGroupId: null,
      resultJson: {},
    });

    const blocker = await agentExecutionStopBlocker(db, [agent.id], { bootAt, now });
    expect(blocker).toBe("legacy_stop_unproven");
  });

  it.each(["legacy", "native"] as const)(
    "treats a %s run cancelled longer ago than the grace window as stopped even when the server booted earlier (#187)",
    async runtimeMode => {
      const agent = await createAgent(`Old post-boot ${runtimeMode}`);
      const bootAt = new Date("2026-11-01T00:00:00Z");
      const now = new Date("2026-12-04T10:00:00Z");
      const finishedAt = new Date(now.getTime() - UNPROVEN_STOP_GRACE_MS - 60_000);
      await db.insert(heartbeatRuns).values({
        companyId,
        agentId: agent.id,
        status: "cancelled",
        invocationSource: "on_demand",
        runtimeMode,
        executionStage: "running",
        startedAt: new Date(finishedAt.getTime() - 60_000),
        finishedAt,
        processPid: null,
        processGroupId: null,
        resultJson: {},
      });
      expect(await agentExecutionStopBlocker(db, [agent.id], { bootAt, now })).toBeNull();
      // The same run is still unproven while it is inside the grace window.
      const recent = new Date(finishedAt.getTime() + 2 * 60_000);
      expect(await agentExecutionStopBlocker(db, [agent.id], { bootAt, now: recent }))
        .toBe(runtimeMode === "legacy" ? "legacy_stop_unproven" : "native_stop_unproven");
    },
  );

  it("does not let an old cancelled run hide one that was cancelled just now", async () => {
    const agent = await createAgent("Old and new");
    const bootAt = new Date("2026-11-01T00:00:00Z");
    const now = new Date("2026-12-04T10:00:00Z");
    const base = { companyId, agentId: agent.id, status: "cancelled", invocationSource: "on_demand",
      runtimeMode: "legacy" as const, executionStage: "running", processPid: null, processGroupId: null, resultJson: {} };
    await db.insert(heartbeatRuns).values({ ...base, startedAt: new Date("2026-09-14T08:00:00Z"), finishedAt: new Date("2026-09-14T08:01:00Z") });
    expect(await agentExecutionStopBlocker(db, [agent.id], { bootAt, now })).toBeNull();
    await db.insert(heartbeatRuns).values({ ...base, startedAt: new Date(now.getTime() - 120_000), finishedAt: new Date(now.getTime() - 30_000) });
    expect(await agentExecutionStopBlocker(db, [agent.id], { bootAt, now })).toBe("legacy_stop_unproven");
  });

  it("fast-fails on non-terminal runs", async () => {
    const agent = await createAgent("Running Agent");
    await db.insert(heartbeatRuns).values({
      companyId,
      agentId: agent.id,
      status: "running",
      invocationSource: "on_demand",
      runtimeMode: "legacy",
      startedAt: new Date(),
    });

    const blocker = await agentExecutionStopBlocker(db, [agent.id]);
    expect(blocker).toBe("run_not_terminal");
  });
});
