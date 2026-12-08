import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import {
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "./helpers/embedded-postgres.js";
import { ACTIVE_RUN_OUTPUT_PROGRESS_FLUSH_INTERVAL_MS, heartbeatService } from "../services/heartbeat.ts";

// Regression coverage for a production incident: a transient Postgres error
// (HA failover dropping the connection, SQLSTATE 57P01) during the
// non-critical run-output-progress flush was propagated uncaught through the
// onLog callback and failed the heartbeat run as adapter_failed.
// flushOutputProgress must now catch its own DB errors so a dropped
// connection on this write does not fail the run.

const adapterExecute = vi.hoisted(() => vi.fn());

vi.mock("../adapters/index.js", async () => {
  const actual = await vi.importActual<typeof import("../adapters/index.js")>("../adapters/index.js");
  return {
    ...actual,
    getServerAdapter: vi.fn(() => ({
      type: "codex_local",
      supportsLocalAgentJwt: false,
      execute: adapterExecute,
    })),
  };
});

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

if (!embeddedPostgresSupport.supported) {
  console.warn(
    `Skipping embedded Postgres output-progress flush resilience tests on this host: ${embeddedPostgresSupport.reason ?? "unsupported environment"}`,
  );
}

type Db = ReturnType<typeof createDb>;

// A sequence counts attempted writes even when the progress transaction rolls back.
async function failOutputProgressWrites(db: Db, failures: "all" | "first") {
  await db.execute(sql`create sequence output_progress_attempts`);
  await db.execute(sql`create function fail_output_progress() returns trigger language plpgsql as $$
    declare attempt bigint;
    begin
      attempt := nextval('output_progress_attempts');
      if attempt = 1 or ${sql.raw(failures === "all" ? "true" : "false")} then
        raise exception 'simulated output-progress connection loss' using errcode = '57P01';
      end if;
      return new;
    end;
  $$`);
  await db.execute(sql`create trigger fail_output_progress before update of last_output_seq on heartbeat_runs
    for each row execute function fail_output_progress()`);
}

function errorHasPostgresCode(error: unknown, code: string): boolean {
  let current: unknown = error;
  for (let depth = 0; depth < 4; depth += 1) {
    if (!current || typeof current !== "object") return false;
    const record = current as { code?: unknown; cause?: unknown };
    if (record.code === code) return true;
    current = record.cause;
  }
  return false;
}

async function truncateCompaniesWithDeadlockRetry(db: Db) {
  for (let attempt = 0; attempt < 5; attempt += 1) {
    try {
      await db.execute(sql.raw(`TRUNCATE TABLE "companies" CASCADE`));
      return;
    } catch (error) {
      if (!errorHasPostgresCode(error, "40P01") || attempt === 4) {
        throw error;
      }
      await new Promise((resolve) => setTimeout(resolve, 50 * (attempt + 1)));
    }
  }
}

async function seedRunTarget(db: Db) {
  const companyId = randomUUID();
  const agentId = randomUUID();
  const issueId = randomUUID();
  const responsibleUserId = randomUUID();
  const issuePrefix = `T${companyId.replace(/-/g, "").slice(0, 6).toUpperCase()}`;

  await db.insert(companies).values({
    id: companyId,
    name: "Flush Resilience Co",
    issuePrefix,
    requireBoardApprovalForNewAgents: false,
    defaultResponsibleUserId: responsibleUserId,
  });
  await db.insert(authUsers).values({
    id: responsibleUserId,
    name: "Responsible user",
    email: `${responsibleUserId}@example.test`,
    createdAt: new Date(),
    updatedAt: new Date(),
  });
  await db.insert(companyMemberships).values({
    companyId,
    principalType: "user",
    principalId: responsibleUserId,
    membershipRole: "owner",
    status: "active",
  });
  await db.insert(agents).values({
    id: agentId,
    companyId,
    name: "CodexCoder",
    role: "engineer",
    status: "idle",
    adapterType: "codex_local",
    adapterConfig: {},
    runtimeConfig: {
      heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 },
    },
    permissions: {},
  });
  await db.insert(issues).values({
    id: issueId,
    companyId,
    title: "Survive a dropped connection during output-progress flush",
    status: "in_progress",
    priority: "medium",
    responsibleUserId,
    assigneeAgentId: agentId,
    issueNumber: 1,
    identifier: `${issuePrefix}-1`,
  });

  return { companyId, agentId, issueId };
}

describeEmbeddedPostgres("heartbeat run output-progress flush resilience", () => {
  let realDb!: Db;
  let tempDb: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;

  beforeAll(async () => {
    tempDb = await startEmbeddedPostgresTestDatabase("paperclip-flush-resilience-");
    realDb = createDb(tempDb.connectionString);
  }, 20_000);

  afterEach(async () => {
    adapterExecute.mockReset();
    await realDb.execute(sql`drop trigger if exists fail_output_progress on heartbeat_runs`);
    await realDb.execute(sql`drop function if exists fail_output_progress()`);
    await realDb.execute(sql`drop sequence if exists output_progress_attempts`);
    await truncateCompaniesWithDeadlockRetry(realDb);
  });

  afterAll(async () => {
    await tempDb?.cleanup();
  });

  it("completes the run and does not throw when the output-progress DB write fails", async () => {
    const { agentId, issueId } = await seedRunTarget(realDb);
    await failOutputProgressWrites(realDb, "all");

    adapterExecute.mockImplementationOnce(async (input: { onLog: (stream: "stdout" | "stderr", chunk: string) => Promise<void> }) => {
      // Simulates a real child-process log chunk arriving mid-run. Before the
      // fix, the DB error from the output-progress transaction propagated
      // uncaught through this await and out of adapter.execute entirely.
      await input.onLog("stdout", "agent output while Postgres briefly drops the connection\n");
      await realDb.update(issues).set({ status: "done" }).where(eq(issues.id, issueId));
      return {
        exitCode: 0,
        signal: null,
        timedOut: false,
        summary: "Completed despite a dropped output-progress flush.",
        provider: "test",
        model: "test-model",
      };
    });

    const heartbeat = heartbeatService(realDb);

    // The core regression assertion: this must resolve, not reject or crash
    // the process, even though the onLog-triggered flush fails underneath it.
    const run = await heartbeat.wakeup(agentId, {
      source: "automation",
      triggerDetail: "system",
      reason: "issue_commented",
      payload: { issueId },
      contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_commented", skipIssueComment: true },
    });
    expect(run).not.toBeNull();

    await heartbeat.drainActiveRunExecutions();
    const finishedRun = await heartbeat.getRun(run!.id);
    expect(finishedRun).toMatchObject({ status: "succeeded", errorCode: null, error: null });
    expect(adapterExecute).toHaveBeenCalledTimes(1);

    const [attempts] = await realDb.execute<{ attempted: boolean }>(sql`select is_called as attempted from output_progress_attempts`);
    expect(attempts.attempted).toBe(true);
    expect(finishedRun?.lastOutputSeq).toBe(0);
  }, 20_000);

  it("bounds retries after a failed flush and recovers once the flush interval elapses", async () => {
    const { agentId, issueId } = await seedRunTarget(realDb);
    await failOutputProgressWrites(realDb, "first");

    const startTime = new Date();
    vi.useFakeTimers({ toFake: ["Date"] });
    vi.setSystemTime(startTime);

    try {
      adapterExecute.mockImplementationOnce(async (input: { onLog: (stream: "stdout" | "stderr", chunk: string) => Promise<void> }) => {
        // First chunk: the flush attempt fails. Per the fix, this must still
        // advance the throttle timestamp instead of leaving it unset.
        await input.onLog("stdout", "chunk 1\n");

        // Two more chunks arrive well inside the flush interval opened by the
        // failed attempt. Before the fix, each of these retried the DB write
        // on every chunk; now they must be throttled with no further writes.
        vi.setSystemTime(new Date(startTime.getTime() + 10_000));
        await input.onLog("stdout", "chunk 2\n");
        vi.setSystemTime(new Date(startTime.getTime() + 20_000));
        await input.onLog("stdout", "chunk 3\n");

        // Once the interval has genuinely elapsed, the next chunk must flush
        // again and succeed.
        vi.setSystemTime(new Date(startTime.getTime() + ACTIVE_RUN_OUTPUT_PROGRESS_FLUSH_INTERVAL_MS + 5_000));
        await input.onLog("stdout", "chunk 4\n");
        await realDb.update(issues).set({ status: "done" }).where(eq(issues.id, issueId));

        return {
          exitCode: 0,
          signal: null,
          timedOut: false,
          summary: "Completed after a bounded retry and a recovered flush.",
          provider: "test",
          model: "test-model",
        };
      });

      const heartbeat = heartbeatService(realDb);
      const run = await heartbeat.wakeup(agentId, {
        source: "automation",
        triggerDetail: "system",
        reason: "issue_commented",
        payload: { issueId },
        contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_commented", skipIssueComment: true },
      });
      expect(run).not.toBeNull();

      await heartbeat.drainActiveRunExecutions();
      const finishedRun = await heartbeat.getRun(run!.id);
      expect(finishedRun).toMatchObject({ status: "succeeded", errorCode: null, error: null });

      // Chunks 2 and 3 landed inside the throttle window opened by the failed
      // first attempt, so they must not have triggered their own DB writes:
      // exactly two attempts total (the failed one, then the recovered one).
      // This holds regardless of any other log lines the run pipeline itself
      // emits before "chunk 1" (e.g. a fresh-session notice on a brand-new
      // agent), since those land at the same instant as the failed attempt
      // and are throttled by the same window.
      const [attempts] = await realDb.execute<{ count: number }>(sql`select last_value::int as count from output_progress_attempts`);
      expect(attempts.count).toBe(2);

      // The recovered flush persisted chunk 4's progress, proving the run can
      // flush again once the interval has genuinely elapsed. Assert on the
      // timestamp (an exact value we control) rather than the sequence
      // number, which also counts any log lines the pipeline emits before
      // "chunk 1".
      expect(finishedRun?.lastOutputAt).toEqual(new Date(startTime.getTime() + ACTIVE_RUN_OUTPUT_PROGRESS_FLUSH_INTERVAL_MS + 5_000));
      expect(finishedRun?.lastOutputSeq).toBeGreaterThanOrEqual(4);
    } finally {
      vi.useRealTimers();
    }
  }, 20_000);
});
