import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import {
  activityLog,
  agents,
  companies,
  createDb,
  heartbeatRuns,
  issueComments,
  issueRecoveryActions,
  issues,
  routineTriggers,
  routines,
  runDispositionOutbox,
} from "@paperclipai/db";
import {
  EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "./helpers/embedded-postgres.js";
import { DELIVERY_QUEUES, subscribeDeliveryWork } from "../services/delivery-work-notifications.js";
import { issueService } from "../services/issues.js";
import {
  DISPOSITION_CLAIM_LEASE_MS,
  DISPOSITION_GIVE_UP_AFTER_MS,
  DISPOSITION_RETRY_CAP_MS,
  dispositionBackoffMs,
  isPermanentRefusal,
  runDispositionOutboxEnabled,
  runDispositionOutboxService,
} from "../services/run-disposition-outbox.js";

const HOUR = 3_600_000;

// Lets a test make the next alert write throw, as a database error would.
const alertFailure = vi.hoisted(() => ({ next: null as Error | null }));
vi.mock("../services/routine-execution-alerts.js", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../services/routine-execution-alerts.js")>();
  return {
    ...actual,
    raiseRoutineExecutionAlert: async (...args: Parameters<typeof actual.raiseRoutineExecutionAlert>) => {
      const failure = alertFailure.next;
      alertFailure.next = null;
      if (failure) throw failure;
      return actual.raiseRoutineExecutionAlert(...args);
    },
  };
});

describe("disposition backoff", () => {
  it("follows 5s, 15s, 1m, 5m, 15m, then doubles up to the 1h cap", () => {
    const exact = () => 0.5;
    expect([1, 2, 3, 4, 5, 6, 7, 8, 20].map((n) => dispositionBackoffMs(n, exact))).toEqual([
      5_000, 15_000, 60_000, 300_000, 900_000, 1_800_000, DISPOSITION_RETRY_CAP_MS, DISPOSITION_RETRY_CAP_MS,
      DISPOSITION_RETRY_CAP_MS,
    ]);
  });

  it("jitters by plus or minus 20 percent and never passes the cap", () => {
    expect(dispositionBackoffMs(1, () => 0)).toBe(4_000);
    expect(dispositionBackoffMs(1, () => 1)).toBe(6_000);
    expect(dispositionBackoffMs(30, () => 1)).toBe(DISPOSITION_RETRY_CAP_MS);
  });

  it("treats 4xx as a refusal except the retryable ones", () => {
    expect([400, 403, 404, 422].map(isPermanentRefusal)).toEqual([true, true, true, true]);
    expect([408, 409, 425, 429, 500, 503, null].map((s) => isPermanentRefusal(s)))
      .toEqual([false, false, false, false, false, false, false]);
  });

  it("can be switched off with the environment", () => {
    expect(runDispositionOutboxEnabled({})).toBe(true);
    expect(runDispositionOutboxEnabled({ PAPERCLIP_RUN_DISPOSITION_OUTBOX_ENABLED: "false" })).toBe(false);
    expect(runDispositionOutboxEnabled({ PAPERCLIP_RUN_DISPOSITION_OUTBOX_ENABLED: "true" })).toBe(true);
  });
});

const support = await getEmbeddedPostgresTestSupport();
if (!support.supported) console.warn(`Skipping run disposition outbox database tests: ${support.reason ?? "unsupported"}`);

(support.supported ? describe : describe.skip)("run disposition outbox", () => {
  let temp: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let clock = new Date();
  const now = () => clock;

  beforeAll(async () => {
    temp = await startEmbeddedPostgresTestDatabase("paperclip-run-disposition-outbox-");
    db = createDb(temp.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  afterEach(async () => {
    await db.delete(runDispositionOutbox);
    await db.delete(issueRecoveryActions);
    await db.delete(issueComments);
    await db.delete(activityLog);
    await db.delete(heartbeatRuns);
    await db.delete(issues);
    await db.delete(routineTriggers);
    await db.delete(routines);
    await db.delete(agents);
    await db.delete(companies);
  });

  afterAll(async () => {
    await db.$client.end();
    await temp?.cleanup();
  });

  async function seed(options: {
    cron?: string | null;
    runStatus?: string;
    runEndedAgoMs?: number;
    issueStatus?: string;
  } = {}) {
    clock = new Date();
    const companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Outbox", issuePrefix: `O${companyId.slice(0, 6)}` });
    const [agent] = await db.insert(agents).values({ companyId, name: "Runner" }).returning();
    const [routine] = await db.insert(routines).values({
      companyId, title: "Nightly check", responsibleUserId: "owner-user", assigneeAgentId: agent!.id,
    }).returning();
    if (options.cron) {
      await db.insert(routineTriggers).values({
        companyId, routineId: routine!.id, kind: "schedule", cronExpression: options.cron, timezone: "UTC",
      });
    }
    const [issue] = await db.insert(issues).values({
      companyId, title: "Execution", status: options.issueStatus ?? "in_progress",
      assigneeAgentId: agent!.id, originKind: "routine_execution", originId: routine!.id,
    }).returning();
    const endedAt = new Date(clock.getTime() - (options.runEndedAgoMs ?? 1_000));
    const [run] = await db.insert(heartbeatRuns).values({
      companyId, agentId: agent!.id, status: options.runStatus ?? "succeeded",
      contextSnapshot: { issueId: issue!.id }, finishedAt: endedAt, createdAt: new Date(endedAt.getTime() - 60_000),
    }).returning();
    // Run completion writes the outbox row after the issue's last update.
    clock = new Date(Math.max(Date.now(), clock.getTime()) + 1);
    return { companyId, agent: agent!, routine: routine!, issue: issue!, run: run! };
  }

  const record = (f: Awaited<ReturnType<typeof seed>>, service: ReturnType<typeof runDispositionOutboxService>) =>
    service.record({ companyId: f.companyId, runId: f.run.id, issueId: f.issue.id, runFinishedAt: f.run.finishedAt });
  const issueRow = (id: string) => db.select().from(issues).where(eq(issues.id, id)).then((rows) => rows[0]!);
  const refusal = (status: number, message: string) => Object.assign(new Error(message), { status });

  it("reaches done after a 503 and then a success", async () => {
    const f = await seed();
    let calls = 0;
    const real = runDispositionOutboxService(db, { now });
    const service = runDispositionOutboxService(db, {
      now,
      random: () => 0.5,
      setStatus: async (input) => {
        calls += 1;
        if (calls === 1) throw refusal(503, "upstream unavailable");
        return issueRowUpdate(input);
      },
    });
    async function issueRowUpdate(input: { issueId: string }) {
      await db.update(issues).set({ status: "done", completedAt: clock }).where(eq(issues.id, input.issueId));
    }

    const first = await record(f, service);
    expect(first.outcome).toBe("retry");
    const [row] = await db.select().from(runDispositionOutbox);
    expect(row).toMatchObject({ state: "open", attemptCount: 1, lastError: "upstream unavailable", lastErrorStatus: 503 });
    expect(row!.nextAttemptAt.getTime() - clock.getTime()).toBe(5_000);
    expect((await issueRow(f.issue.id)).status).toBe("in_progress");

    expect((await service.attempt(row!.id)).outcome).toBe("not_claimed");
    clock = new Date(clock.getTime() + 6_000);
    const second = await service.attempt(row!.id);
    expect(second.outcome).toBe("resolved");
    expect(calls).toBe(2);
    expect((await issueRow(f.issue.id)).status).toBe("done");
    expect((await db.select().from(runDispositionOutbox))[0]).toMatchObject({ state: "resolved", resolution: "written" });
    expect(await db.select().from(issueRecoveryActions)).toHaveLength(0);
    void real;
  });

  it("closes the issue through the issue service on the first inline attempt", async () => {
    const f = await seed();
    const result = await record(f, runDispositionOutboxService(db, { now }));
    expect(result.outcome).toBe("resolved");
    const issue = await issueRow(f.issue.id);
    expect(issue.status).toBe("done");
    expect(issue.completedAt).toBeInstanceOf(Date);
    const activity = await db.select().from(activityLog).where(eq(activityLog.entityId, f.issue.id));
    expect(activity.filter((row) => (row.details as Record<string, unknown> | null)?.source === "run_disposition_outbox")).toHaveLength(1);
  });

  it("does not retry a refused write, and alerts the routine owner at once", async () => {
    const f = await seed();
    let calls = 0;
    const service = runDispositionOutboxService(db, {
      now,
      setStatus: async () => { calls += 1; throw refusal(422, "Issue is blocked by unresolved blockers"); },
    });
    const result = await record(f, service);
    expect(result.outcome).toBe("needs_attention");
    clock = new Date(clock.getTime() + 24 * HOUR - 1);
    expect((await service.attempt((await db.select().from(runDispositionOutbox))[0]!.id)).outcome).toBe("not_claimed");
    expect(calls).toBe(1);
    expect((await db.select().from(runDispositionOutbox))[0]).toMatchObject({
      state: "needs_attention", lastErrorStatus: 422, lastError: "Issue is blocked by unresolved blockers",
    });
    const actions = await db.select().from(issueRecoveryActions);
    expect(actions).toHaveLength(1);
    expect(actions[0]).toMatchObject({
      sourceIssueId: f.issue.id, cause: "routine_disposition_refused", ownerType: "user", ownerUserId: "owner-user",
    });
    expect(JSON.stringify(actions[0]!.evidence)).toContain("unresolved blockers");
  });

  it("treats a replay on a terminal issue as a no-op", async () => {
    const f = await seed();
    const service = runDispositionOutboxService(db, { now });
    await record(f, service);
    const snapshot = async () => ({
      comments: (await db.select().from(issueComments).where(eq(issueComments.issueId, f.issue.id))).length,
      activity: (await db.select().from(activityLog)).length,
      issue: await issueRow(f.issue.id),
      outbox: await db.select().from(runDispositionOutbox),
    });
    const before = await snapshot();
    clock = new Date(clock.getTime() + HOUR);
    expect((await record(f, service)).outcome).toBe("not_claimed");
    expect(await snapshot()).toEqual(before);

    // A fresh row for a different run on an already terminal issue writes nothing either.
    const [otherRun] = await db.insert(heartbeatRuns).values({
      companyId: f.companyId, agentId: f.agent.id, status: "succeeded", contextSnapshot: { issueId: f.issue.id },
    }).returning();
    let writes = 0;
    const counting = runDispositionOutboxService(db, { now, setStatus: async () => { writes += 1; } });
    const result = await counting.record({ companyId: f.companyId, runId: otherRun!.id, issueId: f.issue.id, runFinishedAt: null });
    expect(result).toMatchObject({ outcome: "resolved", resolution: "already_terminal" });
    expect(writes).toBe(0);
    expect((await snapshot()).issue).toEqual(before.issue);
  });

  it("leaves an issue alone when its agent chose another disposition", async () => {
    const f = await seed({ issueStatus: "in_review" });
    let writes = 0;
    const result = await record(f, runDispositionOutboxService(db, { now, setStatus: async () => { writes += 1; } }));
    expect(result).toMatchObject({ outcome: "resolved", resolution: "superseded" });
    expect(writes).toBe(0);
  });

  it("retries a 409 instead of treating it as a refusal", async () => {
    const f = await seed();
    const service = runDispositionOutboxService(db, {
      now, random: () => 0.5, setStatus: async () => { throw refusal(409, "The task tree changed while this task was checked."); },
    });
    expect((await record(f, service)).outcome).toBe("retry");
    expect((await db.select().from(runDispositionOutbox))[0]).toMatchObject({ state: "open", lastErrorStatus: 409 });
    expect(await db.select().from(issueRecoveryActions)).toHaveLength(0);
  });

  it("retries the row after its claim lease when the first attempt throws, and tells the worker at once", async () => {
    const f = await seed();
    let calls = 0;
    let wakes = 0;
    const service = runDispositionOutboxService(db, {
      now,
      setStatus: async () => { calls += 1; if (calls === 1) throw refusal(422, "refused"); },
    });
    const unsubscribe = subscribeDeliveryWork(db, DELIVERY_QUEUES.runDispositionOutbox, () => { wakes += 1; });
    alertFailure.next = new Error("alert write failed");
    try {
      await expect(record(f, service)).rejects.toThrow("alert write failed");
      await vi.waitFor(() => expect(wakes).toBeGreaterThan(0));
    } finally {
      unsubscribe();
      alertFailure.next = null;
    }
    const [row] = await db.select().from(runDispositionOutbox);
    expect(row).toMatchObject({ state: "open", attemptCount: 1 });
    const leaseEnd = clock.getTime() + DISPOSITION_CLAIM_LEASE_MS;
    expect(row!.nextAttemptAt.getTime()).toBe(leaseEnd);
    // The worker loads the row with this deadline.
    expect(await service.load({ issueId: f.issue.id })).toEqual([
      expect.objectContaining({ id: row!.id, nextAttemptAt: row!.nextAttemptAt }),
    ]);
    clock = new Date(leaseEnd - 1);
    expect((await service.attempt(row!.id)).outcome).toBe("not_claimed");
    clock = new Date(leaseEnd);
    expect(await service.attempt(row!.id)).toMatchObject({ outcome: "resolved", resolution: "written" });
    expect(calls).toBe(2);
  });

  it("tells the worker again after a failed inline attempt, so it follows the backoff", async () => {
    const f = await seed();
    let wakes = 0;
    const service = runDispositionOutboxService(db, {
      now, random: () => 0.5, setStatus: async () => { throw refusal(503, "upstream unavailable"); },
    });
    const unsubscribe = subscribeDeliveryWork(db, DELIVERY_QUEUES.runDispositionOutbox, () => { wakes += 1; });
    try {
      expect((await record(f, service)).outcome).toBe("retry");
      // Once for the new row, once more for its first backoff step.
      await vi.waitFor(() => expect(wakes).toBe(2));
    } finally {
      unsubscribe();
    }
    const [row] = await db.select().from(runDispositionOutbox);
    expect(await service.load({ issueId: f.issue.id })).toEqual([
      expect.objectContaining({ id: row!.id, nextAttemptAt: new Date(clock.getTime() + 5_000) }),
    ]);
  });

  describe("a retry rechecks the issue", () => {
    const failingOnce = (calls: { count: number }) => runDispositionOutboxService(db, {
      now,
      random: () => 0.5,
      setStatus: async () => { calls.count += 1; if (calls.count === 1) throw refusal(503, "upstream unavailable"); },
    });

    it("leaves the issue to a newer run that holds it", async () => {
      const f = await seed();
      const calls = { count: 0 };
      const service = failingOnce(calls);
      expect((await record(f, service)).outcome).toBe("retry");
      const [newer] = await db.insert(heartbeatRuns).values({
        companyId: f.companyId, agentId: f.agent.id, status: "running", contextSnapshot: { issueId: f.issue.id },
      }).returning();
      await db.update(issues).set({ executionRunId: newer!.id }).where(eq(issues.id, f.issue.id));
      clock = new Date(clock.getTime() + 6_000);
      const [row] = await db.select().from(runDispositionOutbox);
      expect(await service.attempt(row!.id)).toMatchObject({ outcome: "resolved", resolution: "superseded" });
      expect(calls.count).toBe(1);
      expect((await issueRow(f.issue.id)).status).toBe("in_progress");
    });

    it("still closes when only a finished run's checkout is left", async () => {
      const f = await seed();
      const calls = { count: 0 };
      const service = failingOnce(calls);
      expect((await record(f, service)).outcome).toBe("retry");
      const [older] = await db.insert(heartbeatRuns).values({
        companyId: f.companyId, agentId: f.agent.id, status: "succeeded", contextSnapshot: { issueId: f.issue.id },
        createdAt: new Date(f.run.createdAt.getTime() - 60_000),
      }).returning();
      await db.update(issues).set({ checkoutRunId: older!.id }).where(eq(issues.id, f.issue.id));
      clock = new Date(clock.getTime() + 6_000);
      const [row] = await db.select().from(runDispositionOutbox);
      expect(await service.attempt(row!.id)).toMatchObject({ outcome: "resolved", resolution: "written" });
      expect(calls.count).toBe(2);
    });

    it("still closes after a comment on the issue", async () => {
      const f = await seed();
      const calls = { count: 0 };
      const service = failingOnce(calls);
      expect((await record(f, service)).outcome).toBe("retry");
      await issueService(db).addComment(f.issue.id, "Looks fine to me.", { userId: "owner-user" });
      const [row] = await db.select().from(runDispositionOutbox);
      expect((await issueRow(f.issue.id)).updatedAt.getTime()).toBeGreaterThan(row!.createdAt.getTime());
      clock = new Date(clock.getTime() + 6_000);
      expect(await service.attempt(row!.id)).toMatchObject({ outcome: "resolved", resolution: "written" });
      expect(calls.count).toBe(2);
    });

    it("leaves an issue a person moved back to todo", async () => {
      const f = await seed();
      const calls = { count: 0 };
      const service = failingOnce(calls);
      expect((await record(f, service)).outcome).toBe("retry");
      await db.update(issues).set({ status: "todo" }).where(eq(issues.id, f.issue.id));
      clock = new Date(clock.getTime() + 6_000);
      const [row] = await db.select().from(runDispositionOutbox);
      expect(await service.attempt(row!.id)).toMatchObject({ outcome: "resolved", resolution: "superseded" });
      expect(calls.count).toBe(1);
      expect((await issueRow(f.issue.id)).status).toBe("todo");
    });

    it("leaves an issue that left in_progress and came back", async () => {
      const f = await seed();
      const calls = { count: 0 };
      const service = failingOnce(calls);
      expect((await record(f, service)).outcome).toBe("retry");
      await db.update(issues).set({ startedAt: new Date(clock.getTime() + 1_000) }).where(eq(issues.id, f.issue.id));
      clock = new Date(clock.getTime() + 6_000);
      const [row] = await db.select().from(runDispositionOutbox);
      expect(await service.attempt(row!.id)).toMatchObject({ outcome: "resolved", resolution: "superseded" });
      expect(calls.count).toBe(1);
    });

    it("leaves the issue to a newer run, even one that already finished", async () => {
      const f = await seed();
      const calls = { count: 0 };
      const service = failingOnce(calls);
      expect((await record(f, service)).outcome).toBe("retry");
      await db.insert(heartbeatRuns).values({
        companyId: f.companyId, agentId: f.agent.id, status: "failed", contextSnapshot: { issueId: f.issue.id },
      });
      clock = new Date(clock.getTime() + 6_000);
      const [row] = await db.select().from(runDispositionOutbox);
      expect(await service.attempt(row!.id)).toMatchObject({ outcome: "resolved", resolution: "superseded" });
      expect(calls.count).toBe(1);
    });

    it("keeps the stale check on the issue while its row is open, and alerts once the row is superseded", async () => {
      const f = await seed({ cron: "0 * * * *", runEndedAgoMs: 3 * HOUR });
      const calls = { count: 0 };
      const service = failingOnce(calls);
      expect((await record(f, service)).outcome).toBe("retry");
      const [row] = await db.select().from(runDispositionOutbox);
      // The routine period has passed, but the worker owns the row.
      expect(await service.sweepStaleExecutions({ issueId: f.issue.id })).toMatchObject({
        alerted: 0, nextDueAt: new Date(row!.nextAttemptAt.getTime() + DISPOSITION_CLAIM_LEASE_MS),
      });
      await db.update(issues).set({ status: "todo" }).where(eq(issues.id, f.issue.id));
      clock = new Date(clock.getTime() + 6_000);
      let wakes = 0;
      const unsubscribe = subscribeDeliveryWork(db, DELIVERY_QUEUES.runDispositionOutbox, () => { wakes += 1; });
      try {
        expect(await service.attempt(row!.id)).toMatchObject({ outcome: "resolved", resolution: "superseded" });
        await vi.waitFor(() => expect(wakes).toBe(1));
      } finally {
        unsubscribe();
      }
      expect(await service.loadStaleExecutions({ issueId: f.issue.id })).toMatchObject({
        rows: [{ issueId: f.issue.id, dueAt: expect.any(Date) }],
      });
      expect(await service.sweepStaleExecutions({ issueId: f.issue.id })).toMatchObject({ alerted: 1 });
    });
  });

  it("gives up after 24 hours and the alert carries the stored last_error", async () => {
    const f = await seed();
    const service = runDispositionOutboxService(db, {
      now, random: () => 0.5, setStatus: async () => { throw refusal(503, "database is starting up"); },
    });
    expect((await record(f, service)).outcome).toBe("retry");
    const [row] = await db.select().from(runDispositionOutbox);
    clock = new Date(row!.createdAt.getTime() + DISPOSITION_GIVE_UP_AFTER_MS + 1_000);
    await db.update(runDispositionOutbox).set({ nextAttemptAt: clock }).where(eq(runDispositionOutbox.id, row!.id));
    const result = await service.attempt(row!.id);
    expect(result.outcome).toBe("given_up");
    expect((await db.select().from(runDispositionOutbox))[0]).toMatchObject({
      state: "given_up", lastError: "database is starting up", lastErrorStatus: 503,
    });
    const [action] = await db.select().from(issueRecoveryActions);
    expect(action).toMatchObject({ cause: "routine_disposition_given_up", ownerType: "board", status: "active" });
    expect(JSON.stringify(action!.evidence)).toContain("database is starting up");
    const comments = await db.select().from(issueComments).where(eq(issueComments.issueId, f.issue.id));
    expect(comments.map((c) => c.body).join("\n")).toContain("Last error: database is starting up");
  });

  describe("stale execution sweep", () => {
    it("alerts once when the process died before any row was written", async () => {
      const f = await seed({ cron: "0 * * * *", runEndedAgoMs: 2 * HOUR });
      const service = runDispositionOutboxService(db, { now });
      expect(await service.sweepStaleExecutions()).toMatchObject({ alerted: 1 });
      const [action] = await db.select().from(issueRecoveryActions);
      expect(action).toMatchObject({ sourceIssueId: f.issue.id, cause: "routine_execution_stale", ownerType: "user", ownerUserId: "owner-user" });
      expect(await db.select().from(runDispositionOutbox)).toHaveLength(0);
      expect(await service.sweepStaleExecutions()).toMatchObject({ alerted: 0 });
      expect(await db.select().from(issueRecoveryActions)).toHaveLength(1);
    });

    it("waits one routine period before alerting", async () => {
      await seed({ cron: "0 * * * *", runEndedAgoMs: 30 * 60_000 });
      const service = runDispositionOutboxService(db, { now });
      expect(await service.sweepStaleExecutions()).toMatchObject({ alerted: 0 });
      clock = new Date(clock.getTime() + 31 * 60_000);
      expect(await service.sweepStaleExecutions()).toMatchObject({ alerted: 1 });
    });

    it("reports when a waiting candidate becomes due, and checks one issue alone", async () => {
      const waiting = await seed({ cron: "0 * * * *", runEndedAgoMs: 30 * 60_000 });
      const other = await seed({ cron: "0 * * * *", runEndedAgoMs: 20 * 60_000 });
      const service = runDispositionOutboxService(db, { now });
      const dueAt = waiting.run.finishedAt!.getTime() + HOUR + 1;
      const loaded = await service.loadStaleExecutions();
      expect(loaded.cursor).toBeNull();
      expect(loaded.rows.find((row) => row.issueId === waiting.issue.id)?.dueAt.getTime()).toBe(dueAt);
      expect(loaded.rows.map((row) => row.issueId)).toContain(other.issue.id);
      const scoped = await service.loadStaleExecutions({ issueId: waiting.issue.id, companyId: waiting.companyId });
      expect(scoped.rows.map((row) => row.issueId)).toEqual([waiting.issue.id]);
      const first = await service.sweepStaleExecutions({ issueId: waiting.issue.id, companyId: waiting.companyId });
      expect(first).toMatchObject({ examined: 1, alerted: 0 });
      expect(first.nextDueAt?.getTime()).toBe(dueAt);
      clock = new Date(dueAt);
      expect(await service.sweepStaleExecutions({ issueId: waiting.issue.id, companyId: waiting.companyId }))
        .toEqual({ examined: 1, alerted: 1, nextDueAt: null });
      expect((await service.loadStaleExecutions()).rows.map((row) => row.issueId)).toEqual([other.issue.id]);
    });

    it("uses a 6 hour grace for a routine with no schedule", async () => {
      await seed({ cron: null, runEndedAgoMs: 5 * HOUR });
      const service = runDispositionOutboxService(db, { now });
      expect(await service.sweepStaleExecutions()).toMatchObject({ alerted: 0 });
      clock = new Date(clock.getTime() + 2 * HOUR);
      expect(await service.sweepStaleExecutions()).toMatchObject({ alerted: 1 });
    });

    it("also catches a run that failed, and ignores issues that are terminal, retrying or running", async () => {
      const failed = await seed({ cron: "0 * * * *", runStatus: "failed", runEndedAgoMs: 3 * HOUR });
      await db.update(issues).set({ status: "done", completedAt: new Date() }).where(eq(issues.id, failed.issue.id));
      const retrying = await seed({ cron: "0 * * * *", runEndedAgoMs: 3 * HOUR });
      await db.insert(runDispositionOutbox).values({
        companyId: retrying.companyId, runId: retrying.run.id, issueId: retrying.issue.id, targetStatus: "done",
        completedAt: new Date(), nextAttemptAt: new Date(Date.now() + 60_000),
      });
      await seed({ cron: "0 * * * *", runStatus: "running", runEndedAgoMs: 3 * HOUR });
      const service = runDispositionOutboxService(db, { now });
      expect(await service.sweepStaleExecutions()).toMatchObject({ alerted: 0 });
      const lost = await seed({ cron: "0 * * * *", runStatus: "failed", runEndedAgoMs: 3 * HOUR });
      expect(await service.sweepStaleExecutions()).toMatchObject({ alerted: 1 });
      expect((await db.select().from(issueRecoveryActions))[0]!.sourceIssueId).toBe(lost.issue.id);
    });

    it("stops deferring to an open row once it is overdue by more than a claim lease", async () => {
      const f = await seed({ cron: "0 * * * *", runEndedAgoMs: 3 * HOUR });
      await db.insert(runDispositionOutbox).values({
        companyId: f.companyId, runId: f.run.id, issueId: f.issue.id, targetStatus: "done",
        completedAt: new Date(), nextAttemptAt: new Date(clock.getTime() - DISPOSITION_CLAIM_LEASE_MS + 1_000),
      });
      const service = runDispositionOutboxService(db, { now });
      expect(await service.sweepStaleExecutions()).toMatchObject({ alerted: 0 });
      clock = new Date(clock.getTime() + 2_000);
      expect(await service.sweepStaleExecutions()).toMatchObject({ alerted: 1 });
      expect((await db.select().from(issueRecoveryActions))[0]!.sourceIssueId).toBe(f.issue.id);
    });
  });
});
