import { randomBytes, randomUUID } from "node:crypto";
import {
  agents,
  approvals,
  authUsers,
  companies,
  companyMemberships,
  createDb,
  decisionQueueItems,
  decisionQueues,
  heartbeatRuns,
  issueRecoveryActions,
  issues,
  issueThreadInteractions,
  issueWorkProducts,
  type Db,
} from "@paperclipai/db";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "../../__tests__/helpers/embedded-postgres.js";
import {
  createFullDatabaseResponseCapture,
  installDatabaseResponseCapture,
} from "../../__tests__/helpers/full-database-response-capture.js";
import { attentionService } from "../attention.js";
import { decisionQueueService } from "../decision-queues.js";
import { createSystemRecovery } from "../system-recovery-state.js";
import { taskInterruptionPresentations } from "../task-interruption-presentation.js";
import { recoveryService } from "./service.js";
import { continueSweepTaskFromSavedWork } from "./sweep-saved-work-continuation.js";

const support = await getEmbeddedPostgresTestSupport();
const CAPTURE_TABLES = {
  agents,
  approvals,
  companies,
  decisionQueueItems,
  decisionQueues,
  heartbeatRuns,
  issueRecoveryActions,
  issues,
  issueThreadInteractions,
  issueWorkProducts,
};

describe.skipIf(!support.supported)("issue #187 bounded reads and chunking regressions", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("pc187-read-bounds-");
    db = createDb(database.connectionString);
  }, 60_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 2 });
    await database?.cleanup();
  });

  async function measureDbBytes<T>(fn: () => Promise<T>) {
    const events: Array<Record<string, unknown>> = [];
    const now = Date.now();
    const capture = createFullDatabaseResponseCapture(
      { start: now - 100, end: now + 59_000 },
      (event) => events.push(event),
    );
    installDatabaseResponseCapture(db, CAPTURE_TABLES, capture);
    try {
      const result = await fn();
      capture.flush();
      const summary = events.find((e) => e.event === "paperclip.test_db_response_capture.summary.v1");
      return {
        result,
        bytes: Number(summary?.responseValueBytes ?? 0),
        queries: Number(summary?.completedQueries ?? 0),
        events,
      };
    } finally {
      capture.flush();
    }
  }

  async function seedCompanyWithLargeBlobs() {
    const companyId = randomUUID();
    const agentId = randomUUID();
    const userId = `board-${randomUUID()}`;
    const bulk = randomBytes(128 * 1024).toString("base64");
    await db.insert(companies).values({
      id: companyId,
      name: "Bounded Read Co",
      issuePrefix: `B${companyId.slice(0, 6)}`,
    });
    await db.insert(authUsers).values({
      id: userId,
      name: "Operator",
      email: `${userId}@example.test`,
      emailVerified: true,
      createdAt: new Date(),
      updatedAt: new Date(),
    });
    await db.insert(companyMemberships).values({
      companyId,
      principalType: "user",
      principalId: userId,
      status: "active",
      membershipRole: "owner",
    });
    await db.insert(agents).values({
      id: agentId,
      companyId,
      name: "Worker",
      adapterType: "codex_local",
      status: "idle",
      adapterConfig: { promptTemplate: bulk, paperclipSkillSync: { desiredSkills: [] } },
      runtimeConfig: {},
      permissions: {},
    });
    return { companyId, agentId, userId, bulk };
  }

  it("bounds assignedWork.loadFacts and taskInterruptionPresentations reads without loading adapterConfig, evidence, or run blobs", async () => {
    const { companyId, agentId, bulk } = await seedCompanyWithLargeBlobs();
    const issueId = randomUUID();
    const runId = randomUUID();
    const now = new Date();
    await db.insert(issues).values({
      id: issueId,
      companyId,
      title: "Blocked task with heavy blobs",
      status: "blocked",
      assigneeAgentId: agentId,
      blockedTransitionAt: new Date(now.getTime() - 60 * 60_000),
      updatedAt: new Date(now.getTime() - 60 * 60_000),
    });
    await db.insert(heartbeatRuns).values({
      id: runId,
      companyId,
      agentId,
      scopeKind: "issue",
      issueId,
      nativeIssueId: issueId,
      status: "failed",
      runtimeMode: "native",
      errorCode: "adapter_failed",
      error: "Transient upstream failure",
      startedAt: new Date(now.getTime() - 2 * 60 * 60_000),
      finishedAt: new Date(now.getTime() - 60 * 60_000),
      contextSnapshot: {
        issueId,
        wakeReason: "issue_continuation_needed",
        prompt: bulk,
      },
      resultJson: {
        stdout: bulk,
        stderr: bulk,
        executionRecovery: { kind: "bootstrap", providerWorkStarted: false },
      },
      runnerProfileJson: {
        nativeExecutionInput: {
          schema: "paperclip.native-execution-input.v1",
          binding: { companyId, runId, agentId, issueId },
          provider: { kind: "codex" },
          runtimeContext: { prompt: bulk },
        },
      },
    });
    await db.insert(issueRecoveryActions).values({
      companyId,
      sourceIssueId: issueId,
      kind: "stranded_assigned_issue",
      status: "escalated",
      ownerType: "board",
      cause: "adapter_failed",
      fingerprint: `fp-${runId}`,
      evidence: {
        latestRunId: runId,
        runId,
        systemRecovery: createSystemRecovery(runId),
        diagnosticDump: bulk,
      },
      nextAction: "Inspect failed run",
    });

    const recovery = recoveryService(db, { enqueueWakeup: async () => null });
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));

    const factsRead = await measureDbBytes(() => recovery.assignedWork.loadFacts(companyId, [issue!]));
    const fact = factsRead.result.get(issueId);
    expect(fact?.activeRecoveryAction?.continuedBySweep).toBe(true);
    expect(fact?.agent?.invokable).toBe(true);
    expect(factsRead.bytes).toBeLessThan(32 * 1024);

    const interruptionRead = await measureDbBytes(() => taskInterruptionPresentations(db, companyId, [issue!]));
    expect(interruptionRead.result.get(issueId)).toBeTruthy();
    expect(interruptionRead.bytes).toBeLessThan(32 * 1024);
  });

  it("bounds continueSweepTaskFromSavedWork reads without transferring contextSnapshot or runnerProfileJson blobs", async () => {
    const { companyId, agentId, bulk } = await seedCompanyWithLargeBlobs();
    const issueId = randomUUID();
    const runId = randomUUID();
    const finishedAt = new Date(Date.now() - 60_000);
    await db.insert(issues).values({
      id: issueId,
      companyId,
      title: "Saved-work continuation task",
      status: "in_progress",
      assigneeAgentId: agentId,
    });
    await db.insert(heartbeatRuns).values({
      id: runId,
      companyId,
      agentId,
      status: "failed",
      errorCode: "configuration_incomplete",
      error: "Missing API key",
      finishedAt,
      contextSnapshot: { issueId, prompt: bulk },
      runnerProfileJson: {
        nativeExecutionInput: {
          provider: { kind: "codex" },
          runtimeContext: { prompt: bulk },
        },
      },
    });

    const read = await measureDbBytes(() =>
      continueSweepTaskFromSavedWork(
        db,
        {
          companyId,
          issueId,
          latestRun: {
            id: runId,
            status: "failed",
            errorCode: "configuration_incomplete",
            finishedAt,
            settlingUntil: null,
            operatorStopped: false,
          },
        },
        new Date(),
      ),
    );
    expect(read.result).toBeNull();
    expect(read.bytes).toBeLessThan(8 * 1024);
  });

  it("bounds reconcileStrandedAssignedIssues reads (runnerProfileJson, 10-run retry context, oversized stdout/stderr) while keeping quota classification", async () => {
    const { companyId, agentId, bulk } = await seedCompanyWithLargeBlobs();
    const issueId = randomUUID();
    await db.insert(issues).values({
      id: issueId,
      companyId,
      title: "Stranded adapter_failed task",
      status: "in_progress",
      assigneeAgentId: agentId,
      updatedAt: new Date(Date.now() - 2 * 60 * 60_000),
    });

    const baseTime = Date.now() - 60 * 60_000;
    for (let i = 0; i < 4; i++) {
      const runId = randomUUID();
      await db.insert(heartbeatRuns).values({
        id: runId,
        companyId,
        agentId,
        status: "failed",
        runtimeMode: "native",
        errorCode: "adapter_failed",
        error: "Process exited with code 1",
        createdAt: new Date(baseTime + i * 60_000),
        startedAt: new Date(baseTime + i * 60_000),
        finishedAt: new Date(baseTime + i * 60_000 + 30_000),
        contextSnapshot: {
          issueId,
          retryReason: "issue_continuation_needed",
          prompt: bulk,
        },
        resultJson: {
          stdout: `${bulk}\nYou've hit your usage limit. Try again after 2099-01-01T00:00:00Z`,
          stderr: bulk,
        },
        runnerProfileJson: {
          nativeExecutionInput: {
            provider: { kind: "codex" },
            runtimeContext: { prompt: bulk },
          },
        },
      });
    }

    const recovery = recoveryService(db, { enqueueWakeup: async () => null });
    const measured = await measureDbBytes(() =>
      recovery.reconcileStrandedAssignedIssues({
        companyId,
        issueId,
        skipRelatedRecovery: true,
      }),
    );
    expect(measured.bytes).toBeLessThan(64 * 1024);
    const updatedRuns = await db.select({ errorCode: heartbeatRuns.errorCode }).from(heartbeatRuns)
      .where(eq(heartbeatRuns.companyId, companyId));
    expect(updatedRuns.some((r) => r.errorCode === "provider_quota")).toBe(true);
  });

  it("pages reconcileActiveRecoveryActions cleanly across more than 100 active recovery actions without skipping rows", async () => {
    const { companyId, agentId } = await seedCompanyWithLargeBlobs();
    const total = 115;
    const doneIssueIds: string[] = [];
    for (let i = 0; i < total; i++) {
      const issueId = randomUUID();
      doneIssueIds.push(issueId);
      await db.insert(issues).values({
        id: issueId,
        companyId,
        title: `Done task #${i + 1}`,
        status: "done",
        assigneeAgentId: agentId,
      });
      await db.insert(issueRecoveryActions).values({
        companyId,
        sourceIssueId: issueId,
        kind: "stranded_assigned_issue",
        status: "active",
        ownerType: "board",
        cause: "adapter_failed",
        fingerprint: `fp-page-${i}-${issueId}`,
        evidence: { note: "terminal cleanup" },
        nextAction: "Resolve after issue completion",
      });
    }

    const recovery = recoveryService(db, { enqueueWakeup: async () => null });
    const res = await recovery.reconcileActiveRecoveryActions({ companyId });
    expect(res.resolved).toBe(total);
    const remaining = await db
      .select({ id: issueRecoveryActions.id })
      .from(issueRecoveryActions)
      .where(eq(issueRecoveryActions.companyId, companyId));
    const activeRemaining = await db
      .select({ status: issueRecoveryActions.status })
      .from(issueRecoveryActions)
      .where(eq(issueRecoveryActions.companyId, companyId));
    expect(remaining).toHaveLength(total);
    expect(activeRemaining.every((r) => r.status === "resolved")).toBe(true);
  });

  it("bounds attention.list reads for issueRecoveryActions without loading large evidence blobs", async () => {
    const { companyId, agentId, userId, bulk } = await seedCompanyWithLargeBlobs();
    const issueId = randomUUID();
    await db.insert(issues).values({
      id: issueId,
      companyId,
      title: "Attention recovery issue",
      status: "in_progress",
      assigneeAgentId: agentId,
    });
    await db.insert(issueRecoveryActions).values({
      companyId,
      sourceIssueId: issueId,
      kind: "stranded_assigned_issue",
      status: "escalated",
      ownerType: "board",
      cause: "adapter_failed",
      fingerprint: `fp-attn-${issueId}`,
      evidence: { diagnosticDump: bulk },
      nextAction: "Review failure",
    });

    const boardActor = {
      type: "board" as const,
      userId,
      companyIds: [companyId],
      memberships: [{ companyId, membershipRole: "owner", status: "active" }],
      source: "session" as const,
    };
    const measured = await measureDbBytes(() =>
      attentionService(db).list(companyId, { userId, actor: boardActor, limit: 20 }),
    );
    expect(measured.result.items.some((item) => item.sourceKind === "recovery_action")).toBe(true);
    expect(measured.bytes).toBeLessThan(32 * 1024);
  });

  it("chunks decisionQueues.list and preserves privacy and board-only filtering without double-querying issues", async () => {
    const { companyId, agentId, userId } = await seedCompanyWithLargeBlobs();
    const otherUserId = `other-${randomUUID()}`;
    await db.insert(authUsers).values({
      id: otherUserId,
      name: "Member",
      email: `${otherUserId}@example.test`,
      emailVerified: true,
      createdAt: new Date(),
      updatedAt: new Date(),
    });
    await db.insert(companyMemberships).values({
      companyId,
      principalType: "user",
      principalId: otherUserId,
      status: "active",
      membershipRole: "member",
    });

    const [queue] = await db.insert(decisionQueues).values({
      companyId,
      key: "large-triage",
      title: "Large Triage",
      createdByType: "user",
      createdByUserId: userId,
    }).returning();

    const publicIssueIds: string[] = [];
    const issueInserts: Array<typeof issues.$inferInsert> = [];
    for (let i = 0; i < 550; i++) {
      const id = randomUUID();
      publicIssueIds.push(id);
      issueInserts.push({
        id,
        companyId,
        title: `Queue issue ${i + 1}`,
        status: "in_review",
        assigneeAgentId: agentId,
        createdByUserId: userId,
      });
    }
    const privateIssueId = randomUUID();
    issueInserts.push({
      id: privateIssueId,
      companyId,
      title: "Private issue",
      status: "in_review",
      visibility: "private",
      createdByUserId: userId,
      responsibleUserId: userId,
    });
    const hiddenIssueId = randomUUID();
    issueInserts.push({
      id: hiddenIssueId,
      companyId,
      title: "Hidden issue",
      status: "in_review",
      hiddenAt: new Date(),
      createdByUserId: userId,
    });
    for (let i = 0; i < issueInserts.length; i += 200) {
      await db.insert(issues).values(issueInserts.slice(i, i + 200));
    }

    const approvalId = randomUUID();
    await db.insert(approvals).values({
      id: approvalId,
      companyId,
      type: "request_board_approval",
      status: "pending",
      payload: {},
    });

    const queueItems: Array<typeof decisionQueueItems.$inferInsert> = [
      ...publicIssueIds.map((id) => ({
        companyId,
        queueId: queue!.id,
        sourceKind: "review" as const,
        sourceId: id,
        addedByType: "system" as const,
      })),
      {
        companyId,
        queueId: queue!.id,
        sourceKind: "review" as const,
        sourceId: privateIssueId,
        addedByType: "system" as const,
      },
      {
        companyId,
        queueId: queue!.id,
        sourceKind: "review" as const,
        sourceId: hiddenIssueId,
        addedByType: "system" as const,
      },
      {
        companyId,
        queueId: queue!.id,
        sourceKind: "approval" as const,
        sourceId: approvalId,
        addedByType: "system" as const,
      },
      // Non-existent source must never be counted
      {
        companyId,
        queueId: queue!.id,
        sourceKind: "review" as const,
        sourceId: randomUUID(),
        addedByType: "system" as const,
      },
    ];
    for (let i = 0; i < queueItems.length; i += 200) {
      await db.insert(decisionQueueItems).values(queueItems.slice(i, i + 200));
    }

    const queuesSvc = decisionQueueService(db);
    const ownerActor = {
      type: "board" as const,
      userId,
      companyIds: [companyId],
      memberships: [{ companyId, membershipRole: "owner", status: "active" }],
      source: "session" as const,
    };
    const memberActor = {
      type: "board" as const,
      userId: otherUserId,
      companyIds: [companyId],
      memberships: [{ companyId, membershipRole: "member", status: "active" }],
      source: "session" as const,
    };
    const agentActor = {
      type: "agent" as const,
      source: "agent_key" as const,
      companyId,
      agentId,
      keyId: null,
      keyScope: { kind: "standard" as const },
      runId: null,
    };

    const previousPrivacyMode = process.env.PAPERCLIP_ISSUE_PRIVACY_MODE;
    process.env.PAPERCLIP_ISSUE_PRIVACY_MODE = "enforce";
    try {
      const ownerMeasured = await measureDbBytes(() => queuesSvc.list(companyId, ownerActor));
      expect(ownerMeasured.result[0]?.itemCount).toBe(552); // 550 public + 1 private (creator) + 1 approval
      // Board list() must not double-query `issues` (resolve + decideReads): at most 2 issue lookups across 2 chunks (500 + 54)
      const issueEntries = ownerMeasured.events.filter(
        (e) => e.event === "paperclip.test_db_response_capture.entry.v1" && e.table === "issues",
      );
      const totalIssueRowsReturned = issueEntries.reduce((sum, e) => sum + Number(e.rows ?? 0), 0);
      expect(totalIssueRowsReturned).toBeLessThanOrEqual(1104); // 551 resolve + 551 privacy, never 1653+ with extra projects/decideReads
      expect(ownerMeasured.bytes).toBeLessThan(200 * 1024);

      const memberList = await queuesSvc.list(companyId, memberActor);
      expect(memberList[0]?.itemCount).toBe(551); // private issue excluded, approval included

      const agentList = await queuesSvc.list(companyId, agentActor);
      expect(agentList[0]?.itemCount).toBe(550); // private issue + board-only approval excluded
    } finally {
      if (previousPrivacyMode === undefined) delete process.env.PAPERCLIP_ISSUE_PRIVACY_MODE;
      else process.env.PAPERCLIP_ISSUE_PRIVACY_MODE = previousPrivacyMode;
    }

    // materializeSeedSources deduplicates repeated inputs and handles >500 issueIds cleanly
    await db.insert(issueWorkProducts).values({
      companyId,
      issueId: publicIssueIds[0]!,
      type: "pull_request",
      provider: "github",
      title: "PR 1",
      status: "open",
    });
    const seedId = randomUUID();
    await db.insert(issueThreadInteractions).values({
      id: seedId,
      companyId,
      issueId: publicIssueIds[0]!,
      kind: "ask_user_questions",
      status: "pending",
      payload: { version: 1, questions: [] } as never,
    });
    const dupSources = Array.from({ length: 600 }, (_, idx) => ({
      sourceKind: "issue_thread_interaction" as const,
      sourceId: seedId,
      issueId: publicIssueIds[idx % publicIssueIds.length]!,
      isPlanTarget: true,
      interactionKind: "ask_user_questions",
    }));
    await queuesSvc.materializeSeedSources(companyId, dupSources);
    const prQueue = await db.select().from(decisionQueues).where(eq(decisionQueues.companyId, companyId));
    expect(prQueue.map((q) => q.key).sort()).toEqual(["large-triage", "plans", "prs", "questions"]);
  });
});
