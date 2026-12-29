import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog,
  agentApiKeys,
  agents,
  authUsers,
  companies,
  companyMemberships,
  createDb,
  decisions,
  decisionTargetIssues,
  heartbeatRuns,
  issueComments,
  issueExecutionDecisions,
  issueRecoveryActions,
  issues,
  issueThreadInteractions,
  approvals,
  issueApprovals,
} from "@paperclipai/db";
import { ATTENTION_SOURCE_KINDS, type AgentApiKeyScope, type AttentionSourceKind } from "@paperclipai/shared";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { agentService } from "../services/agents.js";
import { RUNLESS_ISSUE_WRITE_HOURLY_LIMIT, observeRunlessIssueWrite } from "../services/cross-issue-influence-limit.js";
import {
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "./helpers/embedded-postgres.js";

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

const RUNLESS: AgentApiKeyScope = { kind: "standard", runlessIssueWrites: true };

/** Real keys, authentication, routes and database: the opt-in lives in the stored key. */
describeEmbeddedPostgres("issue writes without a heartbeat run", () => {
  let db!: ReturnType<typeof createDb>;
  let tempDb: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let app!: express.Express;
  let sequence = 0;

  beforeAll(async () => {
    tempDb = await startEmbeddedPostgresTestDatabase("paperclip-runless-writes-");
    db = createDb(tempDb.connectionString);
    app = express();
    app.use(express.json());
    app.use(actorMiddleware(db, { deploymentMode: "authenticated" }));
    app.use("/api", issueRoutes(db, {} as any, {}));
    app.use(errorHandler);
  }, 30_000);

  afterAll(async () => {
    await db.$client.end();
    await tempDb?.cleanup();
  });

  async function seed(scope?: AgentApiKeyScope) {
    const companyId = randomUUID();
    const agentId = randomUUID();
    const issueId = randomUUID();
    const userId = `operator-${companyId}`;
    const prefix = `RW${++sequence}`;
    await db.insert(companies).values({ id: companyId, name: prefix, issuePrefix: prefix, requireBoardApprovalForNewAgents: false });
    await db.insert(agents).values({
      id: agentId, companyId, name: "Integration", role: "general", status: "paused",
      adapterType: "process", adapterConfig: {}, runtimeConfig: {}, permissions: {},
    });
    const workerId = randomUUID();
    await db.insert(agents).values({
      id: workerId, companyId, name: "Worker", role: "general", status: "idle",
      adapterType: "process", adapterConfig: {}, runtimeConfig: {}, permissions: {},
    });
    await db.insert(authUsers).values({
      id: userId, name: "Operator", email: `${userId}@example.com`, emailVerified: true, createdAt: new Date(), updatedAt: new Date(),
    });
    await db.insert(companyMemberships).values({
      companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "operator",
    });
    await db.insert(issues).values({
      id: issueId, companyId, identifier: `${prefix}-1`, title: "Target", status: "todo", priority: "medium",
    });
    const key = await agentService(db).createApiKey(agentId, "integration", scope, { responsibleUserId: userId });
    return { companyId, agentId, workerId, issueId, userId, key };
  }

  const comment = (issueId: string, token: string) =>
    request(app).post(`/api/issues/${issueId}/comments`).set("authorization", `Bearer ${token}`).send({ body: "From outside" });
  const update = (issueId: string, token: string) =>
    request(app).patch(`/api/issues/${issueId}`).set("authorization", `Bearer ${token}`).send({ priority: "high" });
  const attempts = (companyId: string, action = "issue.cross_issue_influence_observed") =>
    db.select().from(activityLog).where(and(eq(activityLog.companyId, companyId), eq(activityLog.action, action)));

  it("still refuses an ordinary key", async () => {
    const { companyId, issueId, key } = await seed();
    for (const response of [await comment(issueId, key.token), await update(issueId, key.token)]) {
      expect(response.status).toBe(403);
      expect(response.body.details.code).toBe("cross_issue_influence_run_context_required");
    }
    expect(await db.select().from(issueComments).where(eq(issueComments.issueId, issueId))).toHaveLength(0);
    expect(await attempts(companyId)).toHaveLength(0);
  });

  it("lets an opted-in key comment and update, recorded under its agent, key and user", async () => {
    const { companyId, agentId, issueId, userId, key } = await seed(RUNLESS);
    expect((await comment(issueId, key.token)).status).toBe(201);
    expect((await update(issueId, key.token)).status).toBe(200);

    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    expect(issue.priority).toBe("high");
    const [row] = await db.select().from(issueComments).where(eq(issueComments.issueId, issueId));
    expect(row.authorAgentId).toBe(agentId);
    const rows = await attempts(companyId);
    expect(rows.map((entry) => entry.details?.kind).sort()).toEqual(["comment", "update"]);
    for (const entry of rows) {
      expect(entry).toMatchObject({ actorType: "agent", agentId, responsibleUserId: userId, runId: null, entityId: issueId });
      expect(entry.details).toMatchObject({ agentApiKeyId: key.id, capWindow: "hour" });
    }
    for (const action of ["issue.comment_added", "issue.updated"]) {
      const [entry] = await attempts(companyId, action);
      expect(entry, action).toMatchObject({ actorType: "agent", actorId: agentId, agentId, runId: null, entityId: issueId });
    }
  });

  it("refuses attachments before a resume comment reopens the issue", async () => {
    const { companyId, agentId, issueId, key } = await seed(RUNLESS);
    await db.update(issues).set({ status: "done", assigneeAgentId: agentId }).where(eq(issues.id, issueId));
    const response = await request(app)
      .post(`/api/issues/${issueId}/comments`)
      .set("authorization", `Bearer ${key.token}`)
      .send({ body: "Continue", resume: true, attachmentIds: [randomUUID()] });
    expect(response.status, JSON.stringify(response.body)).toBe(403);
    expect(response.body.details.fields).toContain("attachmentIds");
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    expect(issue.status).toBe("done");
    expect(await attempts(companyId)).toHaveLength(0);
  });

  it("stops at the hourly cap and frees the budget an hour later", async () => {
    const { companyId, agentId, issueId, userId, key } = await seed(RUNLESS);
    const spend = (createdAt: Date) => db.insert(activityLog).values(
      Array.from({ length: RUNLESS_ISSUE_WRITE_HOURLY_LIMIT }, () => ({
        companyId, actorType: "agent" as const, actorId: agentId, agentId, responsibleUserId: userId,
        action: "issue.cross_issue_influence_observed", entityType: "issue", entityId: issueId,
        details: { agentApiKeyId: key.id }, createdAt,
      })),
    );
    await spend(new Date(Date.now() - 61 * 60 * 1000));
    expect((await comment(issueId, key.token)).status).toBe(201);

    await spend(new Date());
    const capped = await comment(issueId, key.token);
    expect(capped.status).toBe(429);
    expect(capped.body.details).toMatchObject({
      code: "cross_issue_influence_cap_exceeded", cap: RUNLESS_ISSUE_WRITE_HOURLY_LIMIT,
    });
    expect(await db.select().from(issueComments).where(eq(issueComments.issueId, issueId))).toHaveLength(1);
    expect(await attempts(companyId, "issue.cross_issue_influence_cap_rejected")).toHaveLength(1);
  });

  it("does not let concurrent attempts pass the cap", async () => {
    const { companyId, agentId, issueId, key } = await seed(RUNLESS);
    const decisions = await Promise.all(
      Array.from({ length: RUNLESS_ISSUE_WRITE_HOURLY_LIMIT + 5 }, () => observeRunlessIssueWrite(db, {
        companyId, agentId, agentApiKeyId: key.id, targetIssueId: issueId, kind: "comment",
      })),
    );
    expect(decisions.filter((decision) => decision.allowed)).toHaveLength(RUNLESS_ISSUE_WRITE_HOURLY_LIMIT);
  });

  it("refuses a key revoked after authentication", async () => {
    const { companyId, agentId, issueId, key } = await seed(RUNLESS);
    await db.update(agentApiKeys).set({ revokedAt: new Date() }).where(eq(agentApiKeys.id, key.id));
    await expect(observeRunlessIssueWrite(db, {
      companyId, agentId, agentApiKeyId: key.id, targetIssueId: issueId, kind: "comment",
    })).rejects.toMatchObject({ status: 403 });
  });

  it("still needs a run to answer an issue-thread interaction", async () => {
    const { companyId, issueId, key } = await seed(RUNLESS);
    const [interaction] = await db.insert(issueThreadInteractions).values({
      companyId, issueId, kind: "request_confirmation", status: "pending", continuationPolicy: "none",
      requestedResolverPolicy: "anyone", effectiveResolverPolicy: "anyone",
      payload: { version: 1, prompt: "Proceed?" } as never,
    }).returning({ id: issueThreadInteractions.id });
    const response = await request(app)
      .post(`/api/issues/${issueId}/interactions/${interaction.id}/reject`)
      .set("authorization", `Bearer ${key.token}`).send({ reason: "Not now" });
    expect(response.status).toBe(422);
    expect(response.body.details.code).toBe("interaction_run_attribution_required");
    const [row] = await db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.id, interaction.id));
    expect(row.status).toBe("pending");
  });

  const patch = (issueId: string, token: string, body: object) =>
    request(app).patch(`/api/issues/${issueId}`).set("authorization", `Bearer ${token}`).send(body);

  it("refuses attachments before a reassignment stops the live run", async () => {
    const { companyId, agentId, issueId, userId, key } = await seed(RUNLESS);
    const [run] = await db.insert(heartbeatRuns).values({
      companyId, agentId, status: "running", invocationSource: "on_demand", contextSnapshot: { issueId },
    }).returning({ id: heartbeatRuns.id });
    await db.update(issues).set({ assigneeAgentId: agentId, executionRunId: run.id }).where(eq(issues.id, issueId));
    const response = await patch(issueId, key.token, {
      comment: "Over to you", attachmentIds: [randomUUID()], assigneeAgentId: null, assigneeUserId: userId,
    });
    expect(response.status, JSON.stringify(response.body)).toBe(403);
    expect(response.body.details.fields).toContain("attachmentIds");
    const [row] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id));
    expect(row.status).toBe("running");
    expect(await attempts(companyId)).toHaveLength(0);
  });

  const WORKFLOW_CHANGES = (workerId: string) => [
    { status: "done" }, { status: "cancelled" }, { status: "todo" }, { assigneeAgentId: workerId, assigneeUserId: null }, { blockedByIssueIds: [] },
  ];
  async function expectWorkflowLocked(issueId: string, workerId: string, token: string) {
    const [before] = await db.select().from(issues).where(eq(issues.id, issueId));
    for (const body of WORKFLOW_CHANGES(workerId)) {
      const response = await patch(issueId, token, body);
      expect(response.status, JSON.stringify([body, response.body])).toBe(409);
      // An older rule refuses to reopen a closed, unassigned issue before this one is reached.
      if (response.body.error !== "Issue follow-up requires an assigned agent") {
        expect(response.body.details?.code, JSON.stringify([body, response.body])).toBe("runless_workflow_change_not_allowed");
      }
    }
    expect((await patch(issueId, token, { title: "Still editable" })).status).toBe(200);
    const [after] = await db.select().from(issues).where(eq(issues.id, issueId));
    expect(after).toMatchObject({
      title: "Still editable", status: before.status, assigneeAgentId: before.assigneeAgentId,
      assigneeUserId: before.assigneeUserId, executionState: before.executionState,
    });
  }

  it.each([
    ["request_confirmation", "todo"], ["request_confirmation", "done"], ["connection_intent", "todo"],
  ])("leaves a pending %s on a %s issue alone", async (kind, status) => {
    const { companyId, workerId, issueId, key } = await seed(RUNLESS);
    await db.update(issues).set({ status }).where(eq(issues.id, issueId));
    const [interaction] = await db.insert(issueThreadInteractions).values({
      companyId, issueId, kind, status: "pending", continuationPolicy: "none",
      requestedResolverPolicy: "human_only", effectiveResolverPolicy: "human_only",
      payload: { version: 1, prompt: "Proceed?" } as never,
    }).returning({ id: issueThreadInteractions.id });
    await expectWorkflowLocked(issueId, workerId, key.token);
    const [row] = await db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.id, interaction.id));
    expect(row.status).toBe("pending");
  });

  /** How to open each request that Attention shows a person for an issue. Null: the source does not belong to an issue. */
  type Seeded = Awaited<ReturnType<typeof seed>>;
  const OPEN_REQUEST: Record<AttentionSourceKind, ((seeded: Seeded) => Promise<unknown>) | null> = {
    issue_thread_interaction: ({ companyId, issueId }) => db.insert(issueThreadInteractions).values({
      companyId, issueId, kind: "ask_user_questions", status: "pending", continuationPolicy: "none",
      requestedResolverPolicy: "human_only", effectiveResolverPolicy: "human_only", payload: { version: 1, questions: [] } as never,
    }),
    approval: async ({ companyId, issueId }) => {
      const [approval] = await db.insert(approvals).values({ companyId, type: "request_board_approval", payload: {} }).returning();
      await db.insert(issueApprovals).values({ companyId, issueId, approvalId: approval.id });
    },
    decision: async ({ companyId, agentId, issueId }) => {
      const runId = randomUUID();
      await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "succeeded" });
      const [decision] = await db.insert(decisions).values({
        companyId, originAgentId: agentId, originIssueId: issueId, originRunId: runId, title: "Choose", body: "Which?",
        options: [], expiresAt: new Date(Date.now() + 86_400_000), signedSpec: "test", targetSnapshots: {},
      }).returning();
      await db.insert(decisionTargetIssues).values({ companyId, decisionId: decision.id, issueId });
    },
    recovery_action: async ({ companyId, agentId, issueId }) => {
      // Its own issue: an older rule already keeps an agent off the recovery of another owner.
      await db.update(issues).set({ status: "blocked", assigneeAgentId: agentId }).where(eq(issues.id, issueId));
      await db.insert(issueRecoveryActions).values({
        companyId, sourceIssueId: issueId, kind: "test", ownerType: "board", cause: "test", fingerprint: issueId, nextAction: "Look",
      });
    },
    blocker_attention: ({ issueId }) => db.update(issues)
      .set({ status: "blocked", unblockDescriptor: { owner: "board", action: "Buy a licence" } }).where(eq(issues.id, issueId)),
    review: ({ issueId }) => db.update(issues).set({ status: "in_review" }).where(eq(issues.id, issueId)),
    join_request: null, productivity_review: null, failed_run: null, budget_alert: null, agent_error_alert: null,
  };

  // Fails for a new source, so that someone decides whether issueAwaitsPerson must know it.
  it("knows every attention source", () => {
    expect(Object.keys(OPEN_REQUEST).sort()).toEqual([...ATTENTION_SOURCE_KINDS].sort());
  });

  it.each(ATTENTION_SOURCE_KINDS.filter((kind) => OPEN_REQUEST[kind]))("leaves an issue with an open %s alone", async (kind) => {
    const seeded = await seed(RUNLESS);
    await OPEN_REQUEST[kind]!(seeded);
    await expectWorkflowLocked(seeded.issueId, seeded.workerId, seeded.key.token);
  });

  it.each([
    { status: "in_review" }, { status: "todo", reviewPolicy: "human_only" as const },
  ])("leaves the status and assignee of a reviewed issue alone: %o", async (fields) => {
    const { workerId, issueId, key } = await seed(RUNLESS);
    await db.update(issues).set(fields).where(eq(issues.id, issueId));
    await expectWorkflowLocked(issueId, workerId, key.token);
  });

  it("can assign and close an issue that nobody has to decide on", async () => {
    const { workerId, issueId, key } = await seed(RUNLESS);
    for (const body of [{ assigneeAgentId: workerId }, { status: "done", comment: "Finished outside" }]) {
      const response = await patch(issueId, key.token, body);
      expect(response.status, JSON.stringify(response.body)).toBe(200);
    }
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    expect(issue).toMatchObject({ assigneeAgentId: workerId, status: "done" });
  });

  it("refuses every other field", async () => {
    const { companyId, issueId, key } = await seed(RUNLESS);
    for (const body of [
      { executionPolicy: null }, { reviewPolicy: "anyone" }, { reviewRequest: null }, { hiddenAt: new Date().toISOString() },
      { visibility: "private" }, { parentId: null }, { projectId: null }, 
    ]) {
      const response = await patch(issueId, key.token, body);
      expect(response.status, JSON.stringify([body, response.body])).toBe(403);
      expect(response.body.details.code).toBe("runless_write_field_not_allowed");
    }
    expect(await attempts(companyId)).toHaveLength(0);
  });

  async function startReview(issueId: string, participant: { type: "agent"; agentId: string } | { type: "user"; userId: string }) {
    const stageId = randomUUID();
    await db.update(issues).set({
      status: "in_review",
      assigneeAgentId: participant.type === "agent" ? participant.agentId : null,
      assigneeUserId: participant.type === "user" ? participant.userId : null,
      executionPolicy: {
        mode: "normal", commentRequired: true,
        stages: [{ id: stageId, type: "review", approvalsNeeded: 1, participants: [{ id: randomUUID(), ...participant }] }],
      } as never,
      executionState: {
        status: "pending", currentStageId: stageId, currentStageIndex: 0, currentStageType: "review",
        currentParticipant: participant, returnAssignee: participant, completedStageIds: [],
        lastDecisionId: null, lastDecisionOutcome: null,
      } as never,
    }).where(eq(issues.id, issueId));
  }

  it("does not record a review decision, as participant or for a person", async () => {
    const own = await seed(RUNLESS);
    await startReview(own.issueId, { type: "agent", agentId: own.agentId });
    const response = await request(app).post(`/api/issues/${own.issueId}/comments`)
      .set("authorization", `Bearer ${own.key.token}`).send({ body: "## Review: APPROVED" });
    expect(response.status, JSON.stringify(response.body)).toBe(403);
    expect(response.body.details.code).toBe("review_decision_run_required");
    expect(await db.select().from(issueComments).where(eq(issueComments.issueId, own.issueId))).toHaveLength(0);
    await expectWorkflowLocked(own.issueId, own.workerId, own.key.token);

    const persons = await seed(RUNLESS);
    await startReview(persons.issueId, { type: "user", userId: persons.userId });
    await expectWorkflowLocked(persons.issueId, persons.workerId, persons.key.token);
    // A stage that has not started yet must not be skipped either.
    await db.update(issues).set({ status: "todo", executionState: null }).where(eq(issues.id, persons.issueId));
    await expectWorkflowLocked(persons.issueId, persons.workerId, persons.key.token);
    expect(await db.select().from(issueExecutionDecisions)).toHaveLength(0);
  });
});
