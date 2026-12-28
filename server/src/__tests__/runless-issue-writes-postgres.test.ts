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
  issueComments,
  issues,
  issueThreadInteractions,
} from "@paperclipai/db";
import type { AgentApiKeyScope } from "@paperclipai/shared";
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
    return { companyId, agentId, issueId, userId, key };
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
    expect(response.status, JSON.stringify(response.body)).toBe(422);
    expect(response.body.error).toContain("attachments require");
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
});
