import { pullRequestSeedProductCondition } from "./decision-queue-seed-rules.js";
import { notifyApprovalQueueWork } from "./approval-work-notifications.js";
import { and, asc, desc, eq, gt, inArray, isNull, sql } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import {
  agents,
  approvals,
  budgetIncidents,
  decisionQueueItems,
  decisionQueues,
  decisions,
  decisionTriage,
  decisionTriageEvents,
  heartbeatRuns,
  issueApprovals,
  issueRecoveryActions,
  issueThreadInteractions,
  issueWorkProducts,
  issues,
  joinRequests,
} from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import type {
  AttentionItem,
  AttentionSourceKind,
  DecisionQueue,
  DecisionQueueItem,
  DecisionQueueSeedRule,
  DecisionTriage,
} from "@paperclipai/shared";
import { notFound, unprocessable } from "../errors.js";
import { logActivity } from "./activity-log.js";
import {
  authorizationService,
  issueReadSqlCondition,
  type AuthorizationActor,
  type AuthorizationResource,
} from "./authorization.js";

const QUERY_CHUNK_SIZE = 500;

function chunkItems<T>(values: readonly T[], size = QUERY_CHUNK_SIZE): T[][] {
  const out: T[][] = [];
  for (let offset = 0; offset < values.length; offset += size) {
    out.push(values.slice(offset, offset + size));
  }
  return out;
}

export type DecisionMutationActor = {
  actorType: "agent" | "user" | "system";
  actorId: string;
  agentId: string | null;
  userId: string | null;
  runId: string | null;
  agentApiKeyId: string | null;
  responsibleUserId: string | null;
};

export type DecisionQueueSeedSource = {
  sourceKind: AttentionSourceKind;
  sourceId: string;
  issueId: string | null;
  isPlanTarget?: boolean;
  interactionKind?: string;
};

type SeedDefinition = {
  key: string;
  title: string;
  description: string;
  rules: DecisionQueueSeedRule[];
};

export const DECISION_QUEUE_SEEDS: readonly SeedDefinition[] = [
  {
    key: "prs",
    title: "PRs",
    description: "Pull-request and merge decisions detected from issue work products.",
    rules: [{
      key: "issue-pull-request-work-product",
      signal: "issue_has_pull_request_work_product",
      description: "Attention items whose issue has a pull_request work product.",
    }],
  },
  {
    key: "plans",
    title: "Plans",
    description: "Plan revisions waiting for confirmation.",
    rules: [{
      key: "plan-document-confirmation",
      signal: "plan_document_confirmation",
      description: "Pending request_confirmation interactions bound to the issue's plan document.",
    }],
  },
  {
    key: "questions",
    title: "Questions",
    description: "Structured questions waiting for a board response.",
    rules: [{
      key: "ask-user-questions",
      signal: "ask_user_questions",
      description: "Pending ask_user_questions interactions.",
    }],
  },
] as const;

const SYSTEM_ACTOR: DecisionMutationActor = {
  actorType: "system",
  actorId: "decision_queue_seed",
  agentId: null,
  userId: null,
  runId: null,
  agentApiKeyId: null,
  responsibleUserId: null,
};

function creatorColumns(actor: DecisionMutationActor) {
  return {
    createdByType: actor.actorType,
    createdByAgentId: actor.agentId,
    createdByUserId: actor.userId,
    createdByRunId: actor.runId,
    createdByAgentApiKeyId: actor.agentApiKeyId,
  };
}

function addedByColumns(actor: DecisionMutationActor) {
  return {
    addedByType: actor.actorType,
    addedByAgentId: actor.agentId,
    addedByUserId: actor.userId,
    addedByRunId: actor.runId,
    addedByAgentApiKeyId: actor.agentApiKeyId,
  };
}

function eventActorColumns(actor: DecisionMutationActor) {
  return {
    actorType: actor.actorType,
    actorAgentId: actor.agentId,
    actorUserId: actor.userId,
    actorRunId: actor.runId,
    agentApiKeyId: actor.agentApiKeyId,
    responsibleUserId: actor.responsibleUserId,
  };
}

function toQueue(row: typeof decisionQueues.$inferSelect, itemCount: number): DecisionQueue {
  return {
    id: row.id,
    companyId: row.companyId,
    key: row.key,
    title: row.title,
    description: row.description ?? null,
    createdByType: row.createdByType as DecisionQueue["createdByType"],
    createdByAgentId: row.createdByAgentId ?? null,
    createdByUserId: row.createdByUserId ?? null,
    createdByRunId: row.createdByRunId ?? null,
    retentionDays: row.retentionDays ?? null,
    seedRules: row.seedRules ?? [],
    seedRulesEnabled: row.seedRulesEnabled,
    itemCount,
    createdAt: row.createdAt,
    updatedAt: row.updatedAt,
  };
}

function toQueueItem(row: typeof decisionQueueItems.$inferSelect): DecisionQueueItem {
  return {
    id: row.id,
    companyId: row.companyId,
    queueId: row.queueId,
    sourceKind: row.sourceKind as AttentionSourceKind,
    sourceId: row.sourceId,
    addedByType: row.addedByType as DecisionQueueItem["addedByType"],
    addedByAgentId: row.addedByAgentId ?? null,
    addedByUserId: row.addedByUserId ?? null,
    addedByRunId: row.addedByRunId ?? null,
    responsibleUserId: row.responsibleUserId ?? null,
    createdAt: row.createdAt,
  };
}

function toTriage(row: typeof decisionTriage.$inferSelect): DecisionTriage {
  return {
    id: row.id,
    companyId: row.companyId,
    sourceKind: row.sourceKind as AttentionSourceKind,
    sourceId: row.sourceId,
    decideBy: row.decideBy === "date" ? row.decideByDate : row.decideBy,
    snoozedUntil: row.snoozedUntil ?? null,
    setByType: row.setByType as DecisionTriage["setByType"],
    setByAgentId: row.setByAgentId ?? null,
    setByUserId: row.setByUserId ?? null,
    setByRunId: row.setByRunId ?? null,
    responsibleUserId: row.responsibleUserId ?? null,
    version: row.version,
    createdAt: row.createdAt,
    updatedAt: row.updatedAt,
  };
}

async function loadIssueResource(db: Db, companyId: string, issueId: string): Promise<AuthorizationResource | null> {
  return db
    .select({
      issueId: issues.id,
      companyId: issues.companyId,
      projectId: issues.projectId,
      parentIssueId: issues.parentId,
      assigneeAgentId: issues.assigneeAgentId,
      assigneeUserId: issues.assigneeUserId,
      originKind: issues.originKind,
      originId: issues.originId,
      status: issues.status,
    })
    .from(issues)
    .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId), isNull(issues.hiddenAt)))
    .then((rows) => rows[0] ? ({ type: "issue", ...rows[0] } as const) : null);
}

async function sourceIssueId(
  db: Db,
  companyId: string,
  sourceKind: AttentionSourceKind,
  sourceId: string,
): Promise<{ exists: boolean; issueId: string | null; ownerAgentId?: string | null; agentId?: string | null }> {
  switch (sourceKind) {
    case "approval": {
      const row = await db.select({ id: approvals.id, issueId: issueApprovals.issueId })
        .from(approvals)
        .leftJoin(issueApprovals, and(
          eq(issueApprovals.companyId, companyId),
          eq(issueApprovals.approvalId, approvals.id),
        ))
        .where(and(eq(approvals.companyId, companyId), eq(approvals.id, sourceId)))
        .then((rows) => rows[0] ?? null);
      return { exists: Boolean(row), issueId: row?.issueId ?? null };
    }
    case "decision": {
      const row = await db.select({ issueId: decisions.originIssueId })
        .from(decisions)
        .where(and(eq(decisions.companyId, companyId), eq(decisions.id, sourceId)))
        .then((rows) => rows[0] ?? null);
      return { exists: Boolean(row), issueId: row?.issueId ?? null };
    }
    case "issue_thread_interaction": {
      const row = await db.select({ issueId: issueThreadInteractions.issueId })
        .from(issueThreadInteractions)
        .where(and(eq(issueThreadInteractions.companyId, companyId), eq(issueThreadInteractions.id, sourceId)))
        .then((rows) => rows[0] ?? null);
      return { exists: Boolean(row), issueId: row?.issueId ?? null };
    }
    case "recovery_action": {
      const row = await db.select({ issueId: issueRecoveryActions.sourceIssueId })
        .from(issueRecoveryActions)
        .where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.id, sourceId)))
        .then((rows) => rows[0] ?? null);
      return { exists: Boolean(row), issueId: row?.issueId ?? null };
    }
    // Keep historical decision queue entries accessible after feature retirement.
    case "productivity_review":
    case "blocker_attention":
    case "review": {
      const row = await db.select({ id: issues.id })
        .from(issues)
        .where(and(eq(issues.companyId, companyId), eq(issues.id, sourceId), isNull(issues.hiddenAt)))
        .then((rows) => rows[0] ?? null);
      return { exists: Boolean(row), issueId: row?.id ?? null };
    }
    case "failed_run": {
      const row = await db.select({
        agentId: heartbeatRuns.agentId,
        issueId: sql<string | null>`coalesce(nullif(${heartbeatRuns.contextSnapshot}->>'issueId', ''), nullif(${heartbeatRuns.contextSnapshot}->>'taskId', ''))`,
      })
        .from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, sourceId)))
        .then((rows) => rows[0] ?? null);
      return { exists: Boolean(row), issueId: row?.issueId ?? null, ownerAgentId: row?.agentId ?? null };
    }
    case "agent_error_alert": {
      const row = await db.select({ id: agents.id })
        .from(agents)
        .where(and(eq(agents.companyId, companyId), eq(agents.id, sourceId)))
        .then((rows) => rows[0] ?? null);
      return { exists: Boolean(row), issueId: null, agentId: row?.id ?? null };
    }
    case "join_request": {
      const row = await db.select({ id: joinRequests.id })
        .from(joinRequests)
        .where(and(eq(joinRequests.companyId, companyId), eq(joinRequests.id, sourceId)))
        .then((rows) => rows[0] ?? null);
      return { exists: Boolean(row), issueId: null };
    }
    case "budget_alert": {
      const row = await db.select({ id: budgetIncidents.id })
        .from(budgetIncidents)
        .where(and(eq(budgetIncidents.companyId, companyId), eq(budgetIncidents.id, sourceId)))
        .then((rows) => rows[0] ?? null);
      return { exists: Boolean(row), issueId: null };
    }
  }
}

export async function canReadDecisionSource(
  db: Db,
  actor: AuthorizationActor,
  companyId: string,
  sourceKind: AttentionSourceKind,
  sourceId: string,
) {
  const source = await sourceIssueId(db, companyId, sourceKind, sourceId);
  if (!source.exists) return false;
  const authz = authorizationService(db);
  if (source.issueId) {
    const resource = await loadIssueResource(db, companyId, source.issueId);
    if (!resource) return false;
    return (await authz.decide({ actor, action: "issue:read", resource })).allowed;
  }

  if (sourceKind === "agent_error_alert" && source.agentId) {
    return (await authz.decide({
      actor,
      action: "agent:read",
      resource: { type: "agent", companyId, agentId: source.agentId },
    })).allowed;
  }
  if (sourceKind === "failed_run" && actor.type === "agent") {
    return source.ownerAgentId === actor.agentId;
  }

  // Join requests, unlinked approvals, and budget incidents are board-only
  // governance data. Same-company existence is deliberately not authority.
  if (actor.type !== "board") return false;
  return (await authz.decide({
    actor,
    action: "company_scope:read",
    resource: { type: "company", companyId },
  })).allowed;
}

async function requireSourceRead(
  db: Db,
  actor: AuthorizationActor,
  companyId: string,
  sourceKind: AttentionSourceKind,
  sourceId: string,
) {
  if (!(await canReadDecisionSource(db, actor, companyId, sourceKind, sourceId))) {
    throw notFound("Attention source not found");
  }
}

async function recordActivity(
  db: Db,
  actor: DecisionMutationActor,
  input: { companyId: string; action: string; entityType: string; entityId: string; details?: Record<string, unknown> },
) {
  await logActivity(db, {
    companyId: input.companyId,
    actorType: actor.actorType,
    actorId: actor.actorId,
    agentId: actor.agentId,
    runId: actor.runId,
    agentApiKeyId: actor.agentApiKeyId,
    responsibleUserIdOverride: actor.responsibleUserId,
    action: input.action,
    entityType: input.entityType,
    entityId: input.entityId,
    details: input.details ?? null,
  });
}

function itemIssueId(item: AttentionItem) {
  if (item.subject.kind === "issue") return item.subject.id;
  const related = item.relatedIssue?.kind === "issue" ? item.relatedIssue.id : null;
  if (related) return related;
  const metadataIssueId = item.subject.metadata?.issueId ?? item.subject.metadata?.originIssueId;
  return typeof metadataIssueId === "string" ? metadataIssueId : null;
}

export function decisionQueueService(db: Db) {
  async function getQueue(companyId: string, key: string) {
    return db.select().from(decisionQueues)
      .where(and(eq(decisionQueues.companyId, companyId), eq(decisionQueues.key, key)))
      .then((rows) => rows[0] ?? null);
  }

  async function lockQueue(database: Db, companyId: string, id: string) {
    const [queue] = await database.select({ id: decisionQueues.id }).from(decisionQueues)
      .where(and(eq(decisionQueues.companyId, companyId), eq(decisionQueues.id, id))).for("update");
    if (!queue) throw notFound("Decision queue not found");
  }

async function resolveSourcesBatch(
  db: Db,
  companyId: string,
  entries: ReadonlyArray<{ sourceKind: AttentionSourceKind; sourceId: string }>,
): Promise<Map<string, { exists: boolean; issueId: string | null; ownerAgentId?: string | null; agentId?: string | null }>> {
  const result = new Map<string, { exists: boolean; issueId: string | null; ownerAgentId?: string | null; agentId?: string | null }>();
  if (entries.length === 0) return result;
  const idsByKind = new Map<AttentionSourceKind, Set<string>>();
  for (const entry of entries) {
    let set = idsByKind.get(entry.sourceKind);
    if (!set) {
      set = new Set();
      idsByKind.set(entry.sourceKind, set);
    }
    set.add(entry.sourceId);
  }
  const keyOf = (kind: AttentionSourceKind, id: string) => `${kind}:${id}`;
  const tasks: Promise<void>[] = [];

  const approvalIds = [...(idsByKind.get("approval") ?? [])];
  if (approvalIds.length > 0) {
    tasks.push((async () => {
      for (const batch of chunkItems(approvalIds)) {
        const rows = await db.select({ id: approvals.id, issueId: issueApprovals.issueId })
          .from(approvals)
          .leftJoin(issueApprovals, and(
            eq(issueApprovals.companyId, companyId),
            eq(issueApprovals.approvalId, approvals.id),
          ))
          .where(and(eq(approvals.companyId, companyId), inArray(approvals.id, batch)));
        for (const row of rows) {
          const key = keyOf("approval", row.id);
          if (!result.has(key)) result.set(key, { exists: true, issueId: row.issueId ?? null });
        }
      }
    })());
  }

  const decisionIds = [...(idsByKind.get("decision") ?? [])];
  if (decisionIds.length > 0) {
    tasks.push((async () => {
      for (const batch of chunkItems(decisionIds)) {
        const rows = await db.select({ id: decisions.id, issueId: decisions.originIssueId })
          .from(decisions)
          .where(and(eq(decisions.companyId, companyId), inArray(decisions.id, batch)));
        for (const row of rows) result.set(keyOf("decision", row.id), { exists: true, issueId: row.issueId ?? null });
      }
    })());
  }

  const interactionIds = [...(idsByKind.get("issue_thread_interaction") ?? [])];
  if (interactionIds.length > 0) {
    tasks.push((async () => {
      for (const batch of chunkItems(interactionIds)) {
        const rows = await db.select({ id: issueThreadInteractions.id, issueId: issueThreadInteractions.issueId })
          .from(issueThreadInteractions)
          .where(and(eq(issueThreadInteractions.companyId, companyId), inArray(issueThreadInteractions.id, batch)));
        for (const row of rows) result.set(keyOf("issue_thread_interaction", row.id), { exists: true, issueId: row.issueId ?? null });
      }
    })());
  }

  const recoveryIds = [...(idsByKind.get("recovery_action") ?? [])];
  if (recoveryIds.length > 0) {
    tasks.push((async () => {
      for (const batch of chunkItems(recoveryIds)) {
        const rows = await db.select({ id: issueRecoveryActions.id, issueId: issueRecoveryActions.sourceIssueId })
          .from(issueRecoveryActions)
          .where(and(eq(issueRecoveryActions.companyId, companyId), inArray(issueRecoveryActions.id, batch)));
        for (const row of rows) result.set(keyOf("recovery_action", row.id), { exists: true, issueId: row.issueId ?? null });
      }
    })());
  }

  const issueKinds: AttentionSourceKind[] = ["productivity_review", "blocker_attention", "review"];
  const directIssueIds = [...new Set(issueKinds.flatMap((kind) => [...(idsByKind.get(kind) ?? [])]))];
  if (directIssueIds.length > 0) {
    tasks.push((async () => {
      const found = new Set<string>();
      for (const batch of chunkItems(directIssueIds)) {
        const rows = await db.select({ id: issues.id })
          .from(issues)
          .where(and(eq(issues.companyId, companyId), inArray(issues.id, batch), isNull(issues.hiddenAt)));
        for (const row of rows) found.add(row.id);
      }
      for (const kind of issueKinds) {
        for (const id of idsByKind.get(kind) ?? []) {
          if (found.has(id)) result.set(keyOf(kind, id), { exists: true, issueId: id });
        }
      }
    })());
  }

  const failedRunIds = [...(idsByKind.get("failed_run") ?? [])];
  if (failedRunIds.length > 0) {
    tasks.push((async () => {
      for (const batch of chunkItems(failedRunIds)) {
        const rows = await db.select({
          id: heartbeatRuns.id,
          agentId: heartbeatRuns.agentId,
          issueId: sql<string | null>`coalesce(nullif(${heartbeatRuns.contextSnapshot}->>'issueId', ''), nullif(${heartbeatRuns.contextSnapshot}->>'taskId', ''))`,
        })
          .from(heartbeatRuns)
          .where(and(eq(heartbeatRuns.companyId, companyId), inArray(heartbeatRuns.id, batch)));
        for (const row of rows) {
          const validIssueId = row.issueId && isUuidLike(row.issueId) ? row.issueId : null;
          result.set(keyOf("failed_run", row.id), { exists: true, issueId: validIssueId, ownerAgentId: row.agentId ?? null });
        }
      }
    })());
  }

  const agentErrorIds = [...(idsByKind.get("agent_error_alert") ?? [])];
  if (agentErrorIds.length > 0) {
    tasks.push((async () => {
      for (const batch of chunkItems(agentErrorIds)) {
        const rows = await db.select({ id: agents.id })
          .from(agents)
          .where(and(eq(agents.companyId, companyId), inArray(agents.id, batch)));
        for (const row of rows) result.set(keyOf("agent_error_alert", row.id), { exists: true, issueId: null, agentId: row.id });
      }
    })());
  }

  const joinIds = [...(idsByKind.get("join_request") ?? [])];
  if (joinIds.length > 0) {
    tasks.push((async () => {
      for (const batch of chunkItems(joinIds)) {
        const rows = await db.select({ id: joinRequests.id })
          .from(joinRequests)
          .where(and(eq(joinRequests.companyId, companyId), inArray(joinRequests.id, batch)));
        for (const row of rows) result.set(keyOf("join_request", row.id), { exists: true, issueId: null });
      }
    })());
  }

  const budgetIds = [...(idsByKind.get("budget_alert") ?? [])];
  if (budgetIds.length > 0) {
    tasks.push((async () => {
      for (const batch of chunkItems(budgetIds)) {
        const rows = await db.select({ id: budgetIncidents.id })
          .from(budgetIncidents)
          .where(and(eq(budgetIncidents.companyId, companyId), inArray(budgetIncidents.id, batch)));
        for (const row of rows) result.set(keyOf("budget_alert", row.id), { exists: true, issueId: null });
      }
    })());
  }

  await Promise.all(tasks);
  return result;
}

async function readableDecisionSourceKeys(
  db: Db,
  actor: AuthorizationActor,
  companyId: string,
  entries: ReadonlyArray<{ sourceKind: AttentionSourceKind; sourceId: string }>,
): Promise<Set<string>> {
  const readable = new Set<string>();
  if (entries.length === 0) return readable;
  const uniqueMap = new Map<string, { sourceKind: AttentionSourceKind; sourceId: string }>();
  for (const entry of entries) uniqueMap.set(`${entry.sourceKind}:${entry.sourceId}`, entry);
  const unique = [...uniqueMap.values()];

  const resolved = await resolveSourcesBatch(db, companyId, unique);
  const authz = authorizationService(db);

  const issueIds = [...new Set(
    [...resolved.values()].map((entry) => entry.issueId).filter((id): id is string => Boolean(id)),
  )];
  const readableIssueIds = new Set<string>();
  if (issueIds.length > 0) {
    const useBoardSqlFastPath =
      actor.type === "board" &&
      actor.source !== "mcp_oauth" &&
      !actor.authorizingUserId &&
      !(actor.ignoreInstanceAdmin && actor.isInstanceAdmin);
    if (useBoardSqlFastPath) {
      const companyIssueRead = await authz.decide({
        actor,
        action: "issue:read",
        resource: { type: "issue", companyId },
      });
      if (companyIssueRead.allowed) {
        const readCondition = await issueReadSqlCondition(db, actor);
        for (const batch of chunkItems(issueIds)) {
          const rows = await db
            .select({ id: issues.id })
            .from(issues)
            .where(and(
              eq(issues.companyId, companyId),
              inArray(issues.id, batch),
              isNull(issues.hiddenAt),
              readCondition,
            ));
          for (const row of rows) readableIssueIds.add(row.id);
        }
      }
    } else {
      for (const batch of chunkItems(issueIds)) {
        const rows = await db
          .select({
            issueId: issues.id,
            companyId: issues.companyId,
            projectId: issues.projectId,
            parentIssueId: issues.parentId,
            assigneeAgentId: issues.assigneeAgentId,
            assigneeUserId: issues.assigneeUserId,
            originKind: issues.originKind,
            originId: issues.originId,
            status: issues.status,
          })
          .from(issues)
          .where(and(
            eq(issues.companyId, companyId),
            inArray(issues.id, batch),
            isNull(issues.hiddenAt),
          ));
        if (rows.length === 0) continue;
        const chunkResources: Array<Extract<AuthorizationResource, { type: "issue" }>> = rows.map((row) => ({
          type: "issue",
          ...row,
        }));
        const decisionsList = await authz.decideReads(actor, chunkResources);
        for (let index = 0; index < chunkResources.length; index++) {
          const issueId = chunkResources[index]?.issueId;
          if (decisionsList[index]?.allowed && issueId) readableIssueIds.add(issueId);
        }
      }
    }
  }

  const agentAlertIds = [...new Set(
    unique
      .filter((entry) => entry.sourceKind === "agent_error_alert")
      .map((entry) => resolved.get(`${entry.sourceKind}:${entry.sourceId}`)?.agentId)
      .filter((id): id is string => Boolean(id)),
  )];
  const readableAgentIds = new Set<string>();
  for (const batch of chunkItems(agentAlertIds, 20)) {
    await Promise.all(batch.map(async (agentId) => {
      const decision = await authz.decide({
        actor,
        action: "agent:read",
        resource: { type: "agent", companyId, agentId },
      });
      if (decision.allowed) readableAgentIds.add(agentId);
    }));
  }

  let companyScopeAllowed: boolean | null = null;
  const checkCompanyScope = async () => {
    if (companyScopeAllowed !== null) return companyScopeAllowed;
    if (actor.type !== "board") {
      companyScopeAllowed = false;
      return false;
    }
    companyScopeAllowed = (await authz.decide({
      actor,
      action: "company_scope:read",
      resource: { type: "company", companyId },
    })).allowed;
    return companyScopeAllowed;
  };

  for (const entry of unique) {
    const key = `${entry.sourceKind}:${entry.sourceId}`;
    const source = resolved.get(key);
    if (!source?.exists) continue;
    if (source.issueId) {
      if (readableIssueIds.has(source.issueId)) readable.add(key);
      continue;
    }
    if (entry.sourceKind === "agent_error_alert" && source.agentId) {
      if (readableAgentIds.has(source.agentId)) readable.add(key);
      continue;
    }
    if (entry.sourceKind === "failed_run" && actor.type === "agent") {
      if (source.ownerAgentId === actor.agentId) readable.add(key);
      continue;
    }
    if (await checkCompanyScope()) readable.add(key);
  }
  return readable;
}

  async function visibleItems(companyId: string, queueId: string, authActor: AuthorizationActor) {
    const rows = await db.select().from(decisionQueueItems)
      .where(and(eq(decisionQueueItems.companyId, companyId), eq(decisionQueueItems.queueId, queueId)))
      .orderBy(desc(decisionQueueItems.createdAt), desc(decisionQueueItems.id));
    if (rows.length === 0) return [];
    const readable = await readableDecisionSourceKeys(
      db,
      authActor,
      companyId,
      rows.map((row) => ({ sourceKind: row.sourceKind as AttentionSourceKind, sourceId: row.sourceId })),
    );
    return rows
      .filter((row) => readable.has(`${row.sourceKind}:${row.sourceId}`))
      .map(toQueueItem);
  }

  async function materializeSeedSources(companyId: string, items: DecisionQueueSeedSource[]) {
    if (items.length === 0) return;
    const issueIds = [...new Set(items.map(item => item.issueId).filter((id): id is string => Boolean(id)))];
    const prIssueIds = new Set<string>();
    for (const batch of chunkItems(issueIds)) {
      const rows = await db
        .select({ issueId: issueWorkProducts.issueId })
        .from(issueWorkProducts)
        .where(and(
          pullRequestSeedProductCondition(companyId),
          inArray(issueWorkProducts.issueId, batch),
        ));
      for (const row of rows) prIssueIds.add(row.issueId);
    }

    const matches = new Map<string, DecisionQueueSeedSource[]>();
    const seenByQueue = new Map<string, Set<string>>();
    const addMatch = (queueKey: string, item: DecisionQueueSeedSource) => {
      let seen = seenByQueue.get(queueKey);
      if (!seen) {
        seen = new Set<string>();
        seenByQueue.set(queueKey, seen);
      }
      const dedupeKey = `${item.sourceKind}:${item.sourceId}`;
      if (seen.has(dedupeKey)) return;
      seen.add(dedupeKey);
      let list = matches.get(queueKey);
      if (!list) {
        list = [];
        matches.set(queueKey, list);
      }
      list.push(item);
    };
    for (const item of items) {
      if (prIssueIds.has(item.issueId ?? "")) addMatch("prs", item);
      if (item.sourceKind === "issue_thread_interaction" && item.isPlanTarget === true) addMatch("plans", item);
      if (item.sourceKind === "issue_thread_interaction" && item.interactionKind === "ask_user_questions") addMatch("questions", item);
    }

    const activeSeeds = DECISION_QUEUE_SEEDS.filter((seed) => (matches.get(seed.key)?.length ?? 0) > 0);
    if (activeSeeds.length === 0) return;

    // Fast read-only pre-check: avoid opening FOR UPDATE write transactions on
    // read paths (/attention, /attention/summary) when every matching queue and
    // item is already materialized (or seeding is disabled on that queue).
    const existingQueues = await db
      .select({
        id: decisionQueues.id,
        key: decisionQueues.key,
        seedRulesEnabled: decisionQueues.seedRulesEnabled,
      })
      .from(decisionQueues)
      .where(and(
        eq(decisionQueues.companyId, companyId),
        inArray(decisionQueues.key, activeSeeds.map((seed) => seed.key)),
      ));
    const existingQueueByKey = new Map(existingQueues.map((queue) => [queue.key, queue]));
    const enabledExistingQueueIds = existingQueues
      .filter((queue) => queue.seedRulesEnabled)
      .map((queue) => queue.id);
    const existingItemKeys = new Set<string>();
    if (enabledExistingQueueIds.length > 0) {
      const matchedSourceIds = [...new Set(activeSeeds.flatMap((seed) => (matches.get(seed.key) ?? []).map((item) => item.sourceId)))];
      for (let offset = 0; offset < matchedSourceIds.length; offset += 500) {
        const existingRows = await db
          .select({
            queueId: decisionQueueItems.queueId,
            sourceKind: decisionQueueItems.sourceKind,
            sourceId: decisionQueueItems.sourceId,
          })
          .from(decisionQueueItems)
          .where(and(
            eq(decisionQueueItems.companyId, companyId),
            inArray(decisionQueueItems.queueId, enabledExistingQueueIds),
            inArray(decisionQueueItems.sourceId, matchedSourceIds.slice(offset, offset + 500)),
          ));
        for (const row of existingRows) {
          existingItemKeys.add(`${row.queueId}:${row.sourceKind}:${row.sourceId}`);
        }
      }
    }

    for (const seed of activeSeeds) {
      const matchingItems = matches.get(seed.key) ?? [];
      if (matchingItems.length === 0) continue;
      const existingQueue = existingQueueByKey.get(seed.key);
      if (existingQueue && !existingQueue.seedRulesEnabled) continue;
      const missingItems = existingQueue
        ? matchingItems.filter((item) => !existingItemKeys.has(`${existingQueue.id}:${item.sourceKind}:${item.sourceId}`))
        : matchingItems;
      if (existingQueue && missingItems.length === 0) continue;
      await db.transaction(async (tx) => {
        const txDb = tx as unknown as Db;
        const insertedQueue = await txDb.insert(decisionQueues).values({
          companyId,
          key: seed.key,
          title: seed.title,
          description: seed.description,
          createdByType: "system",
          seedRules: seed.rules,
          seedRulesEnabled: true,
        }).onConflictDoNothing({ target: [decisionQueues.companyId, decisionQueues.key] }).returning();
        const queue = insertedQueue[0] ?? await txDb.select().from(decisionQueues)
          .where(and(eq(decisionQueues.companyId, companyId), eq(decisionQueues.key, seed.key)))
          .for("update")
          .then((rows) => rows[0] ?? null);
        if (!queue || !queue.seedRulesEnabled) return;
        if (insertedQueue[0]) {
          await txDb.insert(decisionTriageEvents).values({
            companyId,
            queueId: queue.id,
            action: "queue.seeded",
            ...eventActorColumns(SYSTEM_ACTOR),
            details: { key: seed.key, rules: seed.rules.map((rule) => rule.key) },
          });
          await recordActivity(txDb, SYSTEM_ACTOR, {
            companyId,
            action: "decision_queue.seeded",
            entityType: "decision_queue",
            entityId: queue.id,
            details: { key: seed.key },
          });
        }
        let insertedAnyItem = false;
        for (let offset = 0; offset < missingItems.length; offset += 500) {
          const inserted = await txDb.insert(decisionQueueItems).values(missingItems.slice(offset, offset + 500).map(item => ({
            companyId,
            queueId: queue.id,
            sourceKind: item.sourceKind,
            sourceId: item.sourceId,
            addedByType: "system",
          }))).onConflictDoNothing({
            target: [decisionQueueItems.queueId, decisionQueueItems.sourceKind, decisionQueueItems.sourceId],
          }).returning();
          if (inserted.length === 0) continue;
          insertedAnyItem = true;
          for (const item of inserted) {
            await txDb.insert(decisionTriageEvents).values({
              companyId,
              queueId: queue.id,
              sourceKind: item.sourceKind,
              sourceId: item.sourceId,
              action: "queue_item.seeded",
              ...eventActorColumns(SYSTEM_ACTOR),
              details: { seedKey: seed.key },
            });
            await recordActivity(txDb, SYSTEM_ACTOR, {
              companyId,
              action: "decision_queue_item.seeded",
              entityType: "decision_queue",
              entityId: queue.id,
              details: { sourceKind: item.sourceKind, sourceId: item.sourceId, seedKey: seed.key },
            });
          }
        }
        if (insertedAnyItem) {
          await txDb.update(decisionQueues).set({ updatedAt: new Date() })
            .where(and(eq(decisionQueues.companyId, companyId), eq(decisionQueues.id, queue.id)));
        }
      });
    }
  }

  return {
    create: async (input: {
      companyId: string;
      key: string;
      title: string;
      description?: string | null;
      retentionDays?: number | null;
      authActor: AuthorizationActor;
      actor: DecisionMutationActor;
    }) => {
      const result = await db.transaction(async (tx) => {
        const txDb = tx as unknown as Db;
        if (input.key === "prs") await notifyApprovalQueueWork(txDb, input.companyId);
        const inserted = await txDb.insert(decisionQueues).values({
          companyId: input.companyId,
          key: input.key,
          title: input.title,
          description: input.description ?? null,
          retentionDays: input.retentionDays ?? null,
          ...creatorColumns(input.actor),
        }).onConflictDoNothing({ target: [decisionQueues.companyId, decisionQueues.key] }).returning();
        const row = inserted[0] ?? await txDb.select().from(decisionQueues)
          .where(and(eq(decisionQueues.companyId, input.companyId), eq(decisionQueues.key, input.key)))
          .then((rows) => rows[0] ?? null);
        if (!row) throw new Error("Decision queue create did not return a row");
        if (inserted[0]) {
          await txDb.insert(decisionTriageEvents).values({
            companyId: input.companyId,
            queueId: row.id,
            action: "queue.created",
            ...eventActorColumns(input.actor),
            details: { key: row.key },
          });
          await recordActivity(txDb, input.actor, {
            companyId: input.companyId,
            action: "decision_queue.created",
            entityType: "decision_queue",
            entityId: row.id,
            details: { key: row.key },
          });
        }
        return { row, created: Boolean(inserted[0]) };
      });
      const itemCount = result.created
        ? 0
        : (await visibleItems(input.companyId, result.row.id, input.authActor)).length;
      return { queue: toQueue(result.row, itemCount), created: result.created };
    },

    list: async (companyId: string, authActor: AuthorizationActor) => {
      const rows = await db.select().from(decisionQueues)
        .where(eq(decisionQueues.companyId, companyId))
        .orderBy(desc(decisionQueues.updatedAt), desc(decisionQueues.id));
      if (rows.length === 0) return [];
      const countsByQueueId = new Map<string, number>();
      let cursor: string | null = null;
      for (;;) {
        const batch = await db.select({
          id: decisionQueueItems.id,
          queueId: decisionQueueItems.queueId,
          sourceKind: decisionQueueItems.sourceKind,
          sourceId: decisionQueueItems.sourceId,
        })
          .from(decisionQueueItems)
          .where(and(
            eq(decisionQueueItems.companyId, companyId),
            cursor ? gt(decisionQueueItems.id, cursor) : undefined,
          ))
          .orderBy(asc(decisionQueueItems.id))
          .limit(QUERY_CHUNK_SIZE);
        if (batch.length === 0) break;
        const readable = await readableDecisionSourceKeys(
          db,
          authActor,
          companyId,
          batch.map((item) => ({ sourceKind: item.sourceKind as AttentionSourceKind, sourceId: item.sourceId })),
        );
        for (const item of batch) {
          if (!readable.has(`${item.sourceKind}:${item.sourceId}`)) continue;
          countsByQueueId.set(item.queueId, (countsByQueueId.get(item.queueId) ?? 0) + 1);
        }
        if (batch.length < QUERY_CHUNK_SIZE) break;
        cursor = batch[batch.length - 1]!.id;
      }
      return rows.map((row) => toQueue(row, countsByQueueId.get(row.id) ?? 0));
    },

    update: async (input: {
      companyId: string;
      key: string;
      patch: { title?: string; description?: string | null; retentionDays?: number | null; seedRulesEnabled?: boolean };
      authActor: AuthorizationActor;
      actor: DecisionMutationActor;
    }) => {
      const row = await db.transaction(async (tx) => {
        const txDb = tx as unknown as Db;
        if (input.key === "prs") await notifyApprovalQueueWork(txDb, input.companyId);
        const updated = await txDb.update(decisionQueues).set({ ...input.patch, updatedAt: new Date() })
          .where(and(eq(decisionQueues.companyId, input.companyId), eq(decisionQueues.key, input.key)))
          .returning().then((rows) => rows[0] ?? null);
        if (!updated) throw notFound("Decision queue not found");
        await txDb.insert(decisionTriageEvents).values({
          companyId: input.companyId,
          queueId: updated.id,
          action: "queue.updated",
          ...eventActorColumns(input.actor),
          details: { fields: Object.keys(input.patch) },
        });
        await recordActivity(txDb, input.actor, {
          companyId: input.companyId,
          action: "decision_queue.updated",
          entityType: "decision_queue",
          entityId: updated.id,
          details: { key: updated.key, fields: Object.keys(input.patch) },
        });
        return updated;
      });
      return toQueue(row, (await visibleItems(input.companyId, row.id, input.authActor)).length);
    },

    listItems: async (companyId: string, key: string, authActor: AuthorizationActor) => {
      const queue = await getQueue(companyId, key);
      if (!queue) throw notFound("Decision queue not found");
      return visibleItems(companyId, queue.id, authActor);
    },

    addItem: async (input: {
      companyId: string;
      key: string;
      sourceKind: AttentionSourceKind;
      sourceId: string;
      authActor: AuthorizationActor;
      actor: DecisionMutationActor;
    }) => {
      const queue = await getQueue(input.companyId, input.key);
      if (!queue) throw notFound("Decision queue not found");
      await requireSourceRead(db, input.authActor, input.companyId, input.sourceKind, input.sourceId);
      return db.transaction(async (tx) => {
        const txDb = tx as unknown as Db;
        await lockQueue(txDb, input.companyId, queue.id);
        const inserted = await txDb.insert(decisionQueueItems).values({
          companyId: input.companyId,
          queueId: queue.id,
          sourceKind: input.sourceKind,
          sourceId: input.sourceId,
          responsibleUserId: input.actor.responsibleUserId,
          ...addedByColumns(input.actor),
        }).onConflictDoNothing({
          target: [decisionQueueItems.queueId, decisionQueueItems.sourceKind, decisionQueueItems.sourceId],
        }).returning();
        const row = inserted[0] ?? await txDb.select().from(decisionQueueItems).where(and(
          eq(decisionQueueItems.queueId, queue.id),
          eq(decisionQueueItems.sourceKind, input.sourceKind),
          eq(decisionQueueItems.sourceId, input.sourceId),
        )).then((rows) => rows[0] ?? null);
        if (!row) throw new Error("Decision queue item create did not return a row");
        if (inserted[0]) {
          await txDb.update(decisionQueues).set({ updatedAt: new Date() })
            .where(and(eq(decisionQueues.id, queue.id), eq(decisionQueues.companyId, input.companyId)));
          await txDb.insert(decisionTriageEvents).values({
            companyId: input.companyId,
            queueId: queue.id,
            sourceKind: input.sourceKind,
            sourceId: input.sourceId,
            action: "queue_item.added",
            ...eventActorColumns(input.actor),
          });
          await recordActivity(txDb, input.actor, {
            companyId: input.companyId,
            action: "decision_queue_item.added",
            entityType: "decision_queue",
            entityId: queue.id,
            details: { sourceKind: input.sourceKind, sourceId: input.sourceId },
          });
        }
        return { item: toQueueItem(row), created: Boolean(inserted[0]) };
      });
    },

    removeItem: async (input: {
      companyId: string;
      key: string;
      sourceKind: AttentionSourceKind;
      sourceId: string;
      reason?: string;
      authActor: AuthorizationActor;
      actor: DecisionMutationActor;
    }) => {
      const queue = await getQueue(input.companyId, input.key);
      if (!queue) throw notFound("Decision queue not found");
      const sourceReadable = await canReadDecisionSource(
        db,
        input.authActor,
        input.companyId,
        input.sourceKind,
        input.sourceId,
      );
      // Board operators may clean up an existing sidecar after its source has
      // disappeared. Agents still need source-level read authority so removal
      // cannot be used to probe hidden membership.
      if (!sourceReadable && input.authActor.type !== "board") {
        throw notFound("Attention source not found");
      }
      return db.transaction(async (tx) => {
        const txDb = tx as unknown as Db;
        await lockQueue(txDb, input.companyId, queue.id);
        if (input.key === "prs" && input.sourceKind === "approval") await notifyApprovalQueueWork(txDb, input.companyId);
        const removed = await txDb.delete(decisionQueueItems).where(and(
          eq(decisionQueueItems.companyId, input.companyId),
          eq(decisionQueueItems.queueId, queue.id),
          eq(decisionQueueItems.sourceKind, input.sourceKind),
          eq(decisionQueueItems.sourceId, input.sourceId),
        )).returning().then((rows) => rows[0] ?? null);
        if (!removed) throw notFound("Decision queue item not found");
        await txDb.update(decisionQueues).set({ updatedAt: new Date() })
          .where(and(eq(decisionQueues.id, queue.id), eq(decisionQueues.companyId, input.companyId)));
        await txDb.insert(decisionTriageEvents).values({
          companyId: input.companyId,
          queueId: queue.id,
          sourceKind: input.sourceKind,
          sourceId: input.sourceId,
          action: "queue_item.removed",
          details: input.reason ? { reason: input.reason } : {},
          ...eventActorColumns(input.actor),
        });
        await recordActivity(txDb, input.actor, {
          companyId: input.companyId,
          action: "decision_queue_item.removed",
          entityType: "decision_queue",
          entityId: queue.id,
          details: {
            sourceKind: input.sourceKind,
            sourceId: input.sourceId,
            ...(input.reason ? { reason: input.reason } : {}),
          },
        });
        return toQueueItem(removed);
      });
    },

    getTriage: async (
      companyId: string,
      sourceKind: AttentionSourceKind,
      sourceId: string,
      authActor: AuthorizationActor,
    ) => {
      await requireSourceRead(db, authActor, companyId, sourceKind, sourceId);
      const row = await db.select().from(decisionTriage).where(and(
        eq(decisionTriage.companyId, companyId),
        eq(decisionTriage.sourceKind, sourceKind),
        eq(decisionTriage.sourceId, sourceId),
      )).then((rows) => rows[0] ?? null);
      return row ? toTriage(row) : null;
    },

    updateTriage: async (input: {
      companyId: string;
      sourceKind: AttentionSourceKind;
      sourceId: string;
      decideBy?: string | null;
      snoozedUntil?: string | null;
      authActor: AuthorizationActor;
      actor: DecisionMutationActor;
    }) => {
      await requireSourceRead(db, input.authActor, input.companyId, input.sourceKind, input.sourceId);
      return db.transaction(async (tx) => {
        const txDb = tx as unknown as Db;
        const lockKey = `decision-triage:${input.companyId}:${input.sourceKind}:${input.sourceId}`;
        await txDb.execute(sql`select pg_advisory_xact_lock(hashtextextended(${lockKey}, 0))`);
        const current = await txDb.select().from(decisionTriage).where(and(
          eq(decisionTriage.companyId, input.companyId),
          eq(decisionTriage.sourceKind, input.sourceKind),
          eq(decisionTriage.sourceId, input.sourceId),
        )).then((rows) => rows[0] ?? null);
        const decideByDate = input.decideBy && /^\d{4}-\d{2}-\d{2}$/.test(input.decideBy) ? input.decideBy : null;
        const decideBy = input.decideBy === undefined
          ? current?.decideBy ?? null
          : decideByDate ? "date" : input.decideBy;
        const finalDecideByDate = input.decideBy === undefined ? current?.decideByDate ?? null : decideByDate;
        const snoozedUntil = input.snoozedUntil === undefined
          ? current?.snoozedUntil ?? null
          : input.snoozedUntil === null ? null : new Date(input.snoozedUntil);
        if (snoozedUntil && snoozedUntil.getTime() > Date.now() + 5 * 366 * 24 * 60 * 60 * 1_000) {
          throw unprocessable("snoozedUntil must be within five years");
        }
        const now = new Date();
        const values = {
          decideBy,
          decideByDate: finalDecideByDate,
          snoozedUntil,
          setByType: input.actor.actorType as "agent" | "user",
          setByAgentId: input.actor.agentId,
          setByUserId: input.actor.userId,
          setByRunId: input.actor.runId,
          setByAgentApiKeyId: input.actor.agentApiKeyId,
          responsibleUserId: input.actor.responsibleUserId,
          version: (current?.version ?? 0) + 1,
          updatedAt: now,
        };
        const row = await txDb.insert(decisionTriage).values({
          companyId: input.companyId,
          sourceKind: input.sourceKind,
          sourceId: input.sourceId,
          ...values,
        }).onConflictDoUpdate({
          target: [decisionTriage.companyId, decisionTriage.sourceKind, decisionTriage.sourceId],
          set: values,
        }).returning().then((rows) => rows[0]!);
        await txDb.insert(decisionTriageEvents).values({
          companyId: input.companyId,
          sourceKind: input.sourceKind,
          sourceId: input.sourceId,
          action: "triage.updated",
          ...eventActorColumns(input.actor),
          details: {
            previousDecideBy: current ? toTriage(current).decideBy : null,
            decideBy: toTriage(row).decideBy,
            previousSnoozedUntil: current?.snoozedUntil?.toISOString() ?? null,
            snoozedUntil: row.snoozedUntil?.toISOString() ?? null,
            version: row.version,
          },
        });
        await recordActivity(txDb, input.actor, {
          companyId: input.companyId,
          action: "decision_triage.updated",
          entityType: "attention_source",
          entityId: `${input.sourceKind}:${input.sourceId}`,
          details: { sourceKind: input.sourceKind, sourceId: input.sourceId, version: row.version },
        });
        return toTriage(row);
      });
    },

    materializeSeedSources,
    materializeSeededQueues: (companyId: string, items: AttentionItem[]) => materializeSeedSources(companyId, items.map(item => ({
      sourceKind: item.sourceKind,
      sourceId: item.subject.id,
      issueId: itemIssueId(item),
      isPlanTarget: item.subject.metadata?.isPlanTarget === true,
      interactionKind: typeof item.subject.metadata?.kind === "string" ? item.subject.metadata.kind : undefined,
    }))),
  };
}
