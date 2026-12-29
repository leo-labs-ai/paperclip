import { and, count, eq, gt, isNull, sql } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { activityLog, agentApiKeys, heartbeatRuns, issues } from "@paperclipai/db";
import { isUuidLike, issueWriteDenialResponse, normalizeAgentApiKeyScope } from "@paperclipai/shared";
import { forbidden } from "../errors.js";
import { logger } from "../middleware/logger.js";

export const CROSS_ISSUE_INFLUENCE_LIMIT = 20;
/** Hourly budget of one API key whose scope allows issue writes without a run. */
export const RUNLESS_ISSUE_WRITE_HOURLY_LIMIT = 60;
const RUNLESS_ISSUE_WRITE_WINDOW_MS = 60 * 60 * 1000;
export const CROSS_ISSUE_INFLUENCE_ENFORCE_AT = new Date("2026-08-11T00:00:00.000Z");

const CROSS_ISSUE_INFLUENCE_ACTIVITY = "issue.cross_issue_influence_observed";
const CROSS_ISSUE_INFLUENCE_REJECTED_ACTIVITY = "issue.cross_issue_influence_cap_rejected";

/**
 * Every kind shares one per-run counter. `interaction_resolution` covers the
 * issue-thread accept/reject/respond/verdict routes: an open `anyone` resolver
 * audience is not a licence to resolve, wake, and spawn suggested tasks across
 * the whole company from one run.
 */
export type CrossIssueInfluenceKind = "comment" | "update" | "interaction_resolution";

export type CrossIssueInfluenceDecision = {
  allowed: boolean;
  mode: "log_only" | "enforce";
  count: number;
  cap: number;
  enforceAt: string;
  /** Set only for writes counted per API key instead of per run. */
  capWindow?: "hour";
};

export function crossIssueInfluenceRunContextError() {
  // Copy comes from the shared issue-write denial contract (the open cross-task write design (failure UX))
  // so the agent reading this 403 is told the fix, not just the refusal.
  const { body } = issueWriteDenialResponse("cross_issue_influence_run_context_required");
  return forbidden(body.error, body.details);
}

function readRunSourceIssueId(contextSnapshot: unknown) {
  if (!contextSnapshot || typeof contextSnapshot !== "object" || Array.isArray(contextSnapshot)) return null;
  const context = contextSnapshot as Record<string, unknown>;
  for (const candidate of [context.issueId, context.taskId]) {
    if (typeof candidate === "string" && candidate.trim()) return candidate.trim();
  }
  return null;
}

export function evaluateCrossIssueInfluenceLimit(input: {
  priorCount: number;
  now?: Date;
}): CrossIssueInfluenceDecision {
  const now = input.now ?? new Date();
  const mode = now >= CROSS_ISSUE_INFLUENCE_ENFORCE_AT ? "enforce" : "log_only";
  const nextCount = input.priorCount + 1;
  return {
    allowed: mode === "log_only" || nextCount <= CROSS_ISSUE_INFLUENCE_LIMIT,
    mode,
    count: nextCount,
    cap: CROSS_ISSUE_INFLUENCE_LIMIT,
    enforceAt: CROSS_ISSUE_INFLUENCE_ENFORCE_AT.toISOString(),
  };
}

/**
 * Atomically observes one cross-issue influence attempt for a heartbeat run.
 *
 * Locking the run row serializes concurrent attempts from the same run. The
 * observation is intentionally recorded before the route mutation: once the
 * rollout reaches enforcement, failures cannot be used to race or probe past
 * the fail-closed backstop.
 */
export async function observeCrossIssueInfluence(
  db: Db,
  input: {
    companyId: string;
    runId: string;
    agentId: string;
    responsibleUserId?: string | null;
    targetIssueId: string;
    targetIssueIdentifier?: string | null;
    kind: CrossIssueInfluenceKind;
    now?: Date;
  },
): Promise<CrossIssueInfluenceDecision | null> {
  // API-key callers control the run header. Reject malformed UUIDs before the
  // database can turn an untrusted identifier into a PostgreSQL cast error.
  if (!isUuidLike(input.runId)) throw crossIssueInfluenceRunContextError();

  return db.transaction(async (tx) => {
    const run = await tx
      .select({
        id: heartbeatRuns.id,
        companyId: heartbeatRuns.companyId,
        agentId: heartbeatRuns.agentId,
        responsibleUserId: heartbeatRuns.responsibleUserId,
        contextSnapshot: heartbeatRuns.contextSnapshot,
      })
      .from(heartbeatRuns)
      .where(and(
        eq(heartbeatRuns.id, input.runId),
        eq(heartbeatRuns.companyId, input.companyId),
        eq(heartbeatRuns.agentId, input.agentId),
      ))
      .for("update")
      .then((rows) => rows[0] ?? null);
    if (
      !run ||
      run.companyId !== input.companyId ||
      run.agentId !== input.agentId
    ) {
      throw crossIssueInfluenceRunContextError();
    }

    // An unscoped run (timer heartbeat with no checked-out issue) has no source
    // issue, so every issue write it makes is cross-issue by definition and
    // spends the cap. The locked run row above is the attribution anchor;
    // rejecting these writes as run-less left live heartbeat runs unable to
    // comment or update any task at all.
    const sourceIssueId = readRunSourceIssueId(run.contextSnapshot);
    if (!sourceIssueId) {
      // An unscoped run still spends the cross-issue budget, but an issue
      // assigned to this agent is its own work and retains the same-issue bypass.
      const targetIssue = await tx
        .select({ assigneeAgentId: issues.assigneeAgentId })
        .from(issues)
        .where(and(
          eq(issues.id, input.targetIssueId),
          eq(issues.companyId, input.companyId),
        ))
        .then((rows) => rows[0] ?? null);
      if (!targetIssue) throw crossIssueInfluenceRunContextError();
      if (targetIssue.assigneeAgentId === input.agentId) return null;
    }
    if (
      sourceIssueId !== null &&
      (sourceIssueId === input.targetIssueId ||
        (input.targetIssueIdentifier && sourceIssueId.toUpperCase() === input.targetIssueIdentifier.toUpperCase()))
    ) {
      return null;
    }

    const priorCount = await tx
      .select({ count: count() })
      .from(activityLog)
      .where(and(
        eq(activityLog.companyId, input.companyId),
        eq(activityLog.runId, input.runId),
        eq(activityLog.action, CROSS_ISSUE_INFLUENCE_ACTIVITY),
      ))
      .then((rows) => Number(rows[0]?.count ?? 0));
    const decision = evaluateCrossIssueInfluenceLimit({ priorCount, now: input.now });

    await tx.insert(activityLog).values({
      companyId: input.companyId,
      actorType: "agent",
      actorId: input.agentId,
      agentId: input.agentId,
      runId: input.runId,
      responsibleUserId: input.responsibleUserId ?? run.responsibleUserId ?? null,
      action: decision.allowed
        ? CROSS_ISSUE_INFLUENCE_ACTIVITY
        : CROSS_ISSUE_INFLUENCE_REJECTED_ACTIVITY,
      entityType: "issue",
      entityId: input.targetIssueId,
      details: {
        kind: input.kind,
        sourceIssueId,
        targetIssueId: input.targetIssueId,
        targetIssueIdentifier: input.targetIssueIdentifier ?? null,
        count: decision.count,
        cap: decision.cap,
        mode: decision.mode,
        enforceAt: decision.enforceAt,
        allowed: decision.allowed,
      },
    });

    const logContext = {
      event: "cross_issue_influence_cap",
      companyId: input.companyId,
      runId: input.runId,
      agentId: input.agentId,
      sourceIssueId,
      targetIssueId: input.targetIssueId,
      kind: input.kind,
      count: decision.count,
      cap: decision.cap,
      mode: decision.mode,
      enforceAt: decision.enforceAt,
      allowed: decision.allowed,
    };
    if (decision.allowed) {
      logger.info(logContext, "cross-issue influence observed");
    } else {
      logger.warn(logContext, "cross-issue influence cap exceeded");
    }

    return decision;
  });
}

/**
 * Counts one comment or update made without a heartbeat run, for an API key
 * whose stored scope allows it. The key row is the attribution anchor that the
 * run row is for ordinary writes: locking it serializes concurrent attempts,
 * and reading the scope there refuses a key that was revoked mid-request.
 */
export async function observeRunlessIssueWrite(
  db: Db,
  input: {
    companyId: string;
    agentId: string;
    agentApiKeyId: string;
    responsibleUserId?: string | null;
    targetIssueId: string;
    targetIssueIdentifier?: string | null;
    kind: Exclude<CrossIssueInfluenceKind, "interaction_resolution">;
    now?: Date;
  },
): Promise<CrossIssueInfluenceDecision> {
  return db.transaction(async (tx) => {
    const key = await tx
      .select({ scopeConfig: agentApiKeys.scopeConfig, responsibleUserId: agentApiKeys.responsibleUserId })
      .from(agentApiKeys)
      .where(and(
        eq(agentApiKeys.id, input.agentApiKeyId),
        eq(agentApiKeys.companyId, input.companyId),
        eq(agentApiKeys.agentId, input.agentId),
        isNull(agentApiKeys.revokedAt),
      ))
      .for("update")
      .then((rows) => rows[0] ?? null);
    const scope = key ? normalizeAgentApiKeyScope(key.scopeConfig) : null;
    if (!key || scope?.kind !== "standard" || !scope.runlessIssueWrites) {
      throw crossIssueInfluenceRunContextError();
    }

    // Read the clock under the lock, so a write that queued uses a current window.
    const now = input.now ?? new Date();
    const priorCount = await tx
      .select({ count: count() })
      .from(activityLog)
      .where(and(
        eq(activityLog.companyId, input.companyId),
        eq(activityLog.agentId, input.agentId),
        gt(activityLog.createdAt, new Date(now.getTime() - RUNLESS_ISSUE_WRITE_WINDOW_MS)),
        eq(activityLog.action, CROSS_ISSUE_INFLUENCE_ACTIVITY),
        sql`${activityLog.details} ->> 'agentApiKeyId' = ${input.agentApiKeyId}`,
      ))
      .then((rows) => Number(rows[0]?.count ?? 0));
    const decision: CrossIssueInfluenceDecision = {
      allowed: priorCount < RUNLESS_ISSUE_WRITE_HOURLY_LIMIT,
      mode: "enforce",
      count: priorCount + 1,
      cap: RUNLESS_ISSUE_WRITE_HOURLY_LIMIT,
      enforceAt: CROSS_ISSUE_INFLUENCE_ENFORCE_AT.toISOString(),
      capWindow: "hour",
    };

    const details = {
      kind: input.kind,
      sourceIssueId: null,
      targetIssueId: input.targetIssueId,
      targetIssueIdentifier: input.targetIssueIdentifier ?? null,
      agentApiKeyId: input.agentApiKeyId,
      ...decision,
    };
    await tx.insert(activityLog).values({
      companyId: input.companyId,
      actorType: "agent",
      actorId: input.agentId,
      agentId: input.agentId,
      responsibleUserId: input.responsibleUserId ?? key.responsibleUserId ?? null,
      action: decision.allowed ? CROSS_ISSUE_INFLUENCE_ACTIVITY : CROSS_ISSUE_INFLUENCE_REJECTED_ACTIVITY,
      entityType: "issue",
      entityId: input.targetIssueId,
      details,
      createdAt: now,
    });
    const logContext = { event: "runless_issue_write_cap", companyId: input.companyId, agentId: input.agentId, ...details };
    if (decision.allowed) logger.info(logContext, "runless issue write observed");
    else logger.warn(logContext, "runless issue write cap exceeded");
    return decision;
  });
}

export function crossIssueInfluenceLimitError(
  decision: CrossIssueInfluenceDecision,
  context: { actorLabel?: string | null; assigneeLabel?: string | null; issueIdentifier?: string | null } = {},
) {
  // The cap is a rate backstop, not a permission decision — the shared copy
  // contract says so explicitly, and names the next run as the way forward.
  const { body } = issueWriteDenialResponse("cross_issue_influence_cap_exceeded", {
    ...context,
    cap: decision.cap,
    capWindow: decision.capWindow,
    count: decision.count,
    enforceAt: decision.enforceAt,
  });
  return {
    error: body.error,
    details: {
      ...body.details,
      cap: decision.cap,
      count: decision.count,
      mode: decision.mode,
      enforceAt: decision.enforceAt,
    },
  };
}
