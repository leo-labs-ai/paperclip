import { and, eq, inArray } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { issueRecoveryActions, issues, routines } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { logActivity } from "./activity-log.js";
import { issueRecoveryActionService } from "./issue-recovery-actions.js";
import { issueService } from "./issues.js";

/**
 * Alerts for a routine execution issue whose terminal status never landed.
 *
 * The alert is an `issue_recovery_actions` row of kind `missing_disposition`.
 * That row already surfaces in attention, and its one-active-action-per-issue
 * index keeps the alert single. A prior alert of any status also blocks a
 * second one, so resolving the row does not make the same issue alert again.
 */
export const ROUTINE_EXECUTION_ALERT_CAUSES = {
  /** The run ended, the issue stayed open, and no write was ever recorded. */
  stale: "routine_execution_stale",
  /** The status write was refused (4xx). A retry cannot succeed. */
  refused: "routine_disposition_refused",
  /** The retry window ended without a successful write. */
  givenUp: "routine_disposition_given_up",
} as const;
export type RoutineExecutionAlertCause =
  (typeof ROUTINE_EXECUTION_ALERT_CAUSES)[keyof typeof ROUTINE_EXECUTION_ALERT_CAUSES];

export const ROUTINE_EXECUTION_ALERT_CAUSE_LIST: string[] = Object.values(ROUTINE_EXECUTION_ALERT_CAUSES);
const ALERT_CAUSES = ROUTINE_EXECUTION_ALERT_CAUSE_LIST;

export type RoutineExecutionAlertResult =
  | { raised: true; actionId: string; ownerType: "user" | "board" }
  | { raised: false; reason: "issue_missing" | "already_alerted" | "other_attention_active" };

function alertHeadline(cause: RoutineExecutionAlertCause) {
  switch (cause) {
    case ROUTINE_EXECUTION_ALERT_CAUSES.stale:
      return "A routine run finished, but its execution issue is still open.";
    case ROUTINE_EXECUTION_ALERT_CAUSES.refused:
      return "Paperclip could not close this routine execution issue. The status change was refused.";
    case ROUTINE_EXECUTION_ALERT_CAUSES.givenUp:
      return "Paperclip stopped retrying to close this routine execution issue.";
  }
}

function alertNextAction(cause: RoutineExecutionAlertCause) {
  return cause === ROUTINE_EXECUTION_ALERT_CAUSES.stale
    ? "Check the last run. Then mark the issue done or cancelled, or give it a real next step."
    : "Read the error in the evidence. Fix the cause. Then mark the issue done or cancelled.";
}

export async function raiseRoutineExecutionAlert(db: Db, input: {
  companyId: string;
  issueId: string;
  cause: RoutineExecutionAlertCause;
  evidence: Record<string, unknown>;
}): Promise<RoutineExecutionAlertResult> {
  const issue = await db.select({
    id: issues.id,
    identifier: issues.identifier,
    originId: issues.originId,
  }).from(issues)
    .where(and(eq(issues.id, input.issueId), eq(issues.companyId, input.companyId)))
    .then((rows) => rows[0] ?? null);
  if (!issue) return { raised: false, reason: "issue_missing" };

  const prior = await db.select({ id: issueRecoveryActions.id, cause: issueRecoveryActions.cause })
    .from(issueRecoveryActions)
    .where(and(
      eq(issueRecoveryActions.companyId, input.companyId),
      eq(issueRecoveryActions.sourceIssueId, issue.id),
      inArray(issueRecoveryActions.cause, ALERT_CAUSES),
    ));
  const escalating = input.cause === ROUTINE_EXECUTION_ALERT_CAUSES.givenUp;
  if (prior.some((row) => row.cause === input.cause)) return { raised: false, reason: "already_alerted" };
  if (!escalating && prior.length > 0) return { raised: false, reason: "already_alerted" };

  const routine = issue.originId && isUuidLike(issue.originId)
    ? await db.select({
      responsibleUserId: routines.responsibleUserId,
      createdByUserId: routines.createdByUserId,
    }).from(routines)
      .where(and(eq(routines.id, issue.originId), eq(routines.companyId, input.companyId)))
      .then((rows) => rows[0] ?? null)
    : null;
  const routineOwnerUserId = routine?.responsibleUserId ?? routine?.createdByUserId ?? null;
  // The routine owner hears about the first failure. A give-up goes to the
  // platform owner (the board), with the routine owner kept in the evidence.
  const ownerType = !escalating && routineOwnerUserId ? "user" as const : "board" as const;

  const fingerprint = `${input.cause}:${issue.id}`;
  const recoveryActions = issueRecoveryActionService(db);
  // A give-up may replace this feature's own earlier alert. It never replaces
  // an action that another recovery path owns.
  const active = await recoveryActions.getActiveForIssue(input.companyId, issue.id);
  const mayReplace = escalating && (!active || (ALERT_CAUSES as string[]).includes(active.cause));
  const action = await recoveryActions.upsertSourceScoped({
    companyId: input.companyId,
    sourceIssueId: issue.id,
    kind: "missing_disposition",
    ownerType,
    ownerUserId: ownerType === "user" ? routineOwnerUserId : null,
    cause: input.cause,
    fingerprint,
    evidence: { ...input.evidence, routineOwnerUserId },
    nextAction: alertNextAction(input.cause),
    maxAttempts: null,
    createOnly: !mayReplace,
    supersedeOnIdentityChange: mayReplace,
  });
  if (action.cause !== input.cause || action.fingerprint !== fingerprint) {
    return { raised: false, reason: "other_attention_active" };
  }

  const lastError = typeof input.evidence.lastError === "string" ? input.evidence.lastError : null;
  await issueService(db).addComment(
    issue.id,
    [alertHeadline(input.cause), lastError ? `Last error: ${lastError}` : null, alertNextAction(input.cause)]
      .filter(Boolean).join("\n\n"),
    {},
    { authorType: "system" },
    db,
  );
  await logActivity(db, {
    companyId: input.companyId,
    actorType: "system",
    actorId: "routine-execution-alerts",
    action: "routine_execution.alert_raised",
    entityType: "issue",
    entityId: issue.id,
    details: {
      identifier: issue.identifier,
      cause: input.cause,
      recoveryActionId: action.id,
      ownerType,
      ...(lastError ? { lastError } : {}),
    },
  });
  return { raised: true, actionId: action.id, ownerType };
}
