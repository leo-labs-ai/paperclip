import { and, eq, inArray, or } from "drizzle-orm";
import {
  approvals,
  decisions,
  decisionTargetIssues,
  issueApprovals,
  issueRecoveryActions,
  issues,
  issueThreadInteractions,
  type Db,
} from "@paperclipai/db";
import { recoveryActionAttentionCondition } from "./attention-source-eligibility.js";
import { normalizeIssueExecutionPolicy } from "./issue-execution-policy.js";

/** Changes to these can settle, skip or expire what a person was asked to decide. */
export const RUNLESS_WORKFLOW_FIELDS = ["status", "assigneeAgentId", "assigneeUserId", "blockedByIssueIds"] as const;

/**
 * What an API key with `runlessIssueWrites` may send when it has no heartbeat
 * run. Allowlists, so that a field added later needs a run until someone decides
 * otherwise.
 */
export const RUNLESS_UPDATE_FIELDS: ReadonlySet<string> = new Set([
  "title", "description", "priority", "labelIds", "comment", ...RUNLESS_WORKFLOW_FIELDS,
]);
export const RUNLESS_COMMENT_FIELDS: ReadonlySet<string> = new Set(["body"]);

/**
 * True if the issue has a review, or an open request to a person. This covers
 * each attention source that belongs to an issue: approval, decision,
 * interaction, recovery action, review, and a blocker that a person must clear.
 *
 * Locks the issue row. In a transaction, this keeps new requests out until the
 * update commits, because inserting one takes a key lock on the issue. It does
 * not stop an open recovery action from passing to a person in that moment.
 */
export async function issueAwaitsPerson(
  dbOrTx: Pick<Db, "select">,
  issue: { id: string; companyId: string },
): Promise<boolean> {
  const [current] = await dbOrTx
    .select({
      status: issues.status,
      reviewPolicy: issues.reviewPolicy,
      executionPolicy: issues.executionPolicy,
      executionState: issues.executionState,
      unblockDescriptor: issues.unblockDescriptor,
    })
    .from(issues)
    .where(and(eq(issues.id, issue.id), eq(issues.companyId, issue.companyId)))
    .for("update");
  if (!current) return false;
  if (current.status === "in_review" || current.executionState !== null) return true;
  if (current.reviewPolicy !== null && current.reviewPolicy !== "anyone") return true;
  if ((normalizeIssueExecutionPolicy(current.executionPolicy ?? null)?.stages.length ?? 0) > 0) return true;
  const unblockOwner = current.status === "blocked" ? current.unblockDescriptor?.owner : undefined;
  if (unblockOwner && (unblockOwner === "board" || "userId" in unblockOwner)) return true;

  const [open] = await dbOrTx
    .select({ id: issues.id })
    .from(issues)
    .where(and(
      eq(issues.id, issue.id),
      or(
        inArray(issues.id, dbOrTx.select({ id: issueThreadInteractions.issueId }).from(issueThreadInteractions)
          .where(and(eq(issueThreadInteractions.issueId, issue.id), eq(issueThreadInteractions.status, "pending")))),
        inArray(issues.id, dbOrTx.select({ id: issueApprovals.issueId }).from(issueApprovals)
          .innerJoin(approvals, eq(issueApprovals.approvalId, approvals.id))
          .where(and(eq(issueApprovals.issueId, issue.id), inArray(approvals.status, ["pending", "revision_requested"])))),
        inArray(issues.id, dbOrTx.select({ id: decisionTargetIssues.issueId }).from(decisionTargetIssues)
          .innerJoin(decisions, eq(decisionTargetIssues.decisionId, decisions.id))
          .where(and(eq(decisionTargetIssues.issueId, issue.id), eq(decisions.status, "open")))),
        inArray(issues.id, dbOrTx.select({ id: issueRecoveryActions.sourceIssueId }).from(issueRecoveryActions)
          .where(and(eq(issueRecoveryActions.sourceIssueId, issue.id), recoveryActionAttentionCondition()))),
      ),
    ))
    .limit(1);
  return Boolean(open);
}
