import { heartbeatRuns, type Db } from "@paperclipai/db";
import { and, desc, eq, sql } from "drizzle-orm";

export type DispositionRepairRun = Pick<typeof heartbeatRuns.$inferSelect,
  "id" | "agentId" | "status" | "errorCode" | "contextSnapshot"
> & { continuationAttempt?: number | null };

export function latestRecoveryActionRun(db: Db, action: { companyId: string; id: string }) {
  const context = heartbeatRuns.contextSnapshot;
  return db.select({
    id: heartbeatRuns.id,
    agentId: heartbeatRuns.agentId,
    status: heartbeatRuns.status,
    errorCode: heartbeatRuns.errorCode,
    continuationAttempt: heartbeatRuns.continuationAttempt,
    // The recoveryActionId match guarantees an object. Read it once and keep
    // JSON types for the current parser and its legacy fallback keys.
    contextSnapshot: sql<Record<string, unknown>>`(
      select to_jsonb(repair_context)
      from jsonb_to_record(${context}) as repair_context(
        "retryReason" jsonb, "dispositionRepairAttempt" jsonb,
        "dispositionRepairFingerprint" jsonb, "legacyDispositionEpisode" jsonb,
        "wakeReason" jsonb, "handoffRequired" jsonb, "source" jsonb,
        "livenessContinuationAttempt" jsonb, "handoffAttempt" jsonb,
        "livenessContinuationSourceRunId" jsonb
      )
    )`,
  }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, action.companyId),
    sql`${context} ->> 'recoveryActionId' = ${action.id}`,
  )).orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
}
