import { and, asc, eq, gt, inArray, lte, ne, notInArray, sql } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { heartbeatRuns, issues, routineTriggers, runDispositionOutbox } from "@paperclipai/db";
import { logger } from "../middleware/logger.js";
import { logActivity } from "./activity-log.js";
import { issueService, TERMINAL_HEARTBEAT_RUN_STATUSES } from "./issues.js";
import { nextCronTickInTimeZone } from "./routines.js";
import { syncRoutineRunStatusForIssue } from "./routine-run-status.js";
import { notifyRunDispositionOutbox, notifyRunDispositionStaleCheck } from "./run-disposition-outbox-notifications.js";
import {
  raiseRoutineExecutionAlert,
  ROUTINE_EXECUTION_ALERT_CAUSES,
  ROUTINE_EXECUTION_ALERT_CAUSE_LIST,
} from "./routine-execution-alerts.js";

/** First five retries. Later retries double from the last step up to the cap. */
export const DISPOSITION_RETRY_SCHEDULE_MS = [5_000, 15_000, 60_000, 300_000, 900_000] as const;
export const DISPOSITION_RETRY_CAP_MS = 3_600_000;
export const DISPOSITION_GIVE_UP_AFTER_MS = 86_400_000;
/** A claimed row stays hidden from other workers for this long. */
export const DISPOSITION_CLAIM_LEASE_MS = 120_000;
/** Grace for a routine that has no schedule trigger, so no period to measure. */
export const STALE_EXECUTION_FALLBACK_GRACE_MS = 6 * 3_600_000;
export const RUN_DISPOSITION_OUTBOX_PAGE_SIZE = 100;
export const STALE_SWEEP_PAGE_SIZE = 200;
const STALE_SWEEP_MAX_PAGES = 5;
const OPEN_EXECUTION_STATUSES = ["todo", "in_progress"] as const;
// A 4xx normally means the write was refused and a retry cannot change that.
// These mean "try again later". The issue service answers 409 when the task
// tree changed while it checked the write.
const RETRYABLE_CLIENT_STATUSES = new Set([408, 409, 425, 429]);

type OutboxRow = typeof runDispositionOutbox.$inferSelect;

export type DispositionAttemptOutcome =
  | { outcome: "resolved"; resolution: string; row: OutboxRow }
  | { outcome: "retry"; row: OutboxRow }
  | { outcome: "needs_attention" | "given_up"; row: OutboxRow }
  | { outcome: "not_claimed" };

export function runDispositionOutboxEnabled(env: NodeJS.ProcessEnv = process.env) {
  const raw = env.PAPERCLIP_RUN_DISPOSITION_OUTBOX_ENABLED?.trim().toLowerCase();
  return !(raw === "false" || raw === "0" || raw === "off" || raw === "no");
}

export function dispositionBackoffMs(attempt: number, random: () => number = Math.random) {
  const step = Math.max(1, Math.floor(attempt));
  const base = step <= DISPOSITION_RETRY_SCHEDULE_MS.length
    ? DISPOSITION_RETRY_SCHEDULE_MS[step - 1]
    : DISPOSITION_RETRY_SCHEDULE_MS.at(-1)! * 2 ** (step - DISPOSITION_RETRY_SCHEDULE_MS.length);
  const jittered = Math.round(base * (0.8 + random() * 0.4));
  return Math.min(jittered, DISPOSITION_RETRY_CAP_MS);
}

export function errorHttpStatus(error: unknown): number | null {
  if (!error || typeof error !== "object") return null;
  const record = error as { status?: unknown; statusCode?: unknown };
  const value = typeof record.status === "number" ? record.status : record.statusCode;
  return typeof value === "number" ? value : null;
}

/** True when the write was refused and waiting will not change the answer. */
export function isPermanentRefusal(status: number | null) {
  return status !== null && status >= 400 && status < 500 && !RETRYABLE_CLIENT_STATUSES.has(status);
}

function describeError(error: unknown) {
  const message = error instanceof Error ? error.message : String(error);
  return message.slice(0, 2000);
}

export type RunDispositionOutboxDeps = {
  now?: () => Date;
  random?: () => number;
  /** The status write. Throws an error with an HTTP `status` when it is refused. */
  setStatus?: (input: { issueId: string; companyId: string; status: string; runId: string }) => Promise<unknown>;
};

export function runDispositionOutboxService(db: Db, deps: RunDispositionOutboxDeps = {}) {
  const clock = deps.now ?? (() => new Date());
  const random = deps.random ?? Math.random;
  const setStatus = deps.setStatus ?? (async (input) => {
    const updated = await issueService(db).update(
      input.issueId,
      { status: input.status, actorRunId: input.runId, companyGuard: input.companyId },
      db,
    );
    if (!updated) throw Object.assign(new Error("Issue not found"), { status: 404 });
    return updated;
  });

  async function finish(row: OutboxRow, resolution: string, now: Date): Promise<DispositionAttemptOutcome> {
    const [updated] = await db.transaction(async (tx) => {
      // The stale check skipped this issue while the row was open. Unless the
      // issue is now done, it needs that check back.
      if (resolution !== "written") await notifyRunDispositionStaleCheck(tx, row.issueId, row.companyId);
      return tx.update(runDispositionOutbox)
        .set({ state: "resolved", resolution, resolvedAt: now, updatedAt: now })
        .where(eq(runDispositionOutbox.id, row.id)).returning();
    });
    return { outcome: "resolved", resolution, row: updated ?? row };
  }

  async function fail(row: OutboxRow, error: unknown, now: Date): Promise<DispositionAttemptOutcome> {
    const status = errorHttpStatus(error);
    const lastError = describeError(error);
    const refused = isPermanentRefusal(status);
    const expired = now.getTime() - row.createdAt.getTime() >= DISPOSITION_GIVE_UP_AFTER_MS;
    const evidence = {
      outboxId: row.id,
      runId: row.runId,
      targetStatus: row.targetStatus,
      attemptCount: row.attemptCount,
      lastError,
      lastErrorStatus: status,
    };
    if (refused || expired) {
      const state = refused ? "needs_attention" as const : "given_up" as const;
      // The alert goes first. If it fails, the claim lease expires and the next
      // attempt repeats this step, so a settled row never lacks its alert.
      await raiseRoutineExecutionAlert(db, {
        companyId: row.companyId,
        issueId: row.issueId,
        cause: refused ? ROUTINE_EXECUTION_ALERT_CAUSES.refused : ROUTINE_EXECUTION_ALERT_CAUSES.givenUp,
        evidence,
      });
      const [updated] = await db.update(runDispositionOutbox)
        .set({ state, lastError, lastErrorStatus: status, updatedAt: now })
        .where(eq(runDispositionOutbox.id, row.id)).returning();
      return { outcome: state, row: updated ?? row };
    }
    const [updated] = await db.update(runDispositionOutbox)
      .set({
        lastError,
        lastErrorStatus: status,
        nextAttemptAt: new Date(now.getTime() + dispositionBackoffMs(row.attemptCount, random)),
        updatedAt: now,
      })
      .where(eq(runDispositionOutbox.id, row.id)).returning();
    return { outcome: "retry", row: updated ?? row };
  }

  /** Claim one due row, then make its issue terminal. Single flight per row. */
  async function attempt(rowId: string): Promise<DispositionAttemptOutcome> {
    const now = clock();
    const [claimed] = await db.update(runDispositionOutbox)
      .set({
        attemptCount: sql`${runDispositionOutbox.attemptCount} + 1`,
        nextAttemptAt: new Date(now.getTime() + DISPOSITION_CLAIM_LEASE_MS),
        updatedAt: now,
      })
      .where(and(
        eq(runDispositionOutbox.id, rowId),
        eq(runDispositionOutbox.state, "open"),
        lte(runDispositionOutbox.nextAttemptAt, now),
      )).returning();
    if (!claimed) return { outcome: "not_claimed" };
    return settle(claimed, now);
  }

  /** Whether a run other than the row's own still holds the issue's execution or checkout lock. */
  async function heldByAnotherRun(row: OutboxRow, issue: { executionRunId: string | null; checkoutRunId: string | null }) {
    const others = [issue.executionRunId, issue.checkoutRunId]
      .filter((id): id is string => id !== null && id !== row.runId);
    if (others.length === 0) return false;
    // A finished run's leftover checkout does not own the issue.
    const live = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
      inArray(heartbeatRuns.id, others),
      notInArray(heartbeatRuns.status, [...TERMINAL_HEARTBEAT_RUN_STATUSES]),
    )).limit(1);
    return live.length > 0;
  }

  /**
   * Whether the issue moved on since the row was written. The row is written
   * only while the issue is `in_progress`, and every write that sets
   * `in_progress` refreshes `startedAt`. Comments and other activity change
   * neither, and do not start a run.
   */
  async function movedOnSinceRecorded(row: OutboxRow, issue: { status: string; startedAt: Date | null }) {
    if (issue.status !== "in_progress") return true;
    if (issue.startedAt && issue.startedAt > row.createdAt) return true;
    const newer = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, row.companyId),
      sql`${heartbeatRuns.contextSnapshot} ->> 'issueId' = ${row.issueId}`,
      ne(heartbeatRuns.id, row.runId),
      gt(heartbeatRuns.createdAt, sql`(select created_at from heartbeat_runs where id = ${row.runId}::uuid)`),
    )).limit(1);
    return newer.length > 0;
  }

  /** The write for a row this caller has claimed. */
  async function settle(claimed: OutboxRow, now: Date): Promise<DispositionAttemptOutcome> {
    const issue = await db.select({
      id: issues.id,
      status: issues.status,
      completedAt: issues.completedAt,
      cancelledAt: issues.cancelledAt,
      executionRunId: issues.executionRunId,
      checkoutRunId: issues.checkoutRunId,
      startedAt: issues.startedAt,
    }).from(issues)
      .where(and(eq(issues.id, claimed.issueId), eq(issues.companyId, claimed.companyId)))
      .then((rows) => rows[0] ?? null);
    if (!issue) return finish(claimed, "issue_missing", now);
    // "Ensure terminal": an issue that is already terminal needs no write.
    if (issue.status === "done" || issue.status === "cancelled" || issue.completedAt || issue.cancelledAt) {
      return finish(claimed, "already_terminal", now);
    }
    // Someone chose another disposition (blocked, in review). That stands.
    if (!(OPEN_EXECUTION_STATUSES as readonly string[]).includes(issue.status)) {
      return finish(claimed, "superseded", now);
    }
    // The guards from run finish held when the row was written. A retry can
    // come up to a day later: a newer run may be working on the issue, or a
    // person may have moved it. Either way the close is no longer this run's
    // to make. The first attempt runs right after those guards.
    if (await heldByAnotherRun(claimed, issue)) return finish(claimed, "superseded", now);
    if (claimed.attemptCount > 1 && await movedOnSinceRecorded(claimed, issue)) return finish(claimed, "superseded", now);

    try {
      await setStatus({
        issueId: claimed.issueId,
        companyId: claimed.companyId,
        status: claimed.targetStatus,
        runId: claimed.runId,
      });
    } catch (error) {
      return fail(claimed, error, now);
    }
    await logActivity(db, {
      companyId: claimed.companyId,
      actorType: "system",
      actorId: "run-disposition-outbox",
      runId: claimed.runId,
      action: "issue.updated",
      entityType: "issue",
      entityId: claimed.issueId,
      details: {
        status: claimed.targetStatus,
        previousStatus: issue.status,
        source: "run_disposition_outbox",
        outboxId: claimed.id,
        attemptCount: claimed.attemptCount,
      },
    });
    await syncRoutineRunStatusForIssue(db, claimed.issueId).catch((error: unknown) => {
      logger.warn({ err: error, issueId: claimed.issueId }, "routine run status sync after disposition write failed");
    });
    return finish(claimed, "written", now);
  }

  /**
   * Write the durable intent, then try once inline. The row is inserted
   * already claimed, and the worker is told about it in the same transaction,
   * so it holds a deadline at the end of the claim lease. If the inline
   * attempt throws, that deadline retries the row without a restart. A replay
   * of the same run reuses the row.
   */
  async function record(input: {
    companyId: string;
    runId: string;
    issueId: string;
    runFinishedAt: Date | null;
    targetStatus?: "done";
  }) {
    const now = clock();
    const inserted = await db.transaction(async (tx) => {
      await notifyRunDispositionOutbox(tx, input.issueId, input.companyId);
      const [row] = await tx.insert(runDispositionOutbox).values({
        companyId: input.companyId,
        runId: input.runId,
        issueId: input.issueId,
        targetStatus: input.targetStatus ?? "done",
        completedAt: input.runFinishedAt ?? now,
        attemptCount: 1,
        nextAttemptAt: new Date(now.getTime() + DISPOSITION_CLAIM_LEASE_MS),
        createdAt: now,
        updatedAt: now,
      }).onConflictDoNothing({ target: runDispositionOutbox.runId }).returning();
      return row ?? null;
    });
    const result = inserted
      ? await settle(inserted, now)
      : await attempt(await db.select({ id: runDispositionOutbox.id }).from(runDispositionOutbox)
        .where(eq(runDispositionOutbox.runId, input.runId)).then((rows) => rows[0]!.id));
    // The worker still holds the lease-end deadline. Move it to the backoff.
    if (result.outcome === "retry") {
      await db.transaction((tx) => notifyRunDispositionOutbox(tx, input.issueId, input.companyId));
    }
    return result;
  }

  async function load(scope: { issueId?: string; companyId?: string } | undefined, cursor?: string) {
    return db.select({
      id: runDispositionOutbox.id,
      companyId: runDispositionOutbox.companyId,
      issueId: runDispositionOutbox.issueId,
      nextAttemptAt: runDispositionOutbox.nextAttemptAt,
    }).from(runDispositionOutbox).where(and(
      eq(runDispositionOutbox.state, "open"),
      scope?.issueId ? eq(runDispositionOutbox.issueId, scope.issueId) : undefined,
      scope?.companyId ? eq(runDispositionOutbox.companyId, scope.companyId) : undefined,
      cursor ? gt(runDispositionOutbox.id, cursor) : undefined,
    )).orderBy(asc(runDispositionOutbox.id)).limit(RUN_DISPOSITION_OUTBOX_PAGE_SIZE);
  }

  async function currentRow(rowId: string) {
    return db.select().from(runDispositionOutbox).where(eq(runDispositionOutbox.id, rowId))
      .then((rows) => rows[0] ?? null);
  }

  /** One routine period: the shortest gap between fires of its schedule triggers. */
  async function routinePeriodMs(companyId: string, routineId: string, now: Date) {
    const triggers = await db.select({
      cronExpression: routineTriggers.cronExpression,
      timezone: routineTriggers.timezone,
    }).from(routineTriggers).where(and(
      eq(routineTriggers.companyId, companyId),
      eq(routineTriggers.routineId, routineId),
      eq(routineTriggers.kind, "schedule"),
      eq(routineTriggers.enabled, true),
      eq(routineTriggers.archived, false),
    ));
    let period: number | null = null;
    for (const trigger of triggers) {
      if (!trigger.cronExpression) continue;
      try {
        const zone = trigger.timezone ?? "UTC";
        const first = nextCronTickInTimeZone(trigger.cronExpression, zone, now);
        const second = first ? nextCronTickInTimeZone(trigger.cronExpression, zone, first) : null;
        if (first && second) {
          const gap = second.getTime() - first.getTime();
          period = period === null ? gap : Math.min(period, gap);
        }
      } catch {
        // An invalid expression has no period. The fallback grace applies.
      }
    }
    return period ?? STALE_EXECUTION_FALLBACK_GRACE_MS;
  }

  type StaleScope = { issueId?: string; companyId?: string };
  type StaleCandidate = {
    issueId: string; companyId: string; routineId: string | null; runId: string; runStatus: string; endedAt: Date;
    /** The exact run end, for the keyset cursor. A Date drops microseconds. */
    endedAtKey: string;
    /** The latest next attempt among the issue's open outbox rows. */
    outboxNextAttemptAt: Date | null;
  };
  type StaleCursor = { endedAtKey: string; issueId: string };

  /**
   * Open routine execution issues whose latest run ended, with no earlier
   * alert. Ordered by run end, then issue, for keyset paging. An issue with an
   * open outbox row stays a candidate, so it keeps a deadline while the
   * worker owns the row.
   */
  async function staleCandidatePage(scope: StaleScope | undefined, cursor: StaleCursor | null) {
    const terminal = sql.join([...TERMINAL_HEARTBEAT_RUN_STATUSES].map((status) => sql`${status}`), sql`, `);
    const causes = sql.join(ROUTINE_EXECUTION_ALERT_CAUSE_LIST.map((cause) => sql`${cause}`), sql`, `);
    const statuses = sql.join(OPEN_EXECUTION_STATUSES.map((status) => sql`${status}`), sql`, `);
    const rows = await db.execute(sql`
      select i.id::text as "issueId", i.company_id::text as "companyId", i.origin_id as "routineId",
        r.id::text as "runId", r.status as "runStatus", r.ended_at as "endedAt", r.ended_at::text as "endedAtKey",
        (select max(o.next_attempt_at) from run_disposition_outbox o
          where o.issue_id = i.id and o.state = 'open') as "outboxNextAttemptAt"
      from issues i
      cross join lateral (
        select hr.id, hr.status, coalesce(hr.finished_at, hr.updated_at) as ended_at
        from heartbeat_runs hr
        where hr.company_id = i.company_id and hr.context_snapshot ->> 'issueId' = i.id::text
        order by hr.created_at desc limit 1
      ) r
      where i.origin_kind = 'routine_execution'
        and i.status in (${statuses})
        and i.completed_at is null and i.cancelled_at is null and i.hidden_at is null
        and r.status in (${terminal})
        and not exists (select 1 from issue_recovery_actions a
          where a.source_issue_id = i.id and a.cause in (${causes}))
        ${scope?.issueId ? sql`and i.id = ${scope.issueId}::uuid` : sql``}
        ${scope?.companyId ? sql`and i.company_id = ${scope.companyId}::uuid` : sql``}
        ${cursor ? sql`and (r.ended_at, i.id) > (${cursor.endedAtKey}::timestamptz, ${cursor.issueId}::uuid)` : sql``}
      order by r.ended_at, i.id limit ${STALE_SWEEP_PAGE_SIZE}`,
    ) as unknown as Array<Omit<StaleCandidate, "endedAt" | "outboxNextAttemptAt">
      & { endedAt: Date | string; outboxNextAttemptAt: Date | string | null }>;
    return rows.map((row): StaleCandidate => ({
      ...row,
      endedAt: new Date(row.endedAt),
      outboxNextAttemptAt: row.outboxNextAttemptAt === null ? null : new Date(row.outboxNextAttemptAt),
    }));
  }

  /**
   * When a candidate may be alerted: one routine period after its run ended,
   * and not while the worker owns an open outbox row. A row overdue by more
   * than a claim lease is not being worked, so it stops holding the alert.
   */
  function staleDueAt(row: StaleCandidate, period: number) {
    const periodDue = row.endedAt.getTime() + period + 1;
    if (!row.outboxNextAttemptAt) return periodDue;
    return Math.max(periodDue, row.outboxNextAttemptAt.getTime() + DISPOSITION_CLAIM_LEASE_MS);
  }

  /** The period of each routine, read once per pass. */
  function stalePeriods(now: Date) {
    const periods = new Map<string, number>();
    return async (row: StaleCandidate) => {
      const key = `${row.companyId}:${row.routineId ?? ""}`;
      let period = periods.get(key);
      if (period === undefined) {
        period = row.routineId ? await routinePeriodMs(row.companyId, row.routineId, now) : STALE_EXECUTION_FALLBACK_GRACE_MS;
        periods.set(key, period);
      }
      return period;
    };
  }

  /**
   * One page of stale candidates with the time each one becomes due for an
   * alert. The worker keeps these as deadlines, so an idle instance runs no
   * query until a candidate is due or a run ends.
   */
  async function loadStaleExecutions(scope?: StaleScope, cursor?: string) {
    const rows = await staleCandidatePage(scope, cursor ? JSON.parse(cursor) as StaleCursor : null);
    const periodOf = stalePeriods(clock());
    const entries: Array<{ issueId: string; companyId: string; dueAt: Date }> = [];
    for (const row of rows) {
      entries.push({ issueId: row.issueId, companyId: row.companyId, dueAt: new Date(staleDueAt(row, await periodOf(row))) });
    }
    const last = rows.at(-1);
    return {
      rows: entries,
      cursor: rows.length < STALE_SWEEP_PAGE_SIZE || !last
        ? null : JSON.stringify({ endedAtKey: last.endedAtKey, issueId: last.issueId } satisfies StaleCursor),
    };
  }

  /**
   * Leg B. A routine execution issue still open while its latest run ended more
   * than one routine period ago gets one alert. This needs no outbox row, so it
   * also catches a process that died before it wrote one. `nextDueAt` is when
   * the next examined candidate that was not yet due becomes due.
   */
  async function sweepStaleExecutions(scope?: StaleScope): Promise<{ examined: number; alerted: number; nextDueAt: Date | null }> {
    const now = clock();
    const periodOf = stalePeriods(now);
    let examined = 0;
    let alerted = 0;
    let nextDueAt: number | null = null;
    let cursor: StaleCursor | null = null;
    for (let page = 0; page < STALE_SWEEP_MAX_PAGES; page++) {
      const rows = await staleCandidatePage(scope, cursor);
      for (const row of rows) {
        examined += 1;
        cursor = { endedAtKey: row.endedAtKey, issueId: row.issueId };
        const period = await periodOf(row);
        const dueAt = staleDueAt(row, period);
        if (now.getTime() < dueAt) {
          nextDueAt = nextDueAt === null ? dueAt : Math.min(nextDueAt, dueAt);
          continue;
        }
        const result = await raiseRoutineExecutionAlert(db, {
          companyId: row.companyId,
          issueId: row.issueId,
          cause: ROUTINE_EXECUTION_ALERT_CAUSES.stale,
          evidence: {
            runId: row.runId,
            runStatus: row.runStatus,
            runEndedAt: row.endedAt.toISOString(),
            periodMs: period,
          },
        });
        if (result.raised) alerted += 1;
      }
      if (rows.length < STALE_SWEEP_PAGE_SIZE) break;
    }
    return { examined, alerted, nextDueAt: nextDueAt === null ? null : new Date(nextDueAt) };
  }

  return { record, attempt, load, currentRow, loadStaleExecutions, sweepStaleExecutions, routinePeriodMs };
}
