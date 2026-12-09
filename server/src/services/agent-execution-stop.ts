import { readProcessStartedAt } from "./hot-restart.js";
import { readLeaseReleaseDeferral } from "./environment-lease-release-deferral.js";
import { runUsedConversationAdapter } from "./conversation-continuation.js";
import { and, eq, gte, gt, inArray, isNotNull, isNull, ne, notInArray, or, sql } from "drizzle-orm";
import { environmentLeases, heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { hasNativeLocalProcessStop } from "./native-local-process-stop.js";
import { hasRemoteTerminationReceipt } from "./remote-execution-termination.js";
import { isCancelledNativeStartup } from "./cancelled-native-startup.js";

const TERMINAL_RUN_STATUSES = ["succeeded", "failed", "cancelled", "timed_out", "interrupted"] as const;
const SERVER_BOOT_AT = new Date();
const HOT_RESTART_PID_GRACE_MS = 60 * 60_000;
/**
 * A cancelled run with no process id and no live lease can only be waiting on
 * stop proof for a short while after it was cancelled. Once it finished longer
 * ago than this, it counts as stopped: otherwise months-old cancelled legacy
 * runs held an agent in `pausing` forever (#187).
 */
export const UNPROVEN_STOP_GRACE_MS = 15 * 60_000;

export type AgentExecutionStopOptions = {
  /** Overrides server boot cutoff for deterministic tests. */
  bootAt?: Date;
  /** Overrides the current time for deterministic tests. */
  now?: Date;
};

/** Cancellation changes admission. Process and lease evidence controls cleanup. */
export async function agentExecutionsHaveStopped(
  db: Db,
  agentIds: string[],
  options?: AgentExecutionStopOptions,
) {
  return (await agentExecutionStopBlocker(db, agentIds, options)) === null;
}

export async function agentExecutionStopBlocker(
  db: Db,
  agentIds: string[],
  options?: AgentExecutionStopOptions,
): Promise<string | null> {
  if (!agentIds.length) return null;
  const now = options?.now ?? new Date();
  const bootAt = options?.bootAt ?? SERVER_BOOT_AT;
  const pidCutoff = new Date(bootAt.getTime() - HOT_RESTART_PID_GRACE_MS);
  // Cancelled runs that finished before this have no stop proof left to wait for.
  const unprovenStopCutoff = new Date(Math.max(bootAt.getTime(), now.getTime() - UNPROVEN_STOP_GRACE_MS));

  // Fast fail: any non-terminal run immediately blocks stopping without loading
  // historical runs, leases, or finalization records.
  const [nonTerminal] = await db
    .select({ id: heartbeatRuns.id })
    .from(heartbeatRuns)
    .where(and(
      inArray(heartbeatRuns.agentId, agentIds),
      notInArray(heartbeatRuns.status, [...TERMINAL_RUN_STATUSES]),
    ))
    .limit(1);
  if (nonTerminal) return "run_not_terminal";

  const agentRunIdsSubquery = db
    .select({ id: heartbeatRuns.id })
    .from(heartbeatRuns)
    .where(inArray(heartbeatRuns.agentId, agentIds));
  const cancelledAgentRunIdsSubquery = db
    .select({ id: heartbeatRuns.id })
    .from(heartbeatRuns)
    .where(and(
      inArray(heartbeatRuns.agentId, agentIds),
      eq(heartbeatRuns.status, "cancelled"),
    ));

  // Fetch only leases that can actually block stopping: unreleased/failed/deferred
  // leases, or non-local leases attached to a cancelled run (for termination receipt checks).
  const leases = await db
    .select({
      id: environmentLeases.id,
      companyId: environmentLeases.companyId,
      heartbeatRunId: environmentLeases.heartbeatRunId,
      status: environmentLeases.status,
      releasedAt: environmentLeases.releasedAt,
      cleanupStatus: environmentLeases.cleanupStatus,
      provider: environmentLeases.provider,
      providerLeaseId: environmentLeases.providerLeaseId,
      metadata: environmentLeases.metadata,
    })
    .from(environmentLeases)
    .where(and(
      or(
        inArray(environmentLeases.heartbeatRunId, agentRunIdsSubquery),
        inArray(sql`${environmentLeases.metadata}->>'agentId'`, agentIds),
      ),
      or(
        isNull(environmentLeases.releasedAt),
        eq(environmentLeases.status, "active"),
        eq(environmentLeases.status, "pending_cleanup"),
        eq(environmentLeases.cleanupStatus, "failed"),
        and(
          isNotNull(environmentLeases.provider),
          ne(environmentLeases.provider, "local"),
          inArray(environmentLeases.heartbeatRunId, cancelledAgentRunIdsSubquery),
        ),
      ),
    ));

  const deferred = leases.find(lease => lease.status === "active" && readLeaseReleaseDeferral(lease.metadata));
  if (deferred) return `environment_lease_release_deferred:${readLeaseReleaseDeferral(deferred.metadata)!.reason}`;
  if (leases.some(lease => (!lease.releasedAt && !(lease.status === "retained" && lease.cleanupStatus === "success")) || lease.status === "pending_cleanup" || lease.cleanupStatus === "failed")) {
    return "environment_lease_unreleased";
  }

  // Only owned finalization coordinators can block stopping or need lease release.
  const abandoned = await db
    .select()
    .from(nativeRunFinalizations)
    .where(and(
      inArray(nativeRunFinalizations.runId, agentRunIdsSubquery),
      isNotNull(nativeRunFinalizations.leaseOwner),
    ));

  const abandonedByRunId = new Map(abandoned.map(row => [row.runId, row]));
  if (abandoned.length > 0) {
    const ownedStatusRows = await db
      .select({ id: heartbeatRuns.id, status: heartbeatRuns.status })
      .from(heartbeatRuns)
      .where(inArray(heartbeatRuns.id, [...abandonedByRunId.keys()]));
    const statusByRunId = new Map(ownedStatusRows.map(row => [row.id, row.status]));
    if (abandoned.some(row => !row.leaseExpiresAt || row.leaseExpiresAt > now || row.resultId ||
      statusByRunId.get(row.runId) !== "cancelled")) {
      return "native_finalization_owned";
    }
  }

  const absent = (pid: number) => {
    try { process.kill(pid, 0); return false; }
    catch (error) { return (error as NodeJS.ErrnoException).code === "ESRCH"; }
  };
  for (const coordinator of abandoned) {
    if (!coordinator.controllerPid || absent(coordinator.controllerPid)) continue;
    const observed = await readProcessStartedAt(coordinator.controllerPid).catch(() => null);
    if (!observed || !coordinator.controllerProcessStartedAt ||
        new Date(observed).getTime() === coordinator.controllerProcessStartedAt.getTime()) {
      return "native_controller_alive";
    }
  }

  const leasesByRunId = new Map<string, typeof leases>();
  const remoteLeaseRunIds: string[] = [];
  for (const lease of leases) {
    if (!lease.heartbeatRunId) continue;
    const list = leasesByRunId.get(lease.heartbeatRunId);
    if (list) list.push(lease);
    else leasesByRunId.set(lease.heartbeatRunId, [lease]);
    if (lease.provider && lease.provider !== "local") {
      remoteLeaseRunIds.push(lease.heartbeatRunId);
    }
  }

  // Load only narrow scalar columns for runs that could plausibly still hold
  // local/remote execution evidence. Never SELECT * across thousands of
  // historical runs (which pulls multi-MB context_snapshot / result_json blobs),
  // and skip ancient pre-boot terminal runs without live leases or PIDs.
  const candidateConditions = [
    gt(heartbeatRuns.controllerLeaseExpiresAt, now),
    and(
      or(isNotNull(heartbeatRuns.processPid), isNotNull(heartbeatRuns.processGroupId)),
      or(isNull(heartbeatRuns.finishedAt), gte(heartbeatRuns.finishedAt, pidCutoff)),
    ),
    and(
      eq(heartbeatRuns.status, "cancelled"),
      isNotNull(heartbeatRuns.startedAt),
      isNull(heartbeatRuns.processPid),
      isNull(heartbeatRuns.processGroupId),
      or(isNull(heartbeatRuns.finishedAt), gte(heartbeatRuns.finishedAt, unprovenStopCutoff)),
      or(
        eq(heartbeatRuns.runtimeMode, "native"),
        and(
          eq(heartbeatRuns.runtimeMode, "legacy"),
          sql`coalesce(${heartbeatRuns.resultJson}->'executionCancellation'->>'state', '') <> 'acknowledged'`,
        ),
      ),
    ),
  ];
  if (remoteLeaseRunIds.length > 0) {
    candidateConditions.push(inArray(heartbeatRuns.id, [...new Set(remoteLeaseRunIds)]));
  }
  if (abandonedByRunId.size > 0) {
    candidateConditions.push(inArray(heartbeatRuns.id, [...abandonedByRunId.keys()]));
  }

  const runs = await db
    .select({
      id: heartbeatRuns.id,
      companyId: heartbeatRuns.companyId,
      status: heartbeatRuns.status,
      runtimeMode: heartbeatRuns.runtimeMode,
      executionStage: heartbeatRuns.executionStage,
      processPid: heartbeatRuns.processPid,
      processGroupId: heartbeatRuns.processGroupId,
      processStartedAt: heartbeatRuns.processStartedAt,
      startedAt: heartbeatRuns.startedAt,
      finishedAt: heartbeatRuns.finishedAt,
      controllerLeaseExpiresAt: heartbeatRuns.controllerLeaseExpiresAt,
      executionCancellationState: sql<string | null>`${heartbeatRuns.resultJson}->'executionCancellation'->>'state'`,
    })
    .from(heartbeatRuns)
    .where(and(
      inArray(heartbeatRuns.agentId, agentIds),
      or(...candidateConditions),
    ));

  const loadFullRun = async (runId: string) =>
    db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)).then(rows => rows[0] ?? null);
  const loadCoordinator = async (runId: string) =>
    abandonedByRunId.get(runId) ??
    await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)).then(rows => rows[0]);

  for (const run of runs) {
    if (!(TERMINAL_RUN_STATUSES as readonly string[]).includes(run.status)) return "run_not_terminal";
    if (run.controllerLeaseExpiresAt && run.controllerLeaseExpiresAt > new Date()) return "run_controller_lease_held";
    const runLeases = leasesByRunId.get(run.id) ?? [];
    if (runLeases.some(lease => lease.provider && lease.provider !== "local")) {
      if (run.status === "cancelled" && !runLeases.every(hasRemoteTerminationReceipt)) return "remote_stop_unconfirmed";
      continue;
    }
    let processAlive = Boolean(run.processPid && !absent(run.processPid));
    let groupAlive = Boolean(run.processGroupId && !absent(-run.processGroupId));
    if (processAlive && run.processStartedAt) {
      const observed = await readProcessStartedAt(run.processPid!).catch(() => null);
      if (observed && new Date(observed).getTime() !== run.processStartedAt.getTime()) {
        processAlive = false;
        if (run.processGroupId === run.processPid) groupAlive = false;
      }
    }
    if (processAlive || groupAlive) return "run_process_alive";
    if (run.status !== "cancelled" || !run.startedAt) continue;
    if (run.finishedAt && run.finishedAt < unprovenStopCutoff && !run.processPid && !run.processGroupId) continue;

    if (run.runtimeMode === "native" && !run.processPid && !run.processGroupId) {
      if (await hasNativeLocalProcessStop(db, run.companyId, run.id)) continue;
      const [fullRun, coordinator] = await Promise.all([loadFullRun(run.id), loadCoordinator(run.id)]);
      if (!fullRun || !await isCancelledNativeStartup(db, fullRun, coordinator)) {
        return "native_stop_unproven";
      }
      continue;
    }
    if (run.runtimeMode === "legacy" && !run.processPid && !run.processGroupId &&
        run.executionCancellationState !== "acknowledged") {
      const [fullRun, coordinator] = await Promise.all([loadFullRun(run.id), loadCoordinator(run.id)]);
      if (!fullRun) continue;
      if (!(fullRun.executionStage === "settled" && !await runUsedConversationAdapter(db, fullRun)) &&
          !await isCancelledNativeStartup(db, fullRun, coordinator)) {
        return "legacy_stop_unproven";
      }
    }
  }
  // Release an expired owner only after its cancelled execution has stop proof.
  for (const coordinator of abandoned) {
    const [cleared] = await db.update(nativeRunFinalizations).set({ leaseOwner: null, leaseExpiresAt: null, updatedAt: now })
      .where(and(eq(nativeRunFinalizations.runId, coordinator.runId),
        eq(nativeRunFinalizations.leaseOwner, coordinator.leaseOwner!),
        sql`date_trunc('milliseconds', ${nativeRunFinalizations.leaseExpiresAt}) = ${coordinator.leaseExpiresAt!.toISOString()}::timestamptz`,
        eq(nativeRunFinalizations.controllerGeneration, coordinator.controllerGeneration),
        eq(nativeRunFinalizations.phase, coordinator.phase), isNull(nativeRunFinalizations.resultId)))
      .returning({ runId: nativeRunFinalizations.runId });
    if (!cleared) return "native_finalization_release_raced";
  }
  return null;
}
