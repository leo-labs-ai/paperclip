import type { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "./delivery-work-notifications.js";
import type { RunDispositionOutboxScope } from "./run-disposition-outbox-notifications.js";
import {
  RUN_DISPOSITION_OUTBOX_PAGE_SIZE,
  STALE_EXECUTION_SWEEP_INTERVAL_MS,
  type runDispositionOutboxService,
} from "./run-disposition-outbox.js";
import { registerScopedDeadlineWork } from "./scoped-deadline-work.js";

type Entry =
  | { id: string; companyId: string; dueAt: number; kind: "outbox"; rowId: string; issueId: string }
  | { id: string; companyId: string; dueAt: number; kind: "stale_sweep" };

const SWEEP_ENTRY_ID = "stale-execution-sweep";

/**
 * Drains `run_disposition_outbox` rows at their own `next_attempt_at`, and
 * sweeps for execution issues that stayed open after their run ended. The
 * sweep is one entry that re-arms itself, so it also runs on an instance that
 * saw no run finish since it started.
 */
export function registerRunDispositionOutboxWork(
  coordinator: ReturnType<typeof createDeliveryWorkCoordinator>,
  service: ReturnType<typeof runDispositionOutboxService>,
  canRun: () => boolean,
) {
  const cursors = new Map<string, string>();
  return registerScopedDeadlineWork<Entry, RunDispositionOutboxScope>(coordinator, {
    queue: DELIVERY_QUEUES.runDispositionOutbox,
    decodeScope: hint => hint === "*" ? undefined : JSON.parse(hint) as RunDispositionOutboxScope,
    matches: (entry, scope) => entry.kind === "stale_sweep"
      ? scope === undefined
      : (!scope?.issueId || entry.issueId === scope.issueId) && (!scope?.companyId || entry.companyId === scope.companyId),
    mergeEntry: (pending, loaded) => pending.kind === "stale_sweep" && loaded.kind === "stale_sweep" ? pending : loaded,
    load: async scope => {
      const key = JSON.stringify(scope) ?? "*";
      const rows = await service.load(scope, cursors.get(key));
      const complete = rows.length < RUN_DISPOSITION_OUTBOX_PAGE_SIZE;
      if (complete) cursors.delete(key); else cursors.set(key, rows.at(-1)!.id);
      const entries: Entry[] = rows.map(row => ({
        id: `outbox:${row.id}`, kind: "outbox", rowId: row.id, companyId: row.companyId,
        issueId: row.issueId, dueAt: row.nextAttemptAt.getTime(),
      }));
      if (!scope) entries.push({ id: SWEEP_ENTRY_ID, kind: "stale_sweep", companyId: "*", dueAt: Date.now() });
      return { rows: entries, complete };
    },
    check: async entry => {
      if (entry.kind === "stale_sweep") {
        await service.sweepStaleExecutions();
        return { ...entry, dueAt: Date.now() + STALE_EXECUTION_SWEEP_INTERVAL_MS };
      }
      const result = await service.attempt(entry.rowId);
      if (result.outcome === "retry") return { ...entry, dueAt: result.row.nextAttemptAt.getTime() };
      if (result.outcome !== "not_claimed") return null;
      // Another worker holds the row, or it is not due yet. Follow its saved time.
      const row = await service.currentRow(entry.rowId);
      return row?.state === "open" ? { ...entry, dueAt: row.nextAttemptAt.getTime() } : null;
    },
  }, canRun);
}
