import type { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "./delivery-work-notifications.js";
import type { RunDispositionOutboxScope } from "./run-disposition-outbox-notifications.js";
import { RUN_DISPOSITION_OUTBOX_PAGE_SIZE, type runDispositionOutboxService } from "./run-disposition-outbox.js";
import { registerScopedDeadlineWork } from "./scoped-deadline-work.js";

type Entry =
  | { id: string; companyId: string; dueAt: number; kind: "outbox"; rowId: string; issueId: string }
  | { id: string; companyId: string; dueAt: number; kind: "stale"; issueId: string };

type ScanProgress = { outboxCursor?: string; outboxDone?: boolean; staleCursor?: string; staleDone?: boolean };

/**
 * Drains `run_disposition_outbox` rows at their own `next_attempt_at`, and
 * alerts on execution issues that stayed open after their run ended. Startup
 * reconstructs both. Each stale candidate is a deadline at its run end plus
 * one routine period; a run that ends adds or refreshes its issue's candidate.
 * Nothing polls, so an idle instance with no due deadline runs no query.
 */
export function registerRunDispositionOutboxWork(
  coordinator: ReturnType<typeof createDeliveryWorkCoordinator>,
  service: ReturnType<typeof runDispositionOutboxService>,
  canRun: () => boolean,
) {
  const scans = new Map<string, ScanProgress>();
  const inScope = (entry: Entry, scope: RunDispositionOutboxScope) =>
    (!scope.issueId || entry.issueId === scope.issueId) && (!scope.companyId || entry.companyId === scope.companyId);
  return registerScopedDeadlineWork<Entry, RunDispositionOutboxScope>(coordinator, {
    queue: DELIVERY_QUEUES.runDispositionOutbox,
    decodeScope: hint => hint === "*" ? undefined : JSON.parse(hint) as RunDispositionOutboxScope,
    matches: (entry, scope) => !scope || (entry.kind === (scope.stale ? "stale" : "outbox") && inScope(entry, scope)),
    load: async scope => {
      const key = JSON.stringify(scope) ?? "*";
      const progress = scans.get(key) ?? {};
      const rows: Entry[] = [];
      if (!scope?.stale && !progress.outboxDone) {
        const page = await service.load(scope, progress.outboxCursor);
        rows.push(...page.map((row): Entry => ({
          id: `outbox:${row.id}`, kind: "outbox", rowId: row.id, companyId: row.companyId,
          issueId: row.issueId, dueAt: row.nextAttemptAt.getTime(),
        })));
        if (page.length < RUN_DISPOSITION_OUTBOX_PAGE_SIZE) progress.outboxDone = true;
        else progress.outboxCursor = page.at(-1)!.id;
      }
      if ((!scope || scope.stale) && !progress.staleDone) {
        const page = await service.loadStaleExecutions(scope, progress.staleCursor);
        rows.push(...page.rows.map((row): Entry => ({
          id: `stale:${row.issueId}`, kind: "stale", companyId: row.companyId,
          issueId: row.issueId, dueAt: row.dueAt.getTime(),
        })));
        if (page.cursor === null) progress.staleDone = true;
        else progress.staleCursor = page.cursor;
      }
      const complete = (Boolean(scope?.stale) || progress.outboxDone === true)
        && (Boolean(scope && !scope.stale) || progress.staleDone === true);
      if (complete) scans.delete(key); else scans.set(key, progress);
      return { rows, complete };
    },
    check: async entry => {
      if (entry.kind === "stale") {
        const result = await service.sweepStaleExecutions({ issueId: entry.issueId, companyId: entry.companyId });
        return result.nextDueAt ? { ...entry, dueAt: result.nextDueAt.getTime() } : null;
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
