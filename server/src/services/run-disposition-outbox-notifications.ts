// Public delivery notification observers only see settled work. The coordinator
// uses the lower-level lifecycle subscription to also fence in-flight writes.
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";

/** `stale` scopes the stale-execution check; other scopes reload outbox rows. */
export type RunDispositionOutboxScope = { issueId?: string; companyId?: string; stale?: true };

export function notifyRunDispositionOutbox(tx: object, issueId?: string, companyId?: string) {
  return notifyDeliveryWork(tx, DELIVERY_QUEUES.runDispositionOutbox,
    issueId || companyId ? JSON.stringify({ issueId, companyId } satisfies RunDispositionOutboxScope) : "*");
}

/** A run on this issue ended. Its routine execution issue may now go stale. */
export function notifyRunDispositionStaleCheck(tx: object, issueId: string, companyId: string) {
  return notifyDeliveryWork(tx, DELIVERY_QUEUES.runDispositionOutbox,
    JSON.stringify({ issueId, companyId, stale: true } satisfies RunDispositionOutboxScope));
}
