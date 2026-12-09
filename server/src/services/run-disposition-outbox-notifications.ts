// Public delivery notification observers only see settled work. The coordinator
// uses the lower-level lifecycle subscription to also fence in-flight writes.
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";

export type RunDispositionOutboxScope = { issueId?: string; companyId?: string };

export function notifyRunDispositionOutbox(tx: object, issueId?: string, companyId?: string) {
  return notifyDeliveryWork(tx, DELIVERY_QUEUES.runDispositionOutbox,
    issueId || companyId ? JSON.stringify({ issueId, companyId } satisfies RunDispositionOutboxScope) : "*");
}
