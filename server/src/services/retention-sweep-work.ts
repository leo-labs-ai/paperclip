import type { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import type { DeliveryQueue } from "./delivery-work-notifications.js";
import { isIdleTaskDrainActive, subscribeTaskDrainChanges, subscribeTaskDrainExpiry } from "./task-admission.js";

export function registerRetentionSweepWork(
  coordinator: ReturnType<typeof createDeliveryWorkCoordinator>,
  queue: DeliveryQueue,
  { bootDelayMs, intervalMs, runSweep }: {
    bootDelayMs: number;
    intervalMs: number;
    runSweep: () => Promise<unknown>;
  },
) {
  const startedAt = Date.now();
  let nextAt = startedAt + Math.min(bootDelayMs, intervalMs);
  const worker = coordinator.register(queue, {
    // A due sweep can recheck admission without opening a connection in standby.
    retryMs: bootDelayMs,
    pausePassiveMaintenance: true,
    hasPending: async () => false,
    nextRunAt: () => nextAt,
    async run() {
      if (Date.now() < nextAt) return;
      try {
        await runSweep();
      } finally {
        // Preserve the configured cadence without replaying missed sweeps.
        nextAt = startedAt + (Math.floor((Date.now() - startedAt) / intervalMs) + 1) * intervalMs;
      }
    },
    onStop() {
      unsubscribeDrainChanges();
      unsubscribeDrainExpiry();
    },
  });
  function wakeDueSweep() {
    if (!isIdleTaskDrainActive() && Date.now() >= nextAt) worker.wake();
  }
  const unsubscribeDrainChanges = subscribeTaskDrainChanges(wakeDueSweep);
  const unsubscribeDrainExpiry = subscribeTaskDrainExpiry(wakeDueSweep);
  return worker;
}
