import { installDatabaseWorkSignals } from "../../../packages/db/src/work-signals.js";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { STALE_EXECUTION_SWEEP_INTERVAL_MS } from "../services/run-disposition-outbox.js";
import { registerRunDispositionOutboxWork } from "../services/run-disposition-outbox-work.js";

let coordinator: ReturnType<typeof createDeliveryWorkCoordinator>;
let canRun = true;
const errors: unknown[] = [];
const row = (nextAttemptAt: Date) => ({ id: "row", companyId: "company", issueId: "issue", nextAttemptAt });

function fakeService(overrides: Record<string, unknown> = {}) {
  return {
    load: vi.fn(async (_scope?: unknown, _cursor?: string) => [] as ReturnType<typeof row>[]),
    attempt: vi.fn(async (_id: string) => ({ outcome: "resolved" }) as any),
    currentRow: vi.fn(async (_id: string) => null as any),
    sweepStaleExecutions: vi.fn(async () => ({ examined: 0, alerted: 0 })),
    ...overrides,
  };
}
const register = (service: ReturnType<typeof fakeService>) =>
  registerRunDispositionOutboxWork(coordinator, service as any, () => canRun);

beforeEach(() => {
  vi.useFakeTimers(); canRun = true; errors.length = 0;
  const owner = installDatabaseWorkSignals({ execute: vi.fn(async () => []), transaction: vi.fn(async () => undefined) });
  coordinator = createDeliveryWorkCoordinator({ owner, canRun: () => canRun, canReconcile: () => true,
    onError: error => errors.push(error) });
});
afterEach(async () => { await coordinator.stop(); vi.useRealTimers(); });

it("sweeps for stale executions at startup and re-arms the sweep", async () => {
  const service = fakeService();
  await register(service).ready;
  expect(service.load).toHaveBeenCalledExactlyOnceWith(undefined, undefined);
  expect(service.sweepStaleExecutions).toHaveBeenCalledOnce();
  expect(coordinator.nextWakeAt()).toBe(Date.now() + STALE_EXECUTION_SWEEP_INTERVAL_MS);
  await vi.advanceTimersByTimeAsync(STALE_EXECUTION_SWEEP_INTERVAL_MS);
  expect(service.sweepStaleExecutions).toHaveBeenCalledTimes(2);
  expect(service.load).toHaveBeenCalledOnce();
  expect(errors).toEqual([]);
});

it("attempts an outbox row at its saved time and follows the retry time it returns", async () => {
  const first = new Date(Date.now() + 5_000);
  const second = new Date(Date.now() + 20_000);
  const service = fakeService({
    load: vi.fn(async () => [row(first)]),
    attempt: vi.fn(async () => ({ outcome: "retry", row: row(second) }) as any)
      .mockResolvedValueOnce({ outcome: "retry", row: row(second) })
      .mockResolvedValueOnce({ outcome: "resolved" }),
  });
  await register(service).ready;
  expect(service.attempt).not.toHaveBeenCalled();
  await vi.advanceTimersByTimeAsync(4_999); expect(service.attempt).not.toHaveBeenCalled();
  await vi.advanceTimersByTimeAsync(1); expect(service.attempt).toHaveBeenCalledOnce();
  await vi.advanceTimersByTimeAsync(14_999); expect(service.attempt).toHaveBeenCalledOnce();
  await vi.advanceTimersByTimeAsync(1); expect(service.attempt).toHaveBeenCalledTimes(2);
  await vi.advanceTimersByTimeAsync(60_000); expect(service.attempt).toHaveBeenCalledTimes(2);
  expect(errors).toEqual([]);
});

it("follows the saved time when another worker holds the row", async () => {
  const held = new Date(Date.now() + 120_000);
  const service = fakeService({
    load: vi.fn(async () => [row(new Date())]),
    attempt: vi.fn(async () => ({ outcome: "not_claimed" }) as any),
    currentRow: vi.fn(async () => ({ state: "open", nextAttemptAt: held })),
  });
  await register(service).ready;
  expect(service.attempt).toHaveBeenCalledOnce();
  await vi.advanceTimersByTimeAsync(119_000); expect(service.attempt).toHaveBeenCalledOnce();
  await vi.advanceTimersByTimeAsync(1_000); expect(service.attempt).toHaveBeenCalledTimes(2);
});

it("does no owner work while the instance cannot run", async () => {
  canRun = false;
  const service = fakeService({ load: vi.fn(async () => [row(new Date())]) });
  await register(service).ready;
  await vi.advanceTimersByTimeAsync(20 * 60_000);
  expect(service.load).not.toHaveBeenCalled();
  expect(service.attempt).not.toHaveBeenCalled();
  expect(service.sweepStaleExecutions).not.toHaveBeenCalled();
});
