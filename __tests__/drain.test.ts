import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

const state = vi.hoisted(() => ({
  waiting: 0,
  delayed: [] as { timestamp: number; delay: number }[],
  close: vi.fn(),
  lock: "OK" as string | null,
  reconcile: vi.fn(),
}));
vi.mock("@/lib/queue/dm-worker", () => ({ createDMWorker: () => ({ close: state.close }) }));
vi.mock("@/lib/queue/client", () => ({
  getDMQueue: () => ({
    getJobCounts: async () => ({ waiting: state.waiting, active: 0, prioritized: 0 }),
    getDelayed: async () => state.delayed,
  }),
  getRedisConnection: () => ({ set: async () => state.lock }),
}));
vi.mock("@/lib/ops/worker-health", () => ({ recordWorkerHeartbeat: async () => {} }));
vi.mock("@/lib/polling/comment-reconciler", () => ({ reconcileComments: state.reconcile }));
vi.mock("@/lib/automation/attach-next-reel", () => ({ attachPendingNextReels: async () => {} }));

import { drainQueue, pollIfDue } from "../lib/queue/drain";

describe("serverless drain", () => {
  beforeEach(() => {
    vi.useFakeTimers();
    Object.assign(state, { waiting: 0, delayed: [], lock: "OK" });
    state.close.mockClear();
    state.reconcile.mockClear();
  });
  afterEach(() => vi.useRealTimers());

  async function secondsUntilClosed() {
    const done = drainQueue();
    let seconds = 0;
    while (state.close.mock.calls.length === 0 && seconds < 100) {
      await vi.advanceTimersByTimeAsync(1_000);
      seconds += 1;
    }
    await done;
    return seconds;
  }

  it("exits quickly when there is nothing to do", async () => {
    expect(await secondsUntilClosed()).toBe(3);
  });

  it("waits for a delayed job that is due soon", async () => {
    state.delayed = [{ timestamp: Date.now(), delay: 20_000 }];
    expect(await secondsUntilClosed()).toBeGreaterThanOrEqual(20);
  });

  it("does not wait for far-off or stale delayed jobs", async () => {
    state.delayed = [
      { timestamp: Date.now(), delay: 300_000 },
      { timestamp: Date.now() - 600_000, delay: 300_000 },
    ];
    expect(await secondsUntilClosed()).toBe(3);
  });

  it("stops at the time budget while work keeps coming", async () => {
    state.waiting = 1;
    expect(await secondsUntilClosed()).toBe(45);
  });

  it("polls only when the interval lock is free", async () => {
    await pollIfDue();
    state.lock = null;
    await pollIfDue();
    expect(state.reconcile).toHaveBeenCalledTimes(1);
  });
});
