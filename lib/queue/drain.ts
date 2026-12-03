/**
 * Serverless stand-in for worker/dm-worker.ts, for hosts that cannot keep a
 * process alive (Vercel). Runs the same BullMQ worker only while there is work,
 * then closes it. The webhook calls this for each event, and an external ping to
 * /api/cron/drain picks up delayed jobs and retries.
 */

import os from "node:os";
import { createDMWorker } from "@/lib/queue/dm-worker";
import { getDMQueue, getRedisConnection } from "@/lib/queue/client";
import { recordWorkerHeartbeat } from "@/lib/ops/worker-health";
import { reconcileComments } from "@/lib/polling/comment-reconciler";
import { attachPendingNextReels } from "@/lib/automation/attach-next-reel";

// Leaves headroom under the routes' 60 s maxDuration for jobs still sending.
const BUDGET_MS = 45_000;
const TICK_MS = 1_000;
const IDLE_TICKS_BEFORE_EXIT = 3;
// Wait for delayed jobs due this soon: the first follow re-check is 20 s.
const LOOK_AHEAD_MS = 25_000;
const POLL_LOCK_KEY = "drain:poll";
const POLL_EVERY_SECONDS = 5 * 60;

async function hasWork(): Promise<boolean> {
  const queue = getDMQueue();
  const counts = await queue.getJobCounts("waiting", "active", "prioritized");
  if (Object.values(counts).some((count) => count > 0)) return true;

  const now = Date.now();
  const delayed = await queue.getDelayed(0, 99);
  return delayed.some((job) => {
    const dueAt = job.timestamp + job.delay;
    return dueAt > now && dueAt <= now + LOOK_AHEAD_MS;
  });
}

export async function drainQueue(): Promise<void> {
  const startedAt = Date.now();
  await recordWorkerHeartbeat({
    pid: process.pid,
    hostname: os.hostname(),
    startedAt: new Date(startedAt).toISOString(),
  });

  const worker = createDMWorker();
  try {
    let idleTicks = 0;
    while (idleTicks < IDLE_TICKS_BEFORE_EXIT && Date.now() - startedAt < BUDGET_MS) {
      await new Promise((resolve) => setTimeout(resolve, TICK_MS));
      idleTicks = (await hasWork()) ? 0 : idleTicks + 1;
    }
  } finally {
    await worker.close();
  }
}

/** The long-running worker's polling safety net, at most once per interval. */
export async function pollIfDue(): Promise<void> {
  const due = await getRedisConnection().set(
    POLL_LOCK_KEY,
    "1",
    "EX",
    POLL_EVERY_SECONDS,
    "NX"
  );
  if (!due) return;

  try {
    await attachPendingNextReels();
    await reconcileComments();
  } catch (error) {
    const message = error instanceof Error ? error.message : "Unknown error";
    console.error("[Drain] Comment reconciliation failed:", message);
  }
}
