import { NextRequest, NextResponse, after } from "next/server";
import { drainQueue, pollIfDue } from "@/lib/queue/drain";

export const maxDuration = 60;

/**
 * Sends delayed and retried DMs on serverless hosts. Call it every minute from
 * an external scheduler (Vercel's free crons only run once a day). Answers at
 * once and works afterwards, so schedulers with short timeouts do not fail.
 */
export async function GET(request: NextRequest) {
  const authHeader = request.headers.get("authorization");
  const cronSecret = process.env.CRON_SECRET || process.env.NEXTAUTH_SECRET;

  if (authHeader !== `Bearer ${cronSecret}`) {
    return NextResponse.json(
      { success: false, error: "Unauthorized" },
      { status: 401 }
    );
  }

  after(async () => {
    await pollIfDue();
    await drainQueue();
  });

  return NextResponse.json({ success: true });
}
