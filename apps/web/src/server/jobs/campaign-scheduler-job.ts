import { Worker } from "bullmq";
import { createWorkerHandler } from "../queue/bullmq-context";
import {
  CAMPAIGN_SCHEDULER_QUEUE,
  DEFAULT_QUEUE_OPTIONS,
} from "../queue/queue-constants";
import { getRedis, BULL_PREFIX } from "../redis";
import { CampaignBatchService } from "../service/campaign-service";
import { db } from "../db";

export class CampaignSchedulerService {
  static worker = new Worker(
    CAMPAIGN_SCHEDULER_QUEUE,
    createWorkerHandler(() => CampaignSchedulerService.reconcile()),
    {
      connection: getRedis(),
      concurrency: 1,
      prefix: BULL_PREFIX,
      skipVersionCheck: true,
    },
  );

  static async reconcile() {
    const campaigns = await db.campaign.findMany({
      where: { status: { in: ["SCHEDULED", "RUNNING"] } },
      select: {
        id: true,
        teamId: true,
        scheduledAt: true,
        lastSentAt: true,
        batchWindowMinutes: true,
      },
    });

    let next = Infinity;
    for (const c of campaigns) {
      const due = CampaignBatchService.dueAt(c);
      if (due > Date.now()) {
        next = Math.min(next, due);
        continue;
      }
      await CampaignBatchService.queueBatch({
        campaignId: c.id,
        teamId: c.teamId,
      });
    }
    if (Number.isFinite(next)) await CampaignBatchService.wake(next);
  }

  static async start() {
    const queue = CampaignBatchService.schedulerQueue;
    // Recover a committed write whose process died before publishing its wake.
    await queue.upsertJobScheduler(
      "campaign-recovery",
      { every: 5 * 60_000 },
      { name: "recover", opts: DEFAULT_QUEUE_OPTIONS },
    );
    // BullMQ persists the old schedule across container replacements.
    await queue.removeRepeatable("tick", { every: 1500 }, "campaign-scheduler");
    await CampaignBatchService.wake();
  }
}
