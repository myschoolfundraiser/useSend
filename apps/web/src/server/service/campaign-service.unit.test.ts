import { beforeEach, describe, expect, it, vi } from "vitest";
import { createHash } from "crypto";
import { UnsubscribeReason } from "@prisma/client";

const { mockDb, mockTx, mockUpdateContactSubscription } = vi.hoisted(() => {
  const mockTx = {
    campaignEmail: {
      findUnique: vi.fn(),
      create: vi.fn(),
    },
    email: {
      findFirst: vi.fn(),
      create: vi.fn(),
      update: vi.fn(),
      updateMany: vi.fn(),
    },
    emailEvent: {
      create: vi.fn(),
    },
  };

  return {
    mockTx,
    mockDb: {
      // eslint-disable-next-line no-unused-vars -- tx names a TypeScript parameter in the callback type.
      $transaction: vi.fn(async (callback: (tx: typeof mockTx) => unknown) =>
        callback(mockTx),
      ),
      email: mockTx.email,
      campaignEmail: { findMany: vi.fn() },
      contactBook: { findUnique: vi.fn() },
      contact: {
        findMany: vi.fn(),
        findUnique: vi.fn(),
      },
      campaign: {
        findMany: vi.fn(),
        findUnique: vi.fn(),
        update: vi.fn(),
      },
    },
    mockUpdateContactSubscription: vi.fn(),
  };
});

const { mockQueueAdd, mockGetJob, batch, offerEmail, checkSuppression } =
  vi.hoisted(() => ({
    batch: { run: vi.fn() },
    offerEmail: vi.fn(),
    checkSuppression: vi.fn(),
    mockGetJob: vi.fn(),
    mockQueueAdd: vi.fn(),
  }));

vi.mock("~/server/db", () => ({
  db: mockDb,
}));

vi.mock("@usesend/email-editor/src/renderer", () => ({
  EmailRenderer: vi.fn(),
}));

vi.mock("~/env", () => ({
  env: {
    NEXTAUTH_SECRET: "test-secret",
  },
}));

vi.mock("~/server/service/contact-service", () => ({
  updateContactSubscription: mockUpdateContactSubscription,
}));

vi.mock("bullmq", () => ({
  Queue: class {
    add = mockQueueAdd;
    getJob = mockGetJob;
  },
  Worker: class {
    constructor(name: string, handler: typeof batch.run) {
      if (name === "campaign-batch") batch.run = handler;
    }
  },
}));

vi.mock("~/server/redis", () => ({
  getRedis: vi.fn(() => ({})),
  BULL_PREFIX: "test",
}));

vi.mock("~/server/service/email-queue-service", () => ({
  EmailQueueService: { queueEmail: offerEmail },
}));

vi.mock("~/server/queue/bullmq-context", () => ({
  createWorkerHandler: vi.fn((handler) => handler),
}));

vi.mock("~/server/service/suppression-service", () => ({
  SuppressionService: { checkMultipleEmails: checkSuppression },
}));

vi.mock("~/server/service/domain-service", () => ({
  validateApiKeyDomainAccess: vi.fn(),
  validateDomainFromEmail: async () => ({ id: 11, region: "us-west-2" }),
}));

vi.mock("~/server/logger/log", () => ({
  logger: {
    debug: vi.fn(),
    error: vi.fn(),
    info: vi.fn(),
    warn: vi.fn(),
  },
}));

import { CampaignSchedulerService } from "../jobs/campaign-scheduler-job";
import {
  resumeCampaign,
  recordCampaignContactFailure,
  subscribeContact,
  unsubscribeContact,
} from "~/server/service/campaign-service";

const input = {
  contact: {
    id: "contact_1",
    email: "alice@example.com",
  },
  campaign: {
    id: "campaign_1",
    from: "sender@example.com",
    subject: "Hello",
    html: "<p>Hello</p>",
    previewText: "Preview",
  },
  emailConfig: {
    replyTo: ["reply@example.com"],
    cc: [],
    bcc: [],
    teamId: 7,
    domainId: 11,
  },
  error: new Error("Queue for region ap-southeast-2 not found"),
};

describe("recordCampaignContactFailure", () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it("marks an existing campaign email as failed and records the error", async () => {
    mockTx.campaignEmail.findUnique.mockResolvedValue({ emailId: "email_1" });

    await recordCampaignContactFailure(input);

    expect(mockTx.email.create).not.toHaveBeenCalled();
    expect(mockTx.email.update).toHaveBeenCalledWith({
      where: { id: "email_1" },
      data: { latestStatus: "FAILED" },
    });
    expect(mockTx.emailEvent.create).toHaveBeenCalledWith({
      data: {
        emailId: "email_1",
        status: "FAILED",
        data: { error: "Queue for region ap-southeast-2 not found" },
        teamId: 7,
      },
    });
  });

  it("creates a failed email and campaign link when processing failed before persistence", async () => {
    mockTx.campaignEmail.findUnique.mockResolvedValue(null);
    mockTx.email.findFirst.mockResolvedValue(null);
    mockTx.email.create.mockResolvedValue({ id: "email_2" });

    await recordCampaignContactFailure(input);

    expect(mockTx.email.create).toHaveBeenCalledWith({
      data: expect.objectContaining({
        to: ["alice@example.com"],
        campaignId: "campaign_1",
        contactId: "contact_1",
        latestStatus: "FAILED",
      }),
      select: { id: true },
    });
    expect(mockTx.campaignEmail.create).toHaveBeenCalledWith({
      data: {
        campaignId: "campaign_1",
        contactId: "contact_1",
        emailId: "email_2",
      },
    });
    expect(mockTx.emailEvent.create).toHaveBeenCalledWith({
      data: expect.objectContaining({
        emailId: "email_2",
        status: "FAILED",
      }),
    });
  });

  it("reuses an email created before campaign linking failed", async () => {
    mockTx.campaignEmail.findUnique.mockResolvedValue(null);
    mockTx.email.findFirst.mockResolvedValue({ id: "email_3" });

    await recordCampaignContactFailure(input);

    expect(mockTx.email.create).not.toHaveBeenCalled();
    expect(mockTx.campaignEmail.create).toHaveBeenCalledWith({
      data: {
        campaignId: "campaign_1",
        contactId: "contact_1",
        emailId: "email_3",
      },
    });
    expect(mockTx.email.update).toHaveBeenCalledWith({
      where: { id: "email_3" },
      data: { latestStatus: "FAILED" },
    });
  });
});

it("wakes on resume, offers due batches and arms only the next deadline", async () => {
  mockQueueAdd.mockResolvedValue({});
  mockDb.campaign.findUnique.mockResolvedValue({ scheduledAt: null });
  await resumeCampaign({ campaignId: "campaign_1", teamId: 7 });
  expect(mockQueueAdd).toHaveBeenCalledWith(
    "wake",
    {},
    expect.not.objectContaining({ delay: expect.anything() }),
  );

  mockQueueAdd.mockClear();
  const now = Date.now();
  const ready = {
    id: "campaign_1",
    teamId: 7,
    scheduledAt: null,
    lastSentAt: null,
    batchWindowMinutes: 0,
  };
  mockDb.campaign.findMany.mockResolvedValue([
    ready,
    { ...ready, id: "later", scheduledAt: new Date(now + 120_000) },
    { ...ready, id: "paced", lastSentAt: new Date(now), batchWindowMinutes: 1 },
  ]);
  await CampaignSchedulerService.reconcile();
  expect(mockQueueAdd).toHaveBeenCalledTimes(2);
  expect(mockQueueAdd).toHaveBeenCalledWith(
    "campaign-campaign_1",
    { campaignId: "campaign_1", teamId: 7 },
    expect.objectContaining({
      jobId: "campaign-batch-campaign_1",
      attempts: 3,
      backoff: { type: "exponential", delay: 1000 },
    }),
  );
  expect(mockQueueAdd).toHaveBeenCalledWith(
    "wake",
    {},
    expect.objectContaining({
      jobId: `wake-${now + 60_000}`,
      delay: expect.any(Number),
    }),
  );

  mockQueueAdd.mockClear();
  mockDb.campaign.findMany.mockResolvedValue([]);
  await CampaignSchedulerService.reconcile();
  expect(mockQueueAdd).not.toHaveBeenCalled();

  const retry = vi.fn();
  mockGetJob.mockResolvedValueOnce({ isFailed: async () => true, retry });
  await resumeCampaign({ campaignId: "campaign_1", teamId: 7 });
  expect(mockGetJob).toHaveBeenLastCalledWith("campaign-batch-campaign_1");
  expect(retry).toHaveBeenCalledWith("failed", { resetAttemptsMade: true });
  expect(mockQueueAdd).not.toHaveBeenCalled();
});

it("reuses an unclaimed recipient after a queue outage and respects a later suppression", async () => {
  vi.clearAllMocks();
  const job = { data: { campaignId: input.campaign.id, teamId: 7 } };
  mockQueueAdd.mockResolvedValue({});
  mockDb.campaign.findUnique.mockResolvedValue({
    ...input.campaign,
    teamId: 7,
    domainId: 11,
    contactBookId: "book",
    status: "RUNNING",
  });
  mockDb.contact.findMany.mockResolvedValue([input.contact]);
  mockDb.campaignEmail.findMany.mockResolvedValue([
    { contactId: input.contact.id, emailId: "saved" },
  ]);
  mockDb.email.findFirst.mockResolvedValue({
    domainId: 11,
    from: input.campaign.from,
    to: [input.contact.email],
    cc: [],
    bcc: [],
  });
  checkSuppression.mockResolvedValue({});
  offerEmail.mockRejectedValueOnce(new Error("offline"));
  await expect(batch.run(job)).rejects.toThrow("offline");
  expect(mockDb.campaign.update).not.toHaveBeenCalled();

  await batch.run(job);
  expect(mockDb.email.findFirst).toHaveBeenCalledWith(
    expect.objectContaining({
      where: {
        id: "saved",
        teamId: 7,
        campaignId: input.campaign.id,
        contactId: input.contact.id,
        latestStatus: "QUEUED",
        submissionStartedAt: null,
        sesEmailId: null,
      },
    }),
  );
  expect(offerEmail).toHaveBeenLastCalledWith(
    "saved",
    7,
    "us-west-2",
    false,
    expect.any(String),
  );
  expect(mockDb.email.create).not.toHaveBeenCalled();
  expect(mockDb.campaign.update).toHaveBeenCalledOnce();

  checkSuppression.mockResolvedValue({ [input.contact.email]: true });
  mockTx.email.updateMany.mockResolvedValue({ count: 1 });
  await batch.run(job);
  expect(offerEmail).toHaveBeenCalledTimes(2);
  expect(mockTx.emailEvent.create).toHaveBeenCalledWith({
    data: { emailId: "saved", teamId: 7, status: "SUPPRESSED" },
  });
});

describe("campaign contact subscription changes", () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it("updates the contact through the webhook-emitting service on unsubscribe", async () => {
    const contact = {
      id: "contact_1",
      contactBookId: "book_1",
      email: "alice@example.com",
      subscribed: true,
    };
    const updatedContact = { ...contact, subscribed: false };
    mockDb.contact.findUnique.mockResolvedValue(contact);
    mockUpdateContactSubscription.mockResolvedValue(updatedContact);

    const result = await unsubscribeContact({
      contactId: "contact_1",
      campaignId: "campaign_1",
      reason: UnsubscribeReason.UNSUBSCRIBED,
    });

    expect(mockUpdateContactSubscription).toHaveBeenCalledWith({
      contactId: "contact_1",
      subscribed: false,
      unsubscribeReason: UnsubscribeReason.UNSUBSCRIBED,
    });
    expect(mockDb.campaign.update).toHaveBeenCalledWith({
      where: { id: "campaign_1" },
      data: { unsubscribed: { increment: 1 } },
    });
    expect(result).toBe(updatedContact);
  });

  it("updates the contact through the webhook-emitting service on re-subscribe", async () => {
    mockDb.contact.findUnique.mockResolvedValue({
      id: "contact_1",
      contactBookId: "book_1",
      email: "alice@example.com",
      subscribed: false,
    });
    const id = "contact_1-campaign_1";
    const hash = createHash("sha256").update(`${id}-test-secret`).digest("hex");

    await subscribeContact(id, hash);

    expect(mockUpdateContactSubscription).toHaveBeenCalledWith({
      contactId: "contact_1",
      subscribed: true,
      unsubscribeReason: null,
    });
    expect(mockDb.campaign.update).toHaveBeenCalledWith({
      where: { id: "campaign_1" },
      data: { unsubscribed: { decrement: 1 } },
    });
  });
});
