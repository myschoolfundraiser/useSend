import { createHash } from "node:crypto";
import {
  DeleteObjectCommand,
  GetObjectCommand,
  S3Client,
} from "@aws-sdk/client-s3";
import { z } from "zod";
import { env } from "~/env";
import { getAwsCredentialOptions } from "~/server/aws/credentials";
import { db } from "~/server/db";
import { inboundThreadKeys } from "./mail-thread-keys";
import { readMailboxes } from "./self-hosted-mail-bootstrap";

const sizeLimit = 262_500;
const notice = z.object({
  notificationType: z.literal("Received"),
  mail: z.object({ messageId: z.string().regex(/^[A-Za-z0-9_-]{1,128}$/) }),
  receipt: z.object({
    recipients: z.array(z.string().max(254)).min(1).max(100),
    spamVerdict: z.object({ status: z.string() }),
    virusVerdict: z.object({ status: z.string() }),
    dmarcVerdict: z.object({ status: z.string() }),
    action: z.object({
      type: z.literal("S3"),
      topicArn: z.string(),
      bucketName: z.string(),
      objectKey: z.string(),
    }),
  }),
});

// Call only after verifying the SNS signature and topic.
export async function receiveSelfHostedMail(
  message: unknown,
  topic: string,
  config:
    | ReturnType<typeof readMailboxes>[number]
    | ReturnType<typeof readMailboxes> = readMailboxes(),
  createClient = () =>
    new S3Client({
      region: env.AWS_DEFAULT_REGION,
      ...getAwsCredentialOptions(),
    }),
) {
  const result = notice.safeParse(message);
  if (!result.success) return;
  const { mail, receipt } = result.data;
  const boxes = Array.isArray(config) ? config : [config];
  const matches = boxes.filter((m) =>
    receipt.recipients.some((r) => r.toLowerCase() === m.sender),
  );
  const settings = matches[0];
  if (
    matches.length !== 1 ||
    !settings?.inbound ||
    settings.eventTopicArn !== topic
  )
    return;
  const { action } = receipt;
  if (
    action.topicArn !== topic ||
    action.bucketName !== settings.inbound.bucket ||
    action.objectKey !== settings.inbound.prefix + mail.messageId ||
    !receipt.recipients.some(
      (recipient) => recipient.toLowerCase() === settings.sender,
    )
  )
    return;

  const binding = await db.domain.findFirst({
    where: {
      name: settings.sender.split("@")[1],
      ...(settings.schoolId ? { team: { name: settings.teamName } } : {}),
      status: "SUCCESS",
      externalSesIdentity: true,
    },
    select: { id: true, teamId: true },
  });
  if (!binding) throw new Error("Inbound mail domain is unavailable");

  const s3 = createClient();
  const object = {
    Bucket: action.bucketName,
    Key: action.objectKey,
    ExpectedBucketOwner: topic.split(":")[4],
  };
  try {
    if (
      receipt.spamVerdict.status === "PASS" &&
      receipt.virusVerdict.status === "PASS" &&
      receipt.dmarcVerdict.status === "PASS"
    ) {
      const existing = await db.inboundMail.findUnique({
        where: {
          domainId_sesMessageId: {
            domainId: binding.id,
            sesMessageId: mail.messageId,
          },
        },
        select: { domainId: true },
      });
      if (!existing) {
        const { Body, ContentLength } = await s3.send(
          new GetObjectCommand({ ...object, Range: "bytes=0-" + sizeLimit }),
          { abortSignal: AbortSignal.timeout(8000) },
        );
        if (!Body) return;
        if ((ContentLength ?? 0) > sizeLimit) {
          if ("destroy" in Body) Body.destroy();
          else if ("cancel" in Body) await Body.cancel();
        } else {
          const mime = await Body.transformToByteArray();
          if (mime.length && mime.length <= sizeLimit)
            await db.inboundMail.createMany({
              data: {
                teamId: binding.teamId,
                domainId: binding.id,
                sesMessageId: mail.messageId,
                recipient: settings.sender,
                mime: Uint8Array.from(mime),
                threadKeys: inboundThreadKeys(mail.messageId, mime),
              },
              skipDuplicates: true,
            });
        }
      }
    }
    await s3.send(new DeleteObjectCommand(object), {
      abortSignal: AbortSignal.timeout(8000),
    });
    // Report the persisted admission on both the first delivery and a retry.
    // Keep message identifiers and MIME inside this school's mail database.
    const [stored] = await db.$queryRaw<{ receivedAt: Date; bytes: number }[]>`
      SELECT "receivedAt", octet_length(mime) AS bytes FROM "InboundMail"
      WHERE "domainId" = ${binding.id} AND "sesMessageId" = ${mail.messageId}
        AND recipient = ${settings.sender}`;
    if (stored)
      return {
        ...stored,
        key: createHash("sha256")
          .update(JSON.stringify([binding.id, mail.messageId, settings.sender]))
          .digest("hex"),
      };
  } finally {
    s3.destroy();
  }
}
