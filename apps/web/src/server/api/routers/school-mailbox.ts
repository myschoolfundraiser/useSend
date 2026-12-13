import { TRPCError } from "@trpc/server";
import { z } from "zod";
import { EmailRenderer } from "@usesend/email-editor/src/renderer";
import type { EmailStatus } from "@prisma/client";
import { createTRPCRouter, teamProcedure } from "~/server/api/trpc";
import {
  inboundPreview,
  readInboundMessage,
} from "~/server/service/inbound-reply";
import { inboundReplyDocument } from "~/server/service/inbound-reply-document";
import { readSelfHostedMailSettings } from "~/server/service/self-hosted-mail-bootstrap";
import { sendEmail } from "~/server/service/email-service";
import { IdempotencyService } from "~/server/service/idempotency-service";
import { db } from "~/server/db";
import {
  listSchoolInboxConversations,
  readSchoolMailThread,
  schoolInboundScope,
  schoolSentScope,
  type SchoolMailbox,
} from "~/server/service/school-mail-thread";

const messageId = z.string().regex(/^[A-Za-z0-9_-]{1,128}$/);
const pageSize = 25;
const previewBytes = 8192;
const draft = z.object({
  text: z.string().trim().min(1).max(20_000),
  content: inboundReplyDocument,
  requestId: z.string().uuid(),
});

type MailRow = { id: string; date: Date };
type InboxRow = MailRow & {
  sample: Uint8Array;
  truncated: boolean;
  unread: boolean;
};
type SentRow = MailRow & { to: string[]; subject: string; status: EmailStatus };

const schoolMailbox = teamProcedure.use(async ({ ctx, next }) => {
  if (!ctx.session.schoolDashboardOrigin) {
    throw new TRPCError({ code: "NOT_FOUND" });
  }
  const settings = readSelfHostedMailSettings(
    undefined,
    ctx.session.schoolDashboardOrigin,
  );
  if (!settings) throw new TRPCError({ code: "NOT_FOUND" });
  const domain = await db.domain.findFirst({
    where: {
      teamId: ctx.team.id,
      externalSesIdentity: true,
      name: settings.sender.split("@")[1],
    },
    select: { id: true },
  });
  if (!domain) throw new TRPCError({ code: "NOT_FOUND" });
  return next({
    ctx: {
      mailbox: {
        teamId: ctx.team.id,
        recipient: settings.sender,
        domainId: domain.id,
      },
    },
  });
});

async function readMessage(mailbox: SchoolMailbox, sesMessageId: string) {
  const message = await db.inboundMail.findFirst({
    where: { ...mailbox, sesMessageId },
    select: { mime: true, receivedAt: true, readAt: true },
  });
  if (!message) throw new TRPCError({ code: "NOT_FOUND" });
  return {
    receivedAt: message.receivedAt,
    unread: message.readAt === null,
    ...(await readInboundMessage(message.mime)),
  };
}

function queueSchoolMessage(
  mailbox: SchoolMailbox,
  input: z.output<typeof draft>,
  envelope: {
    to: string;
    subject: string;
    headers?: Record<string, string>;
    inboundReplyToId?: string;
  },
  kind: "reply" | "compose",
) {
  const outgoing = {
    ...envelope,
    teamId: mailbox.teamId,
    from: mailbox.recipient,
    replyTo: mailbox.recipient,
    text: input.text,
  };
  return IdempotencyService.withIdempotency({
    teamId: mailbox.teamId,
    idemKey: `school-${kind}:${input.requestId}`,
    payload: { ...outgoing, content: input.content },
    operation: async () => {
      const html = await new EmailRenderer(input.content).render();
      return { id: (await sendEmail({ ...outgoing, html })).id };
    },
    extractEmailIds: ({ id }) => [id],
    formatCachedResponse: ([id]) => ({ id: id! }),
    logContext: `school mail ${kind}`,
  });
}

export const schoolMailboxRouter = createTRPCRouter({
  list: schoolMailbox
    .input(
      z.object({
        folder: z.enum(["inbox", "sent"]),
        page: z.number().int().min(1).max(1000),
      }),
    )
    .query(async ({ ctx: { mailbox }, input }) => {
      const offset = (input.page - 1) * pageSize;
      if (input.folder === "inbox") {
        const conversations = await listSchoolInboxConversations(
          mailbox,
          offset,
          pageSize + 1,
        );
        const page = conversations.slice(0, pageSize);
        const latestIds = new Set(page.map(({ id }) => id));
        const receipts =
          page.length === 0
            ? []
            : await db.$queryRaw<InboxRow[]>`
          SELECT "sesMessageId" AS id, "receivedAt" AS date, "readAt" IS NULL AS unread,
            substring(mime from 1 for ${previewBytes}::int) AS sample,
            octet_length(mime) > ${previewBytes} AS truncated
          FROM "InboundMail"
          WHERE ${schoolInboundScope(mailbox)}
            AND "sesMessageId" = ANY(${page.flatMap(({ receivedIds }) => receivedIds)}::text[])
        `;
        const receiptsById = new Map(
          await Promise.all(
            receipts.map(async ({ id, date, sample, truncated, unread }) => {
              const latest = latestIds.has(id);
              let message = await readInboundMessage(sample, !latest);
              if (latest && !message.text && truncated) {
                const original = await db.inboundMail.findFirst({
                  where: { ...mailbox, sesMessageId: id },
                  select: { mime: true },
                });
                if (original) message = await readInboundMessage(original.mime);
              }
              return [
                id,
                {
                  id,
                  date,
                  from: message.from,
                  fromName: message.fromName,
                  subject: message.subject,
                  preview: latest ? inboundPreview(message.text) : "",
                  unread,
                },
              ] as const;
            }),
          ),
        );
        return {
          sender: mailbox.recipient,
          hasNext: conversations.length > pageSize,
          messages: page.flatMap(({ id, receivedIds, sentCount }) => {
            const latest = receiptsById.get(id);
            if (!latest) return [];
            const participants = new Map<string, string>();
            for (const receiptId of receivedIds) {
              const receipt = receiptsById.get(receiptId);
              if (!receipt) continue;
              const name = receipt.fromName || receipt.from || "Unknown sender";
              const key = (receipt.from ?? name).toLowerCase();
              if (!participants.has(key)) participants.set(key, name);
            }
            return [
              {
                ...latest,
                direction: "received" as const,
                participants: [
                  ...participants.values(),
                  ...(sentCount > 0 ? ["School"] : []),
                ],
                messageCount: receivedIds.length + sentCount,
              },
            ];
          }),
        };
      }

      const messages = await db.$queryRaw<SentRow[]>`
        SELECT id, "createdAt" AS date, subject, "to", "latestStatus" AS status
        FROM "Email"
        WHERE ${schoolSentScope(mailbox)}
        ORDER BY "createdAt" DESC, id
        LIMIT ${pageSize + 1} OFFSET ${offset}
      `;
      return {
        sender: mailbox.recipient,
        hasNext: messages.length > pageSize,
        messages: messages.slice(0, pageSize).map((message) => ({
          ...message,
          direction: "outgoing" as const,
        })),
      };
    }),
  thread: schoolMailbox
    .input(
      z.object({ id: messageId, direction: z.enum(["received", "outgoing"]) }),
    )
    .query(async ({ ctx: { mailbox }, input }) => {
      const messages = await readSchoolMailThread(
        mailbox,
        input.direction,
        input.id,
      );
      if (!messages) throw new TRPCError({ code: "NOT_FOUND" });
      return { messages, sender: mailbox.recipient };
    }),
  message: schoolMailbox.input(messageId).query(async ({ ctx, input }) => {
    const {
      receivedAt,
      unread,
      subject,
      from,
      fromName,
      replyTo,
      replySubject,
      text,
    } = await readMessage(ctx.mailbox, input);
    return {
      receivedAt,
      unread,
      subject,
      from,
      fromName,
      replyTo,
      replySubject,
      text,
      schoolAddress: ctx.mailbox.recipient,
    };
  }),
  markRead: schoolMailbox.input(messageId).mutation(async ({ ctx, input }) => {
    await db.inboundMail.updateMany({
      where: { ...ctx.mailbox, sesMessageId: input, readAt: null },
      data: { readAt: new Date() },
    });
  }),
  reply: schoolMailbox
    .input(draft.extend({ messageId }))
    .mutation(async ({ ctx: { mailbox }, input }) => {
      const message = await readMessage(mailbox, input.messageId);
      if (!message.replyTo)
        throw new TRPCError({
          code: "BAD_REQUEST",
          message: "This message has no single reply address.",
        });
      return queueSchoolMessage(
        mailbox,
        input,
        {
          to: message.replyTo,
          subject: message.replySubject,
          headers: message.headers,
          inboundReplyToId: input.messageId,
        },
        "reply",
      );
    }),
  compose: schoolMailbox
    .input(
      draft.extend({
        to: z.string().trim().max(254).email(),
        subject: z
          .string()
          .trim()
          .min(1)
          .max(496)
          .regex(/^[^\r\n\0]+$/),
      }),
    )
    .mutation(({ ctx: { mailbox }, input }) =>
      queueSchoolMessage(
        mailbox,
        input,
        { to: input.to, subject: input.subject },
        "compose",
      ),
    ),
});
