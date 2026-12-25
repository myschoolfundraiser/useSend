import { createRoute, z } from "@hono/zod-openapi";
import { db } from "~/server/db";
import type { PublicAPIApp } from "~/server/public-api/hono";
import { IdempotencyService } from "~/server/service/idempotency-service";
import { UnsendApiError } from "../../api-error";

const route = createRoute({
  method: "get",
  path: "/v1/email-receipts/by-key",
  request: {
    headers: z.object({
      "idempotency-key": z.string().min(1).max(256),
    }),
  },
  responses: {
    200: {
      description:
        "Look up a single email ID during the 24-hour idempotency window",
      content: {
        "application/json": { schema: z.object({ emailId: z.string() }) },
      },
    },
    404: {
      description:
        "No matching receipt. This does not establish whether mail was sent.",
    },
  },
});

export default function getEmailReceipt(app: PublicAPIApp) {
  app.openapi(route, async (c) => {
    c.header("Cache-Control", "private, no-store");
    const { id: teamId, apiKeyId, apiKey } = c.var.team;
    const key = c.req.valid("header")["idempotency-key"];
    // A lookup must never acquire a send lock, extend its TTL or submit mail.
    const result = await IdempotencyService.getResult(teamId, key);
    const ids = z
      .tuple([z.string().min(1).max(160)])
      .safeParse(result?.emailIds);
    const email =
      ids.success && apiKeyId
        ? await db.email.findFirst({
            where: {
              id: ids.data[0],
              teamId,
              apiId: apiKeyId,
              domainId: apiKey.domainId ?? undefined,
            },
            select: { id: true },
          })
        : null;
    if (!email) {
      throw new UnsendApiError({
        code: "NOT_FOUND",
        message: "Receipt unavailable",
      });
    }
    return c.json({ emailId: email.id }, 200);
  });
}
