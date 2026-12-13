import { createHmac, timingSafeEqual } from "node:crypto";
import type { Session } from "next-auth";
import { z } from "zod";
import { env } from "~/env";
import { db } from "~/server/db";
import { readMailboxes } from "~/server/service/self-hosted-mail-bootstrap";

const proof = z.strictObject({
  school: z.string().url().max(255),
  expires: z.number().int(),
});

export function readDashboardAssertion(
  header: string | null,
  key: string,
  now = Math.floor(Date.now() / 1000),
) {
  if (!header || !/^[A-Za-z0-9_-]{1,512}\.[A-Za-z0-9_-]{43}$/.test(header))
    return;
  const [payload, signature] = header.split(".") as [string, string];
  const expected = createHmac("sha256", key)
    .update("usesend-trusted-dashboard/v1\n" + payload)
    .digest();
  if (!timingSafeEqual(expected, Buffer.from(signature, "base64url"))) return;
  try {
    const result = proof.safeParse(
      JSON.parse(Buffer.from(payload, "base64url").toString()),
    );
    if (
      !result.success ||
      result.data.expires <= now ||
      result.data.expires > now + 15
    )
      return;
    const origin = new URL(result.data.school);
    if (origin.protocol !== "https:" || origin.origin !== result.data.school)
      return;
    return result.data;
  } catch {
    return;
  }
}

export async function trustedDashboardSession(
  headers: Pick<Headers, "get">,
): Promise<Session | null> {
  if (!env.USESEND_TRUSTED_DASHBOARD || env.NEXT_PUBLIC_IS_CLOUD) return null;
  const header = headers.get("x-usesend-dashboard-assertion");
  const settings = readMailboxes().find((m) => {
    const proof = readDashboardAssertion(header, m.apiKey);
    return proof && (!m.schoolId || proof.school === m.schoolOrigin);
  });
  if (!settings) return null;
  const assertion = readDashboardAssertion(header, settings.apiKey)!;
  const viewerEmail =
    (settings.schoolId ?? "managed-dashboard") + "@usesend.invalid";
  const domain = await db.domain.findUnique({
    where: { name: settings.sender.split("@")[1], externalSesIdentity: true },
    select: { teamId: true, team: { select: { name: true } } },
  });
  if (!domain || (settings.schoolId && domain.team.name !== settings.teamName))
    return null;

  // Each mailbox has one reserved member for the proxy. School user
  // identities, credentials and staff membership remain in the issuing app.
  const existing = await db.user.findUnique({
    where: { email: viewerEmail },
    select: { id: true },
  });
  const user =
    existing ??
    (await db.$transaction(async (tx) => {
      const created = await tx.user.createMany({
        data: { email: viewerEmail, name: "School staff", isBetaUser: true },
        skipDuplicates: true,
      });
      const saved = await tx.user.findUniqueOrThrow({
        where: { email: viewerEmail },
        select: { id: true },
      });
      if (created.count === 1)
        await tx.teamUser.create({
          data: { userId: saved.id, teamId: domain.teamId, role: "MEMBER" },
        });
      return saved;
    }));
  const memberships = await db.teamUser.findMany({
    where: { userId: user.id },
    select: { teamId: true, role: true },
    take: 2,
  });
  if (
    memberships.length !== 1 ||
    memberships[0]?.teamId !== domain.teamId ||
    memberships[0].role !== "MEMBER"
  )
    return null;

  const encodedName = headers.get("x-usesend-dashboard-name");
  const suppliedName =
    encodedName && /^[A-Za-z0-9_-]{1,640}$/.test(encodedName)
      ? Buffer.from(encodedName, "base64url").toString("utf8").trim()
      : "";
  return {
    expires: new Date(assertion.expires * 1000).toISOString(),
    schoolDashboardOrigin: assertion.school,
    schoolDashboardName:
      suppliedName ||
      domain.team.name
        .replace(/(?:^|-)([a-z])/g, (_, char) => " " + char.toUpperCase())
        .trim(),
    user: {
      id: user.id,
      name: "School staff",
      isAdmin: false,
      isBetaUser: true,
      isWaitlisted: false,
    },
  };
}
