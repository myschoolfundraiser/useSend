import { createHash } from "node:crypto";
import { z } from "zod";
import { env } from "~/env";
import { getDomainIdentity } from "~/server/aws/ses";
import { createSecureHash, verifySecureHash } from "~/server/crypto";
import { db } from "~/server/db";
import { isSelfHosted } from "~/utils/common";

const settings = z.strictObject({
  teamName: z.string().trim().min(1).max(128),
  sender: z
    .string()
    .email()
    .max(254)
    .refine((value) => value === value.toLowerCase()),
  apiKey: z.string().regex(/^us_[A-Za-z0-9]{10}_[a-f0-9]{32}$/),
  configurationSet: z.string().regex(/^[A-Za-z0-9_-]{1,64}$/),
  eventTopicArn: z
    .string()
    .regex(/^arn:aws:sns:[a-z0-9-]+:[0-9]{12}:[A-Za-z0-9_-]+$/),
  callbackUrl: z
    .string()
    .url()
    .refine((value) => URL.parse(value)?.protocol === "https:"),
  sendingRate: z.number().int().min(1).max(50).default(1),
  inbound: z
    .strictObject({
      bucket: z.string().regex(/^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$/),
      prefix: z.string().regex(/^(?:[A-Za-z0-9_-]{1,64}\/){1,3}$/),
    })
    .optional(),
});

const shared = settings.omit({ teamName: true }).extend({
  schoolId: z.string().regex(/^school-[a-f0-9]{32}$/),
  schoolOrigin: z
    .string()
    .url()
    .refine(
      (value) =>
        value.startsWith("https://") && URL.parse(value)?.origin === value,
    ),
  inbound: settings.shape.inbound.unwrap(),
});
type Mailbox = z.infer<typeof settings> & {
  schoolId?: string;
  schoolOrigin?: string;
};

export function readMailboxes(raw = env.SELF_HOSTED_MAIL_BOOTSTRAP): Mailbox[] {
  if (!raw) return [];
  try {
    const json = JSON.parse(raw);
    const single = settings.safeParse(json);
    if (single.success) return [single.data];
    const { mailboxes } = z
      .strictObject({ mailboxes: z.array(shared).min(1).max(50) })
      .parse(json);
    const first = mailboxes[0]!;
    const seen = new Set<string>();
    return mailboxes.map((m) => {
      if (
        m.configurationSet !== first.configurationSet ||
        m.eventTopicArn !== first.eventTopicArn ||
        m.callbackUrl !== first.callbackUrl ||
        m.sendingRate !== first.sendingRate
      )
        throw Error();
      for (const id of [
        m.schoolId,
        m.schoolOrigin,
        m.sender.split("@")[1]!,
        m.apiKey.split("_")[1]!,
        m.apiKey.split("_")[2]!,
      ]) {
        if (seen.has(id)) throw Error();
        seen.add(id);
      }
      if (
        mailboxes.some(
          (other) =>
            other !== m &&
            other.inbound.bucket === m.inbound.bucket &&
            other.inbound.prefix.startsWith(m.inbound.prefix),
        )
      )
        throw Error();
      const binding = createHash("sha256")
        .update(
          JSON.stringify([
            m.schoolId,
            m.schoolOrigin,
            m.sender,
            m.inbound.bucket,
            m.inbound.prefix,
          ]),
        )
        .digest("hex");
      return { ...m, teamName: "msf-" + binding };
    });
  } catch {
    throw new Error("Invalid self-hosted mail bootstrap configuration");
  }
}
export function readSelfHostedMailSettings(
  raw = env.SELF_HOSTED_MAIL_BOOTSTRAP,
  origin?: string,
) {
  return readMailboxes(raw).find(
    (m) => !m.schoolId || m.schoolOrigin === origin,
  );
}

export async function bootstrapSelfHostedMail(
  raw = env.SELF_HOSTED_MAIL_BOOTSTRAP,
  lookup = getDomainIdentity,
) {
  if (!raw) return;
  if (!isSelfHosted())
    throw new Error("Mail bootstrap is available for self-hosted deployments");
  const boxes = readMailboxes(raw);
  const {
    configurationSet,
    eventTopicArn,
    callbackUrl,
    sendingRate,
    schoolId,
  } = boxes[0]!;
  const marker = schoolId ? "msf-shared-v1" : "bootstrap";
  const region = env.AWS_DEFAULT_REGION;
  if (eventTopicArn.split(":")[3] !== region)
    throw new Error("Self-hosted mail event topic is in another region");

  return db.$transaction(
    async (tx) => {
      await tx.$executeRaw`select pg_advisory_xact_lock(53328, 1)`;
      const [domains, teams, keys, configSets] = await Promise.all([
        tx.domain.findMany({
          select: {
            id: true,
            name: true,
            region: true,
            teamId: true,
            externalSesIdentity: true,
          },
          take: boxes.length + 1,
        }),
        tx.team.findMany({
          select: { id: true, name: true },
          take: boxes.length + 1,
        }),
        tx.apiKey.findMany({
          where: { permission: "SENDING" },
          take: boxes.length + 1,
        }),
        tx.sesSetting.findMany({ take: boxes.length + 1 }),
      ]);
      const [setting] = configSets;
      const mismatch = () =>
        new Error(
          "Self-hosted mail setup is already bound to another configuration",
        );
      if (
        domains.length !== teams.length ||
        keys.length !== teams.length ||
        teams.length > boxes.length ||
        teams.some((t) => !boxes.some((m) => m.teamName === t.name)) ||
        new Set(teams.map((t) => t.name)).size !== teams.length ||
        Boolean(teams.length) !== Boolean(setting) ||
        configSets.length > 1 ||
        (setting &&
          (setting.idPrefix !== marker ||
            setting.region !== region ||
            setting.configGeneral !== configurationSet ||
            setting.topicArn !== eventTopicArn ||
            setting.callbackUrl !== callbackUrl ||
            setting.sesEmailRateLimit !== sendingRate))
      )
        throw mismatch();
      for (const { apiKey, sender, teamName } of boxes) {
        const domain = sender.split("@")[1]!;
        const [, clientId, secret] = apiKey.split("_");
        if (!clientId || !secret) throw mismatch();
        const existing = teams.find((t) => t.name === teamName);
        if (existing) {
          const saved = domains.find((d) => d.teamId === existing.id);
          const key = keys.find((k) => k.teamId === existing.id);
          if (
            !saved ||
            saved.name !== domain ||
            saved.region !== region ||
            !saved.externalSesIdentity ||
            !key ||
            key.domainId !== saved.id ||
            key.clientId !== clientId ||
            !(await verifySecureHash(secret, key.tokenHash))
          )
            throw mismatch();
          continue;
        }
        const identity = await lookup(domain, region);
        if (
          identity.IdentityType !== "DOMAIN" ||
          !identity.VerifiedForSendingStatus ||
          identity.DkimAttributes?.Status !== "SUCCESS"
        )
          throw new Error(
            "Self-hosted mail sending identity is pending verification",
          );

        const team = await tx.team.create({
          data: { name: teamName, isVerified: true, freePlanAllowed: true },
        });
        const identityRow = await tx.domain.create({
          data: {
            name: domain,
            region,
            teamId: team.id,
            status: "SUCCESS",
            externalSesIdentity: true,
            publicKey: "",
            dkimStatus: "SUCCESS",
            dkimSelector: null,
          },
        });
        await tx.apiKey.create({
          data: {
            name: "Self-hosted mail sending",
            permission: "SENDING",
            teamId: team.id,
            domainId: identityRow.id,
            clientId,
            tokenHash: await createSecureHash(secret),
            partialToken: apiKey.slice(0, 6) + "..." + apiKey.slice(-3),
          },
        });
      }
      if (!setting)
        await tx.sesSetting.create({
          data: {
            region,
            idPrefix: marker,
            topic: eventTopicArn.split(":").at(-1)!,
            topicArn: eventTopicArn,
            callbackUrl,
            configGeneral: configurationSet,
            sesEmailRateLimit: sendingRate,
          },
        });
    },
    { timeout: schoolId ? 120_000 : 10_000 },
  );
}
