import { createHmac } from "node:crypto";
import { trustedDashboardSession } from "~/server/trusted-dashboard";
import { afterAll, describe, expect, it, vi } from "vitest";
import { env } from "~/env";
import { db } from "~/server/db";
import { getTeamAndApiKey } from "~/server/service/api-service";
import { bootstrapSelfHostedMail } from "~/server/service/self-hosted-mail-bootstrap";
import { readMailboxes } from "~/server/service/self-hosted-mail-bootstrap";
import { receiveSelfHostedMail } from "~/server/service/self-hosted-inbound-mail";
import { S3Client } from "@aws-sdk/client-s3";

vi.mock("~/utils/common", async (original) => ({
  ...(await original<typeof import("~/utils/common")>()),
  isSelfHosted: () => true,
}));

const fixture = {
  teamName: "Fixture mail",
  sender: "mail@tenant.example.test",
  apiKey: "us_Fixture012_" + "b".repeat(32),
  configurationSet: "tenant-fixture",
  eventTopicArn: `arn:aws:sns:${env.AWS_DEFAULT_REGION}:000000000000:tenant-fixture`,
  callbackUrl: "https://callback.example.test/api/ses_callback",
  inbound: { bucket: "fixture-inbound", prefix: "incoming/test/" },
};
// eslint-disable-next-line turbo/no-undeclared-env-vars -- Requires a disposable database.
const fixtureOnly = process.env.RUN_SELF_HOSTED_MAIL_INTEGRATION === "true";

(fixtureOnly ? describe : describe.skip)(
  "shared self-hosted mail setup",
  () => {
    afterAll(() => db.$disconnect());

    it("binds keys, signed origins, teams and inbound objects atomically", async () => {
      const lookup = vi.fn().mockResolvedValue({
        IdentityType: "DOMAIN",
        VerifiedForSendingStatus: true,
        DkimAttributes: { Status: "SUCCESS" },
      });

      const { teamName: _, ...rest } = fixture;
      const a = {
        ...rest,
        schoolId: "school-" + "a".repeat(32),
        schoolOrigin: "https://a.example.test",
      };
      const b = {
        ...a,
        schoolId: "school-" + "b".repeat(32),
        schoolOrigin: "https://b.example.test",
        sender: "mail@peer.example.test",
        apiKey: "us_Fixture013_" + "c".repeat(32),
        inbound: { ...a.inbound, prefix: "incoming/peer/" },
      };
      const raw = (...mailboxes: (typeof a)[]) => JSON.stringify({ mailboxes });
      for (const bad of [
        { apiKey: a.apiKey },
        { schoolOrigin: a.schoolOrigin },
        { sender: a.sender },
        { inbound: { ...a.inbound, prefix: a.inbound.prefix + "nested/" } },
      ]) {
        expect(() => readMailboxes(raw(a, { ...b, ...bad }))).toThrow(
          "Invalid",
        );
      }
      lookup
        .mockResolvedValueOnce({
          IdentityType: "DOMAIN",
          VerifiedForSendingStatus: true,
          DkimAttributes: { Status: "SUCCESS" },
        })
        .mockResolvedValueOnce({ IdentityType: "DOMAIN" });
      await expect(bootstrapSelfHostedMail(raw(a, b), lookup)).rejects.toThrow(
        "pending",
      );
      expect(await db.team.count()).toBe(0);
      await bootstrapSelfHostedMail(raw(a), lookup);
      await bootstrapSelfHostedMail(raw(a, b), lookup);
      await bootstrapSelfHostedMail(raw(b, a), lookup);
      expect(await db.team.count()).toBe(2);
      expect(await db.sesSetting.count()).toBe(1);
      await expect(bootstrapSelfHostedMail(raw(a), lookup)).rejects.toThrow(
        "another configuration",
      );
      await expect(
        bootstrapSelfHostedMail(
          raw(a, { ...b, schoolOrigin: "https://changed.example.test" }),
          lookup,
        ),
      ).rejects.toThrow("another configuration");
      const first = await getTeamAndApiKey(a.apiKey);
      const second = await getTeamAndApiKey(b.apiKey);
      expect(first?.team?.id).toBeTruthy();
      expect(second?.team?.id).toBeTruthy();
      expect(first?.team?.id).not.toBe(second?.team?.id);
      Object.assign(env, {
        SELF_HOSTED_MAIL_BOOTSTRAP: raw(a, b),
        USESEND_TRUSTED_DASHBOARD: true,
        NEXT_PUBLIC_IS_CLOUD: false,
      });
      const session = (school: string, key: string) => {
        const payload = Buffer.from(
          JSON.stringify({
            school,
            expires: Math.floor(Date.now() / 1000) + 12,
          }),
        ).toString("base64url");
        const sig = createHmac("sha256", key)
          .update("usesend-trusted-dashboard/v1\n" + payload)
          .digest("base64url");
        return trustedDashboardSession(
          new Headers({ "x-usesend-dashboard-assertion": payload + "." + sig }),
        );
      };
      expect(await session(b.schoolOrigin, a.apiKey)).toBeNull();
      const va = await session(a.schoolOrigin, a.apiKey);
      const vb = await session(b.schoolOrigin, b.apiKey);
      expect(va?.user.id).toBeTruthy();
      expect(vb?.user.id).toBeTruthy();
      expect(va?.user.id).not.toBe(vb?.user.id);
      const domain = await db.domain.findFirstOrThrow({
        where: { name: "tenant.example.test" },
      });
      const pass = { status: "PASS" };
      const notice = {
        notificationType: "Received",
        mail: { messageId: "test-reply" },
        receipt: {
          recipients: [fixture.sender],
          spamVerdict: pass,
          virusVerdict: pass,
          dmarcVerdict: pass,
          action: {
            type: "S3",
            bucketName: fixture.inbound.bucket,
            objectKey: fixture.inbound.prefix + "test-reply",
            topicArn: fixture.eventTopicArn,
          },
        },
      };
      const mime = Buffer.from("From: sender@example.test\r\n\r\nFixture.");
      const s3 = new S3Client({});
      const operations = vi
        .spyOn(s3, "send")
        .mockImplementation(async (command) => {
          if (command.constructor.name === "GetObjectCommand")
            return {
              ContentLength: mime.length,
              Body: { transformToByteArray: async () => mime },
            };
          expect(command.constructor.name).toBe("DeleteObjectCommand");
          const match = await db.inboundMail.findUnique({
            where: {
              domainId_sesMessageId: {
                domainId: domain.id,
                sesMessageId: "test-reply",
              },
            },
          });
          expect(match?.recipient).toBe(fixture.sender);
          return {};
        });
      const config = readMailboxes(raw(a, b));
      const receive = (input: unknown) =>
        receiveSelfHostedMail(input, fixture.eventTopicArn, config, () => s3);
      await receive({
        ...notice,
        receipt: {
          ...notice.receipt,
          recipients: [a.sender, b.sender],
        },
      });
      await receive({
        ...notice,
        receipt: {
          ...notice.receipt,
          action: {
            ...notice.receipt.action,
            objectKey: "incoming/peer/test-reply",
          },
        },
      });
      expect(operations).not.toHaveBeenCalled();
      await receive(notice);
      await receive(notice);
      expect(operations).toHaveBeenCalledTimes(3);
      expect(await db.inboundMail.count()).toBe(1);
      expect(
        Buffer.from((await db.inboundMail.findFirstOrThrow()).mime),
      ).toEqual(mime);
    });
  },
);
vi.mock("~/env", async (original) => ({
  env: { ...(await original<typeof import("~/env")>()).env },
}));
