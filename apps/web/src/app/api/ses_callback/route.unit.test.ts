import { expect, it, vi } from "vitest";
const { queue, receive } = vi.hoisted(() => ({ queue: vi.fn(), receive: vi.fn() }));
vi.mock("~/env", () => ({ env: { NODE_ENV: "test" } }));
vi.mock("~/server/db", () => ({ db: {} }));
vi.mock("~/server/logger/log", () => ({ logger: { warn: vi.fn() } }));
vi.mock("~/server/aws/sns-message-validator", () => ({ verifySnsMessageSignature: async () => true }));
vi.mock("~/server/service/ses-settings-service", () => ({ SesSettingsService: {getTopicArns: async () => ["fixture"]} }));
vi.mock("~/server/service/self-hosted-inbound-mail", () => ({ receiveSelfHostedMail: receive }));
vi.mock("~/server/service/ses-hook-parser", () => ({ SesHookParser: { queue } }));
import { POST } from "./route";
function callback(notificationType: string) {
 return POST(new Request("https://example.test", {method:"POST",body:JSON.stringify({Type:"Notification",TopicArn:"fixture",MessageId:"one",Message:JSON.stringify({notificationType})})}));
}
it("only acknowledges a durable queue handoff",async()=>{
 queue.mockResolvedValueOnce(false).mockRejectedValueOnce(new Error()).mockResolvedValueOnce(true);
 for(const expected of [503,503,200]) expect((await callback("Delivery")).status).toBe(expected);
});
it("reports persisted admission and retries inbound errors",async()=>{
 const admission={key:"a".repeat(64),bytes:10,receivedAt:"2026-01-01T00:00:00Z"};
 receive.mockRejectedValueOnce(new Error()).mockResolvedValueOnce(admission);
 expect((await callback("Received")).status).toBe(503);
 expect(await (await callback("Received")).json()).toEqual({data:"Success",admission});
});
