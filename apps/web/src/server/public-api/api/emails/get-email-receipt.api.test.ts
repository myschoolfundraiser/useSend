import { expect, it, vi } from "vitest";
import { getApp } from "~/server/public-api/hono";
import getEmailReceipt from "./get-email-receipt";

const { getResult, findFirst } = vi.hoisted(() => ({
  getResult: vi.fn(),
  findFirst: vi.fn(),
}));
vi.mock("~/server/public-api/auth", () => ({
  getTeamFromToken: async () => ({
    id: 4,
    apiKeyId: 11,
    apiKey: { domainId: 8 },
  }),
}));
vi.mock("~/utils/common", () => ({ isSelfHosted: () => true }));
vi.mock("~/server/service/idempotency-service", () => ({
  IdempotencyService: { getResult },
}));
vi.mock("~/server/db", () => ({ db: { email: { findFirst } } }));

it("returns only the sending key's scoped email ID without replaying a send", async () => {
  const app = getApp();
  getEmailReceipt(app);
  const read = (key = "one") =>
    app.request("http://localhost/api/v1/email-receipts/by-key", {
      headers: { Authorization: "Bearer test", "Idempotency-Key": key },
    });
  getResult.mockResolvedValue({ emailIds: ["msg_1"] });
  findFirst.mockResolvedValueOnce({ id: "msg_1" });
  const result = await read();
  expect(result.status).toBe(200);
  expect(result.headers.get("cache-control")).toContain("no-store");
  expect(await result.json()).toEqual({ emailId: "msg_1" });
  expect(getResult).toHaveBeenCalledWith(4, "one");
  expect(findFirst).toHaveBeenCalledWith({
    where: { id: "msg_1", teamId: 4, apiId: 11, domainId: 8 },
    select: { id: true },
  });
  findFirst.mockResolvedValueOnce(null);
  expect((await read("other-key")).status).toBe(404);
  getResult
    .mockResolvedValueOnce(null)
    .mockResolvedValueOnce({ emailIds: ["a", "b"] });
  expect((await read("expired")).status).toBe(404);
  expect((await read("batch")).status).toBe(404);
  expect(findFirst).toHaveBeenCalledTimes(2);
});
