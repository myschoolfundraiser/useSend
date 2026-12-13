import { once } from "node:events";
import { createServer } from "node:http";
import { expect, it, vi } from "vitest";
import { sendRawEmail } from "./ses";

const { settings } = vi.hoisted(() => ({ settings: { AWS_SES_ENDPOINT: "" } }));
vi.mock("~/env", () => ({ env: settings }));
vi.mock("~/server/logger/log", () => ({
  logger: { error: vi.fn(), info: vi.fn() },
}));
vi.mock("~/server/aws/credentials", () => ({
  getAwsCredentialOptions: () => ({
    credentials: { accessKeyId: "fixture", secretAccessKey: "fixture" },
  }),
}));

it("does not resubmit mail after losing the SES response", async () => {
  let submissions = 0;
  const server = createServer((request, response) => {
    request.resume();
    request.once("end", () => {
      submissions++;
      response.destroy();
    });
  }).listen(0, "127.0.0.1");
  try {
    await once(server, "listening");
    const address = server.address();
    if (!address || typeof address === "string") throw Error("Missing port");
    settings.AWS_SES_ENDPOINT = "http://127.0.0.1:" + address.port;
    await expect(
      sendRawEmail({
        region: "us-east-1",
        configurationSetName: "fixture",
        from: "hello@example.test",
        to: ["recipient@example.test"],
        subject: "Test",
        text: "Test",
      }),
    ).rejects.toThrow();
    expect(submissions).toBe(1);
  } finally {
    await new Promise<void>((resolve) => server.close(() => resolve()));
  }
});
