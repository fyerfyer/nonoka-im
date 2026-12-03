import { test, expect, request, type APIRequestContext } from "@playwright/test";
import { SHARED_STATE } from "./shared-state";

const API_URL = process.env.E2E_API_URL || "http://localhost:8000";
const PASSWORD = "e2e-password-123";

async function loginOrRegister(
  ctx: APIRequestContext,
  username: string
): Promise<{ userId: string; token: string }> {
  let response = await ctx.post("/v1/auth/login", {
    data: { username, password: PASSWORD, deviceId: "e2e-peer" },
  });
  if (response.status() === 401) {
    const register = await ctx.post("/v1/auth/register", {
      data: { username, password: PASSWORD },
    });
    expect(register.ok()).toBeTruthy();
    response = await ctx.post("/v1/auth/login", {
      data: { username, password: PASSWORD, deviceId: "e2e-peer" },
    });
  }
  expect(response.ok()).toBeTruthy();
  return (await response.json()) as { userId: string; token: string };
}

function decodeBase64(value: string): string {
  return Buffer.from(value, "base64").toString("utf8");
}

test.describe("message identity", () => {
  test.use({ storageState: SHARED_STATE });

  test("renders the exact Snowflake message id from the wire", async ({
    page,
  }) => {
    await page.goto("/chat");
    const shared = await page.evaluate(() => {
      const raw = localStorage.getItem("user");
      return raw ? (JSON.parse(raw) as { userId: number }) : null;
    });
    if (!shared) throw new Error("shared user is not authenticated");

    const api = await request.newContext({ baseURL: API_URL });
    try {
      const peerName = `e2e-peer-${Date.now()}-${Math.random()
        .toString(36)
        .slice(2, 7)}`;
      const peer = await loginOrRegister(api, peerName);
      const topic = `p2p_${Math.min(shared.userId, Number(peer.userId))}_${Math.max(
        shared.userId,
        Number(peer.userId)
      )}`;
      const clientMsgID = `e2e-exact-${Date.now()}`;
      const send = await api.post("/v1/message/send", {
        headers: {
          Authorization: `Bearer ${peer.token}`,
          "Content-Type": "application/json",
        },
        data: {
          topic,
          msgType: 1,
          content: Buffer.from("exact snowflake id").toString("base64"),
          clientMsgId: clientMsgID,
        },
      });
      expect(send.ok()).toBeTruthy();

      const token = await page.evaluate(() => localStorage.getItem("token"));
      if (!token) throw new Error("missing shared access token");

      let expectedID = "";
      await expect
        .poll(
          async () => {
            const pull = await api.get(
              `/v1/message/pull?topic=${encodeURIComponent(
                topic
              )}&lastSeq=0&limit=20&endSeq=0`,
              { headers: { Authorization: `Bearer ${token}` } }
            );
            if (!pull.ok()) return "";
            const body = (await pull.json()) as {
              messages?: Array<{ msgId?: string; content?: string }>;
            };
            const hit = (body.messages || []).find(
              (m) =>
                typeof m.msgId === "string" &&
                m.content !== undefined &&
                decodeBase64(m.content) === "exact snowflake id"
            );
            expectedID = hit?.msgId || "";
            return expectedID;
          },
          { timeout: 15_000 }
        )
        .not.toBe("");

      // The id must be a 64-bit decimal string, never a JS Number.
      expect(expectedID).toMatch(/^[0-9]{16,20}$/);
      expect(expectedID).not.toBe(String(Number(expectedID)));

      await page.goto(`/chat/${encodeURIComponent(topic)}`);
      const bubble = page.locator('[data-msg-id]', {
        hasText: "exact snowflake id",
      });
      await expect(bubble).toBeVisible();
      await expect(bubble).toHaveAttribute("data-msg-id", expectedID);
    } finally {
      await api.dispose();
    }
  });
});
