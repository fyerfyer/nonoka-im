import { test, expect } from "@playwright/test";
import { register, uniqueUsername } from "./helpers";

test.describe("workspace empty states", () => {
  test("nav rail reaches chat, agents, approvals and developer", async ({
    page,
  }) => {
    // Use a fresh user so this test does not depend on the shared user's
    // conversation history (the messages spec intentionally creates topics).
    await register(page, uniqueUsername("empty"));
    const rail = page.getByTestId("workspace-rail");

    await expect(
      page.getByRole("heading", { name: "No conversations yet" })
    ).toBeVisible();

    await rail.getByRole("link", { name: "Agents" }).click();
    await expect(page).toHaveURL(/\/agents$/);
    await expect(page.getByText("No agents yet")).toBeVisible();

    await rail.getByRole("link", { name: "Approvals" }).click();
    await expect(page).toHaveURL(/\/approvals$/);
    await expect(page.getByText("You're all caught up")).toBeVisible();

    await rail.getByRole("link", { name: "Developer" }).click();
    await expect(page).toHaveURL(/\/developer$/);
    await expect(page.getByText("No external bots yet.")).toBeVisible();

    await rail.getByRole("link", { name: "Chat" }).click();
    await expect(page).toHaveURL(/\/chat$/);
    await expect(page.getByText("Select a conversation")).toBeVisible();
  });

  test("non-admin sees the access boundary in the operator console", async ({
    page,
  }) => {
    await register(page, uniqueUsername("empty-admin"));
    await page.goto("/admin");
    await expect(
      page.getByText("Platform admin access required")
    ).toBeVisible();
  });
});
