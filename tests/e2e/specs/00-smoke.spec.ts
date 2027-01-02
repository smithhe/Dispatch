import type { Locator, Page } from "@playwright/test";
import { expect, test } from "../fixtures/index.ts";

const ROUTES: { path: string; landmark: (page: Page) => Locator }[] = [
  {
    path: "/dashboard",
    landmark: (page) => page.getByRole("region", { name: "Workspace overview" }),
  },
  {
    path: "/board",
    landmark: (page) => page.getByRole("region", { name: "Kanban board" }),
  },
  {
    path: "/chat",
    landmark: (page) =>
      page.getByRole("complementary", { name: "Chat threads hub" }),
  },
  {
    path: "/comms",
    landmark: (page) =>
      page.getByRole("complementary", { name: "Agent rooms" }),
  },
  {
    path: "/inbox",
    landmark: (page) =>
      page.getByRole("region", {
        name: "Decision Card: Confirm retry backoff ceiling",
      }),
  },
  {
    path: "/agents",
    landmark: (page) => page.getByRole("region", { name: "Team Core Engineering" }),
  },
  {
    path: "/projects",
    landmark: (page) =>
      page.getByRole("article", { name: "Project Core Runtime" }),
  },
  {
    path: "/products",
    landmark: (page) =>
      page.getByRole("article", { name: "Product Dispatch Platform" }),
  },
  {
    path: "/routines",
    landmark: (page) => page.getByRole("button", { name: "+ New Routine" }),
  },
  {
    path: "/settings",
    landmark: (page) =>
      page.getByRole("tablist", { name: "Settings sections" }),
  },
];

test("signs in through the identity provider and lands on the board", async ({
  page,
}) => {
  await expect(
    page.getByRole("region", { name: "Kanban board" }),
  ).toBeVisible();
});

for (const { path, landmark } of ROUTES) {
  test(`${path} loads directly and shows only its own view`, async ({ page }) => {
    await page.goto(path);
    await expect(landmark(page)).toBeVisible();
    await expect(page).toHaveURL(new RegExp(`${path}(\\?|$)`));
    for (const other of ROUTES) {
      if (other.path !== path) {
        await expect(other.landmark(page), other.path).toBeHidden();
      }
    }
  });
}

test("every sidebar link opens its view without a page load", async ({
  page,
  shell,
}) => {
  const links = [
    ["Dashboard", "/dashboard"],
    ["Inbox", "/inbox"],
    ["Agents & Teams", "/agents"],
    ["Routines", "/routines"],
    ["Projects", "/projects"],
    ["Products", "/products"],
    ["Settings", "/settings"],
    ["Board", "/board"],
    ["Chat", "/chat"],
  ] as const;
  let documentLoads = 0;
  page.on("domcontentloaded", () => (documentLoads += 1));
  for (const [section, path] of links) {
    await shell.open(section);
    const route = ROUTES.find((candidate) => candidate.path === path)!;
    await expect(route.landmark(page)).toBeVisible();
  }
  expect(documentLoads).toBe(0);
});
