import { request } from "@playwright/test";
import { CSRF_COOKIE, SESSION_COOKIE, signIn } from "../fixtures/auth.ts";
import { expect, test } from "../fixtures/index.ts";

const SIGN_IN_PROMPT =
  "Sign in as workspace owner to view and manage live tickets.";

interface TicketList {
  tickets: { id: string; title: string }[];
}

test.describe("starting signed out", () => {
  test.use({ signedOut: true });

  test("the redirect login uses PKCE and sets the session cookies", async ({
    context,
    page,
    stack,
  }) => {
    const authorize = page.waitForRequest((request) =>
      request.url().startsWith(`${stack.idpUrl}/authorize`),
    );
    await signIn(page, stack);

    const sent = new URL((await authorize).url()).searchParams;
    expect(sent.get("response_type")).toBe("code");
    expect(sent.get("code_challenge_method")).toBe("S256");
    expect(sent.get("code_challenge")).toMatch(/^[\w-]{43}$/);
    expect(sent.get("state")).toBeTruthy();
    expect(sent.get("nonce")).toBeTruthy();
    expect(sent.get("redirect_uri")).toBe(
      `${stack.webOrigin}/api/v1/auth/callback`,
    );

    const cookies = await context.cookies(stack.webOrigin);
    expect(cookies.find(({ name }) => name === SESSION_COOKIE)).toMatchObject({
      httpOnly: true,
      sameSite: "Strict",
      path: "/",
    });
    expect(cookies.find(({ name }) => name === CSRF_COOKIE)).toMatchObject({
      httpOnly: false,
      sameSite: "Strict",
      path: "/",
    });
    const visibleToScripts = await page.evaluate(() => document.cookie);
    expect(visibleToScripts).not.toContain(SESSION_COOKIE);
  });

  test("a signed-out browser gets no workspace data", async ({
    page,
    stack,
    guard,
  }) => {
    guard.expectHttpError(401, "GET", /^\/api\/v1\//);
    await page.goto("/board");
    await expect(page.getByText(SIGN_IN_PROMPT)).toBeVisible();
    await expect(page.getByText("Implement streaming retry indicator")).toBeHidden();
    const response = await page.request.get(`${stack.webOrigin}/api/v1/tickets`);
    expect(response.status()).toBe(401);
  });

  test("a subject outside the allowlist is refused and gets no session", async ({
    context,
    page,
    stack,
    control,
    guard,
  }) => {
    guard.expectHttpError(403, "GET", /^\/api\/v1\/auth\/callback$/);
    await control.setOidcSubject("someone-else-999");
    const response = await page.goto(`${stack.webOrigin}/api/v1/auth/login`);

    expect(response?.status()).toBe(403);
    const names = (await context.cookies()).map(({ name }) => name);
    expect(names).not.toContain(SESSION_COOKIE);
    expect(names).not.toContain(CSRF_COOKIE);
    const me = await page.request.get(`${stack.webOrigin}/api/v1/auth/me`);
    expect(me.status()).toBe(401);
  });
});

test("the sign-in survives a reload", async ({ page, board }) => {
  await page.reload();
  await expect(board.card("Implement streaming retry indicator")).toBeVisible();
});

test.describe("mutations are protected against cross-site requests", () => {
  const cases: {
    name: string;
    headers: Record<string, string | undefined>;
  }[] = [
    { name: "a missing CSRF token", headers: { "X-Dispatch-Csrf": undefined } },
    { name: "a wrong CSRF token", headers: { "X-Dispatch-Csrf": "not-it" } },
    { name: "a foreign Origin", headers: { Origin: "https://evil.example" } },
    { name: "no Origin", headers: { Origin: undefined } },
  ];
  const ticket = {
    product_id: "prod_dispatch",
    project_id: "proj_core",
    title: "Forged ticket",
    description: "",
    stage: "ready",
    kind: "code",
  };

  for (const { name, headers } of cases) {
    test(`${name} is rejected and changes nothing`, async ({ api }) => {
      const before = await api.get<TicketList>("/api/v1/tickets");
      const response = await api.mutate("POST", "/api/v1/tickets", {
        data: ticket,
        headers,
      });
      expect(response.status()).toBe(403);
      expect(await api.get<TicketList>("/api/v1/tickets")).toEqual(before);
    });
  }

  test("the same request with the real token and Origin succeeds", async ({
    api,
  }) => {
    const response = await api.mutate("POST", "/api/v1/tickets", {
      data: ticket,
    });
    expect(response.ok()).toBe(true);
    const after = await api.get<TicketList>("/api/v1/tickets");
    expect(after.tickets.map(({ title }) => title)).toContain("Forged ticket");
  });
});

test("logout clears the cookies and kills the session on the server", async ({
  context,
  page,
  stack,
  api,
  guard,
}) => {
  // A second client holding a copy of the session this sign-in earned, as a thief would.
  const copy = await request.newContext({
    baseURL: stack.webOrigin,
    storageState: await context.storageState(),
  });
  try {
    expect((await copy.get("/api/v1/auth/me")).status()).toBe(200);

    guard.expectHttpError(401, "GET", /^\/api\/v1\//);
    const logout = await api.mutate("POST", "/api/v1/auth/logout");
    expect(logout.ok()).toBe(true);

    const names = (await context.cookies()).map(({ name }) => name);
    expect(names).not.toContain(SESSION_COOKIE);
    expect((await copy.get("/api/v1/auth/me")).status()).toBe(401);
    expect((await copy.get("/api/v1/tickets")).status()).toBe(401);
  } finally {
    await copy.dispose();
  }

  await page.reload();
  await expect(page.getByText(SIGN_IN_PROMPT)).toBeVisible();
  await expect(page.getByText("Implement streaming retry indicator")).toBeHidden();
});
