import { expect, type Page } from "@playwright/test";
import type { Stack } from "./server.ts";

export const SESSION_COOKIE = "dispatch_session";
export const CSRF_COOKIE = "dispatch_csrf";

/**
 * Signs in the way the owner does: a top-level navigation to the login endpoint, the redirect to
 * the identity provider, and its redirect back. Nothing is injected into the browser.
 */
export async function signIn(page: Page, stack: Stack): Promise<void> {
  await page.goto(`${stack.webOrigin}/api/v1/auth/login`);
  await expect(page).toHaveURL(`${stack.webOrigin}/board`);
}
