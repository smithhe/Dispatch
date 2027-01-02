import { test as base } from "@playwright/test";
import { BoardPage } from "../pages/board.ts";
import { ChatPage } from "../pages/chat.ts";
import { CommsPage } from "../pages/comms.ts";
import { InboxPage } from "../pages/inbox.ts";
import { SettingsPage } from "../pages/settings.ts";
import { Shell } from "../pages/shell.ts";
import { TicketPane } from "../pages/ticket.ts";
import { OwnerApi } from "./api.ts";
import { signIn } from "./auth.ts";
import type { ControlClient } from "./control.ts";
import { TrafficGuard } from "./guard.ts";
import { launchStack, type Stack } from "./server.ts";

export { expect } from "@playwright/test";

interface WorkerFixtures {
  stack: Stack;
}

interface TestFixtures {
  /** Set with `test.use` by tests that start signed out. */
  signedOut: boolean;
  control: ControlClient;
  guard: TrafficGuard;
  /** Completes the real sign-in before the test body runs, unless `signedOut`. */
  session: void;
  api: OwnerApi;
  shell: Shell;
  board: BoardPage;
  ticket: TicketPane;
  inbox: InboxPage;
  chat: ChatPage;
  comms: CommsPage;
  settings: SettingsPage;
}

export const test = base.extend<TestFixtures, WorkerFixtures>({
  stack: [
    async ({}, use) => {
      const stack = await launchStack();
      await use(stack);
      await stack.stop();
    },
    { scope: "worker", timeout: 60_000 },
  ],

  baseURL: async ({ stack }, use) => use(stack.webOrigin),

  control: async ({ stack }, use) => {
    await stack.control.reset();
    await use(stack.control);
  },

  guard: [
    async ({ context, control, stack }, use, testInfo) => {
      void control; // The reset has to finish before anything loads.
      const guard = new TrafficGuard(context, [stack.webOrigin, stack.idpUrl]);
      await use(guard);
      let teardownFailed = false;
      try {
        stack.assertAlive();
        guard.assertClean();
      } catch (err) {
        teardownFailed = true;
        throw err;
      } finally {
        if (teardownFailed || testInfo.status !== testInfo.expectedStatus) {
          await testInfo.attach("stack.log", { body: stack.logs() });
        }
      }
    },
    { auto: true },
  ],

  signedOut: [false, { option: true }],

  session: [
    async ({ page, stack, guard, signedOut }, use) => {
      void guard; // Sign-in traffic is watched like any other.
      if (!signedOut) await signIn(page, stack);
      await use();
    },
    { auto: true },
  ],

  api: async ({ page, stack }, use) =>
    use(new OwnerApi(page, stack.webOrigin)),
  shell: async ({ page }, use) => use(new Shell(page)),
  board: async ({ page }, use) => use(new BoardPage(page)),
  ticket: async ({ page }, use) => use(new TicketPane(page)),
  inbox: async ({ page }, use) => use(new InboxPage(page)),
  chat: async ({ page }, use) => use(new ChatPage(page)),
  comms: async ({ page }, use) => use(new CommsPage(page)),
  settings: async ({ page }, use) => use(new SettingsPage(page)),
});
