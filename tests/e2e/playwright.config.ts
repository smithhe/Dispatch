import { defineConfig, devices } from "@playwright/test";

/**
 * Full-stack suite: real `dispatch-e2e-server` binary, real `vite preview` of the built web app,
 * real Chromium. Each worker owns its own pair of processes (see `fixtures/server.ts`), so there
 * is no shared `webServer` here.
 */
export default defineConfig({
  testDir: "./specs",
  outputDir: "./test-results",
  // Every test starts from a freshly reset server, so tests may run in any order.
  fullyParallel: true,
  forbidOnly: Boolean(process.env.CI),
  // Zero retries: a flaky test must be fixed with a gate, never hidden by running it again.
  retries: 0,
  timeout: 45_000,
  expect: { timeout: 10_000 },
  reporter: process.env.CI
    ? [
        ["list"],
        ["github"],
        ["html", { open: "never", outputFolder: "./playwright-report" }],
      ]
    : [["list"]],
  use: {
    trace: "retain-on-failure",
    screenshot: "only-on-failure",
    actionTimeout: 10_000,
    navigationTimeout: 15_000,
  },
  projects: [
    {
      name: "chromium",
      use: {
        ...devices["Desktop Chrome"],
        viewport: { width: 1440, height: 900 },
      },
    },
  ],
});
