import { describe, expect, it } from "vitest";
import { resolveDevProxyTarget } from "./proxyTarget";
import { clampAiWidth, computeMaxAiWidth, initialAiDrawerOpen } from "./layout";
import { formatElapsedOverLimit, formatGuardrailDuration, isServerMeta } from "./meta";

const VALID_META = {
  service: "dispatch-server",
  version: "0.1.0",
  stages: ["backlog", "ready", "in_progress", "blocked", "in_review", "done"],
  runtimes: ["codex", "cursor_cloud", "antigravity"],
  oidc_configured: true,
  object_store_backend: "s3",
  log_retention_days: 30,
  execution_guardrails: {
    stall_timeout_secs: 900,
    soft_checkpoint_secs: 2700,
    hard_ceiling_secs: 3600,
  },
  project_guardrails: {
    max_active_secs: 14400,
    max_attempts: 15,
    max_review_rounds: 3,
  },
};

describe("isServerMeta", () => {
  it("accepts a valid /api/v1/meta payload", () => {
    expect(isServerMeta(VALID_META)).toBe(true);
  });

  it("requires strictly positive (> 0) values on all 6 guardrail fields", () => {
    const execKeys = [
      "stall_timeout_secs",
      "soft_checkpoint_secs",
      "hard_ceiling_secs",
    ] as const;
    for (const key of execKeys) {
      expect(
        isServerMeta({
          ...VALID_META,
          execution_guardrails: { ...VALID_META.execution_guardrails, [key]: 0 },
        }),
      ).toBe(false);
      expect(
        isServerMeta({
          ...VALID_META,
          execution_guardrails: { ...VALID_META.execution_guardrails, [key]: -5 },
        }),
      ).toBe(false);
    }

    const projectKeys = [
      "max_active_secs",
      "max_attempts",
      "max_review_rounds",
    ] as const;
    for (const key of projectKeys) {
      expect(
        isServerMeta({
          ...VALID_META,
          project_guardrails: { ...VALID_META.project_guardrails, [key]: 0 },
        }),
      ).toBe(false);
      expect(
        isServerMeta({
          ...VALID_META,
          project_guardrails: { ...VALID_META.project_guardrails, [key]: -1 },
        }),
      ).toBe(false);
    }
  });
});

describe("guardrail duration formatting", () => {
  it("formats fractional minutes cleanly without floating-point noise", () => {
    expect(formatGuardrailDuration(45)).toBe("45s");
    expect(formatGuardrailDuration(80)).toBe("1m 20s");
    expect(formatGuardrailDuration(90)).toBe("1m 30s");
    expect(formatGuardrailDuration(900)).toBe("15m");
    expect(formatGuardrailDuration(14400)).toBe("4h");
    expect(formatElapsedOverLimit(5400, 14400)).toBe("1h 30m / 4h");
  });
});

describe("responsive layout & Vite proxy config helpers", () => {
  it("defaults AI drawer closed across viewports and clamps width dynamically on 901-960px viewports", () => {
    expect(initialAiDrawerOpen(undefined)).toBe(false);
    expect(initialAiDrawerOpen(900)).toBe(false);
    expect(initialAiDrawerOpen(901)).toBe(false);
    expect(initialAiDrawerOpen(1440)).toBe(false);
    expect(computeMaxAiWidth(920)).toBe(320);
    expect(clampAiWidth(540, 920)).toBe(320);
    expect(clampAiWidth(540, 1440)).toBe(540);
  });

  it("resolves dev proxy target from DISPATCH_SERVER_URL or VITE_API_PROXY_TARGET without using VITE_API_BASE_URL", () => {
    expect(
      resolveDevProxyTarget({ VITE_API_BASE_URL: "https://prod.example.com" }),
    ).toBe("http://127.0.0.1:8080");
    expect(
      resolveDevProxyTarget({
        DISPATCH_SERVER_URL: "http://127.0.0.1:9090",
        VITE_API_PROXY_TARGET: "http://127.0.0.1:7070",
      }),
    ).toBe("http://127.0.0.1:9090");
    expect(
      resolveDevProxyTarget({
        VITE_API_PROXY_TARGET: "http://127.0.0.1:7070",
      }),
    ).toBe("http://127.0.0.1:7070");
  });
});
