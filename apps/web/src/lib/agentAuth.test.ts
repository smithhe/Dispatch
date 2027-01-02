import { describe, expect, it } from "vitest";
import {
  agentAuthStatusPillClass,
  formatAgentAuthStatusLabel,
  formatProviderStatusLabel,
  isSafeHttpsUrl,
  providerStatusPillClass,
} from "./agentAuth";

describe("isSafeHttpsUrl", () => {
  it.each([
    "https://auth.example.com/device?code=ABC-123#start",
    "HTTPS://auth.example.com",
    "https://auth.example.com:8443/",
  ])("allows %s", (url) => {
    expect(isSafeHttpsUrl(url)).toBe(true);
  });

  it.each([
    undefined,
    null,
    "",
    "auth.example.com",
    "//auth.example.com",
    "/device",
    "http://auth.example.com",
    "javascript:alert(1)",
    "data:text/html,hello",
    "https://",
    "https://example.com@evil.example.net/",
    "https://user:password@auth.example.com/",
    "https://:password@auth.example.com/",
  ])("rejects %j", (url) => {
    expect(isSafeHttpsUrl(url)).toBe(false);
  });
});

describe("sign-in status", () => {
  const AGENT_PROBLEMS = [
    "auth_required",
    "binary_missing",
    "host_offline",
    "error",
  ] as const;
  const PROVIDER_PROBLEMS = [
    "auth_required",
    "binary_missing",
    "error",
  ] as const;

  it("names every status of an agent", () => {
    expect(
      (["connected", "unconfigured", ...AGENT_PROBLEMS] as const).map(
        formatAgentAuthStatusLabel,
      ),
    ).toEqual([
      "Connected",
      "Not Configured",
      "Auth Required",
      "CLI Not Found",
      "Host Offline",
      "Error",
    ]);
  });

  it("names every status of a provider", () => {
    expect(
      (["connected", "unconfigured", ...PROVIDER_PROBLEMS] as const).map(
        formatProviderStatusLabel,
      ),
    ).toEqual([
      "Connected",
      "Not configured",
      "Sign in required",
      "CLI not found",
      "Error",
    ]);
  });

  it("styles problems alike, and unlike connected or unconfigured", () => {
    for (const styles of [
      [
        agentAuthStatusPillClass("connected"),
        agentAuthStatusPillClass("unconfigured"),
        ...AGENT_PROBLEMS.map(agentAuthStatusPillClass),
      ],
      [
        providerStatusPillClass("connected"),
        providerStatusPillClass("unconfigured"),
        ...PROVIDER_PROBLEMS.map(providerStatusPillClass),
      ],
    ]) {
      expect(new Set(styles).size).toBe(3);
      expect(new Set(styles.slice(2)).size).toBe(1);
    }
  });
});
