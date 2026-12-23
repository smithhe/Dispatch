import type {
  AgentHarnessAuthStatus,
  RuntimeProviderStatus,
} from "../types";

export function isSafeHttpsUrl(raw: string | null | undefined): boolean {
  if (!raw) return false;
  try {
    const parsed = new URL(raw);
    return (
      parsed.protocol === "https:" &&
      parsed.username === "" &&
      parsed.password === ""
    );
  } catch {
    return false;
  }
}

export function formatAgentAuthStatusLabel(
  status: AgentHarnessAuthStatus,
): string {
  switch (status) {
    case "connected":
      return "Connected";
    case "auth_required":
      return "Auth Required";
    case "binary_missing":
      return "CLI Not Found";
    case "host_offline":
      return "Host Offline";
    case "unconfigured":
      return "Not Configured";
    case "error":
      return "Error";
  }
}

export function agentAuthStatusPillClass(
  status: AgentHarnessAuthStatus,
): string {
  switch (status) {
    case "connected":
      return "pill pill-done";
    case "auth_required":
      return "pill pill-blocked";
    case "host_offline":
    case "binary_missing":
    case "error":
      return "pill pill-stopped";
    case "unconfigured":
      return "pill";
  }
}

export function formatProviderStatusLabel(
  status: RuntimeProviderStatus,
): string {
  switch (status) {
    case "connected":
      return "Connected";
    case "auth_required":
      return "Sign in required";
    case "binary_missing":
      return "CLI not found";
    case "unconfigured":
      return "Not configured";
    case "error":
      return "Error";
  }
}

export function providerStatusPillClass(
  status: RuntimeProviderStatus,
): string {
  switch (status) {
    case "connected":
      return "pill pill-done";
    case "auth_required":
      return "pill pill-blocked";
    case "binary_missing":
    case "error":
      return "pill pill-stopped";
    case "unconfigured":
      return "pill";
  }
}
