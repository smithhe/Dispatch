import type { ProviderAuthSessionSnapshot, RuntimeKind } from "../../types";

export function formatModeLabel(runtimeKind: RuntimeKind, mode: string): string {
  if (runtimeKind === "codex") {
    return mode === "external_ws"
      ? "External WebSocket"
      : "Managed Local (codex app-server)";
  }
  if (runtimeKind === "cursor_cloud") {
    return mode === "cloud_api"
      ? "Cloud REST API Key"
      : "Local CLI via Browser OAuth (cursor-agent acp)";
  }
  return "Local ACP (agy acp --stdio)";
}

export function isAuthSessionActive(
  session: ProviderAuthSessionSnapshot | null | undefined,
): boolean {
  if (!session) return false;
  return (
    session.status === "starting" ||
    session.status === "awaiting_browser" ||
    session.status === "awaiting_code"
  );
}
