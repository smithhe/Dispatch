import {
  createContext,
  useContext,
  useMemo,
  type ReactNode,
} from "react";
import { createApiClient, type DispatchApiClient } from "./client";

const DEFAULT_DESKTOP_API_BASE_URL = "http://127.0.0.1:8080";

function isPackagedTauriWebview(): boolean {
  if (typeof window === "undefined") {
    return false;
  }
  return (
    (!import.meta.env.DEV && "__TAURI_INTERNALS__" in window) ||
    window.location.protocol === "tauri:" ||
    window.location.hostname === "tauri.localhost"
  );
}

export function resolveApiBaseUrl(): string {
  if (import.meta.env.DEV) {
    return "";
  }
  const configured = import.meta.env.VITE_API_BASE_URL?.trim();
  if (configured) {
    return configured.replace(/\/+$/, "");
  }
  return isPackagedTauriWebview() ? DEFAULT_DESKTOP_API_BASE_URL : "";
}

const WorkspaceApiContext = createContext<DispatchApiClient | null>(null);

export interface WorkspaceApiProviderProps {
  client?: DispatchApiClient;
  children: ReactNode;
}

export function WorkspaceApiProvider({
  client,
  children,
}: WorkspaceApiProviderProps) {
  const resolved = useMemo(
    () => client ?? createApiClient({ baseUrl: resolveApiBaseUrl() }),
    [client],
  );
  return (
    <WorkspaceApiContext.Provider value={resolved}>
      {children}
    </WorkspaceApiContext.Provider>
  );
}

export function useWorkspaceApi(): DispatchApiClient {
  const ctx = useContext(WorkspaceApiContext);
  if (!ctx) {
    throw new Error("useWorkspaceApi must be used inside WorkspaceApiProvider");
  }
  return ctx;
}
