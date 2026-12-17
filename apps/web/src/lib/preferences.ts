import { useCallback, useEffect, useState } from "react";

const STORAGE_KEY = "dispatch.workspace.prefs.v1";
const PREFS_EVENT = "dispatch:workspace-prefs-changed";

export type WorkspaceTheme = "dark" | "light";

export const DEFAULT_AGENT_ROLES: readonly string[] = [
  "Architect",
  "Engineer",
  "Reviewer",
  "QA",
  "Product",
  "DevOps",
  "Security",
];

export interface WorkspacePreferences {
  theme: WorkspaceTheme;
  showBacklogByDefault: boolean;
  agentRoles: string[];
}

export const DEFAULT_WORKSPACE_PREFERENCES: WorkspacePreferences = {
  theme: "dark",
  showBacklogByDefault: false,
  agentRoles: [...DEFAULT_AGENT_ROLES],
};

export function normalizeAgentRoles(input: unknown): string[] {
  if (!Array.isArray(input)) {
    return [...DEFAULT_AGENT_ROLES];
  }
  const seen = new Set<string>();
  const cleaned: string[] = [];
  for (const item of input) {
    if (typeof item !== "string") continue;
    const trimmed = item.trim();
    if (!trimmed) continue;
    const key = trimmed.toLowerCase();
    if (seen.has(key)) continue;
    seen.add(key);
    cleaned.push(trimmed);
  }
  return cleaned.length > 0 ? cleaned : [...DEFAULT_AGENT_ROLES];
}

export function applyWorkspaceTheme(theme: WorkspaceTheme): void {
  if (typeof document === "undefined") {
    return;
  }
  if (theme === "light") {
    document.documentElement.dataset.theme = "light";
  } else {
    delete document.documentElement.dataset.theme;
  }
}

export function readWorkspacePreferences(): WorkspacePreferences {
  if (typeof window === "undefined") {
    return {
      ...DEFAULT_WORKSPACE_PREFERENCES,
      agentRoles: [...DEFAULT_AGENT_ROLES],
    };
  }
  try {
    const raw = window.localStorage.getItem(STORAGE_KEY);
    if (!raw) {
      return {
        ...DEFAULT_WORKSPACE_PREFERENCES,
        agentRoles: [...DEFAULT_AGENT_ROLES],
      };
    }
    const parsed = JSON.parse(raw) as Partial<WorkspacePreferences> | null;
    return {
      theme: parsed?.theme === "light" ? "light" : "dark",
      showBacklogByDefault: Boolean(parsed?.showBacklogByDefault),
      agentRoles: normalizeAgentRoles(parsed?.agentRoles),
    };
  } catch {
    return {
      ...DEFAULT_WORKSPACE_PREFERENCES,
      agentRoles: [...DEFAULT_AGENT_ROLES],
    };
  }
}

export function writeWorkspacePreferences(
  patch: Partial<WorkspacePreferences>,
): WorkspacePreferences {
  const current = readWorkspacePreferences();
  const next: WorkspacePreferences = {
    theme: patch.theme ?? current.theme,
    showBacklogByDefault:
      patch.showBacklogByDefault ?? current.showBacklogByDefault,
    agentRoles:
      patch.agentRoles !== undefined
        ? normalizeAgentRoles(patch.agentRoles)
        : current.agentRoles,
  };
  applyWorkspaceTheme(next.theme);
  if (typeof window !== "undefined") {
    try {
      window.localStorage.setItem(STORAGE_KEY, JSON.stringify(next));
    } catch {
      // Ignore storage quota or private-mode errors
    }
    window.dispatchEvent(new CustomEvent(PREFS_EVENT, { detail: next }));
  }
  return next;
}

export function useWorkspacePreferences(): [
  WorkspacePreferences,
  (patch: Partial<WorkspacePreferences>) => void,
] {
  const [prefs, setPrefs] = useState<WorkspacePreferences>(() =>
    readWorkspacePreferences(),
  );

  useEffect(() => {
    applyWorkspaceTheme(prefs.theme);
  }, [prefs.theme]);

  useEffect(() => {
    function sync() {
      const latest = readWorkspacePreferences();
      applyWorkspaceTheme(latest.theme);
      setPrefs(latest);
    }
    window.addEventListener(PREFS_EVENT, sync);
    window.addEventListener("storage", sync);
    return () => {
      window.removeEventListener(PREFS_EVENT, sync);
      window.removeEventListener("storage", sync);
    };
  }, []);

  const update = useCallback((patch: Partial<WorkspacePreferences>) => {
    setPrefs(writeWorkspacePreferences(patch));
  }, []);

  return [prefs, update];
}
