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

let inMemoryFallback: WorkspacePreferences | null = null;

function clonePreferences(prefs: WorkspacePreferences): WorkspacePreferences {
  return {
    theme: prefs.theme,
    showBacklogByDefault: prefs.showBacklogByDefault,
    agentRoles: [...prefs.agentRoles],
  };
}

export function readWorkspacePreferences(): WorkspacePreferences {
  if (inMemoryFallback !== null) {
    return clonePreferences(inMemoryFallback);
  }
  if (typeof window === "undefined") {
    return clonePreferences(DEFAULT_WORKSPACE_PREFERENCES);
  }
  try {
    const raw = window.localStorage.getItem(STORAGE_KEY);
    if (!raw) {
      return clonePreferences(DEFAULT_WORKSPACE_PREFERENCES);
    }
    const parsed = JSON.parse(raw) as Partial<WorkspacePreferences> | null;
    return {
      theme: parsed?.theme === "light" ? "light" : "dark",
      showBacklogByDefault: Boolean(parsed?.showBacklogByDefault),
      agentRoles: normalizeAgentRoles(parsed?.agentRoles),
    };
  } catch {
    return clonePreferences(DEFAULT_WORKSPACE_PREFERENCES);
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
      inMemoryFallback = null;
    } catch {
      // Storage unavailable (private mode or quota exceeded) — retain in-memory fallback
      inMemoryFallback = clonePreferences(next);
    }
    window.dispatchEvent(
      new CustomEvent<WorkspacePreferences>(PREFS_EVENT, {
        detail: clonePreferences(next),
      }),
    );
  } else {
    inMemoryFallback = clonePreferences(next);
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
    function handlePrefsEvent(event: Event) {
      const detail = (event as CustomEvent<WorkspacePreferences | undefined>)
        .detail;
      const latest = detail
        ? clonePreferences(detail)
        : readWorkspacePreferences();
      applyWorkspaceTheme(latest.theme);
      setPrefs(latest);
    }
    function handleStorageEvent(event: StorageEvent) {
      if (event.key !== null && event.key !== STORAGE_KEY) {
        return;
      }
      inMemoryFallback = null;
      const latest = readWorkspacePreferences();
      applyWorkspaceTheme(latest.theme);
      setPrefs(latest);
    }
    window.addEventListener(PREFS_EVENT, handlePrefsEvent);
    window.addEventListener("storage", handleStorageEvent);
    return () => {
      window.removeEventListener(PREFS_EVENT, handlePrefsEvent);
      window.removeEventListener("storage", handleStorageEvent);
    };
  }, []);

  const update = useCallback((patch: Partial<WorkspacePreferences>) => {
    setPrefs(writeWorkspacePreferences(patch));
  }, []);

  return [prefs, update];
}
