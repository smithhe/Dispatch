import { act, renderHook } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

const STORAGE_KEY = "dispatch.workspace.prefs.v1";

type PreferencesModule = typeof import("./preferences");
let preferences: PreferencesModule;

beforeEach(async () => {
  window.localStorage.clear();
  // Each test gets a fresh page, as what storage refuses is kept in memory.
  vi.resetModules();
  preferences = await import("./preferences");
});

afterEach(() => {
  vi.restoreAllMocks();
  window.localStorage.clear();
  preferences.applyWorkspaceTheme("dark");
});

function breakStorage(...methods: ("getItem" | "setItem")[]) {
  for (const method of methods) {
    vi.spyOn(Storage.prototype, method).mockImplementation(() => {
      throw new DOMException("Storage is unavailable.", "SecurityError");
    });
  }
}

describe("reading saved preferences", () => {
  it("starts from the defaults", () => {
    expect(preferences.readWorkspacePreferences()).toEqual(
      preferences.DEFAULT_WORKSPACE_PREFERENCES,
    );
  });

  it.each([
    ["text that is not JSON", "{oops"],
    ["an empty value", ""],
    ["null", "null"],
    ["a number", "7"],
    ["a list", "[]"],
    ["fields of the wrong type", '{"theme":5,"agentRoles":"Engineer"}'],
    ["an unknown theme", '{"theme":"sepia"}'],
    ["no usable role", '{"agentRoles":["  ",null,3]}'],
  ])("falls back to the defaults for %s", (_name, stored) => {
    window.localStorage.setItem(STORAGE_KEY, stored);

    expect(preferences.readWorkspacePreferences()).toEqual(
      preferences.DEFAULT_WORKSPACE_PREFERENCES,
    );
  });

  it("falls back to the defaults when storage cannot be read", () => {
    breakStorage("getItem");

    expect(preferences.readWorkspacePreferences()).toEqual(
      preferences.DEFAULT_WORKSPACE_PREFERENCES,
    );
  });

  it("keeps the valid fields of a partly corrupt value", () => {
    window.localStorage.setItem(
      STORAGE_KEY,
      JSON.stringify({
        theme: "light",
        agentRoles: [" Engineer ", "engineer", "", "Writer"],
      }),
    );

    expect(preferences.readWorkspacePreferences()).toEqual({
      theme: "light",
      showBacklogByDefault: false,
      agentRoles: ["Engineer", "Writer"],
    });
  });

  it("does not let a caller change the defaults", () => {
    preferences.readWorkspacePreferences().agentRoles.push("Intruder");

    expect(preferences.readWorkspacePreferences().agentRoles).not.toContain(
      "Intruder",
    );
  });
});

describe("saving preferences", () => {
  it("survives a reload and leaves other fields alone", async () => {
    preferences.writeWorkspacePreferences({ showBacklogByDefault: true });
    preferences.writeWorkspacePreferences({ theme: "light" });

    vi.resetModules();
    const reloaded = await import("./preferences");
    expect(reloaded.readWorkspacePreferences()).toEqual({
      ...preferences.DEFAULT_WORKSPACE_PREFERENCES,
      theme: "light",
      showBacklogByDefault: true,
    });
  });

  it("keeps changes for the visit when storage is unavailable", () => {
    breakStorage("getItem", "setItem");

    expect(() =>
      preferences.writeWorkspacePreferences({ theme: "light" }),
    ).not.toThrow();
    preferences.writeWorkspacePreferences({ showBacklogByDefault: true });

    expect(preferences.readWorkspacePreferences()).toMatchObject({
      theme: "light",
      showBacklogByDefault: true,
    });
  });
});

describe("useWorkspacePreferences", () => {
  it("shares a change with every reader, even without storage", () => {
    breakStorage("setItem");
    const first = renderHook(() => preferences.useWorkspacePreferences());
    const second = renderHook(() => preferences.useWorkspacePreferences());

    act(() => first.result.current[1]({ theme: "light" }));

    expect(first.result.current[0].theme).toBe("light");
    expect(second.result.current[0].theme).toBe("light");
  });

  it("follows a change made in another tab", () => {
    const { result } = renderHook(() => preferences.useWorkspacePreferences());
    expect(result.current[0].theme).toBe("dark");

    window.localStorage.setItem(STORAGE_KEY, '{"theme":"light"}');
    act(() => {
      window.dispatchEvent(new StorageEvent("storage", { key: STORAGE_KEY }));
    });

    expect(result.current[0].theme).toBe("light");
  });
});
