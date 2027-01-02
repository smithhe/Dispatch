import { describe, expect, it } from "vitest";
import { formatRuntimeChips } from "./HostsPanel";

describe("formatRuntimeChips", () => {
  it("lists every runtime in a fixed order, installed or not", () => {
    expect(formatRuntimeChips({})).toEqual([
      { key: "codex", label: "Codex", installed: false },
      { key: "antigravity", label: "Antigravity", installed: false },
      { key: "cursor_cloud", label: "Cursor", installed: false },
    ]);
  });

  it.each(["codex", "antigravity", "cursor_cloud"] as const)(
    "marks only %s as installed",
    (runtime) => {
      expect(
        formatRuntimeChips({ [runtime]: true })
          .filter((chip) => chip.installed)
          .map((chip) => chip.key),
      ).toEqual([runtime]);
    },
  );
});
