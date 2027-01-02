import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { ActionType, TargetEnvironment } from "../types";
import {
  buildTrackerIssueUrl,
  formatActionName,
  formatAgentInitials,
  formatOutcomeLabel,
  formatProductLabel,
  formatProductStatusLabel,
  formatRelativeTime,
  formatRuntimeLabel,
  formatStageLabel,
  outcomePillClass,
  productStatusPillClass,
  resolveProductName,
  slugifyProductName,
  stagePillClass,
  summarizeAgentScope,
} from "./format";

describe("labels", () => {
  it("names runtimes, and shows one it does not know as it is", () => {
    expect(
      ["codex", "cursor_cloud", "antigravity"].map(formatRuntimeLabel),
    ).toEqual(["Codex", "CursorCloud", "Antigravity"]);
    expect(formatRuntimeLabel("new_runtime")).toBe("new_runtime");
  });

  it("names the board stages", () => {
    expect(
      (
        [
          "backlog",
          "ready",
          "in_progress",
          "blocked",
          "in_review",
          "done",
        ] as const
      ).map(formatStageLabel),
    ).toEqual([
      "Backlog",
      "Ready",
      "In Progress",
      "Blocked",
      "In Review",
      "Done",
    ]);
  });

  it("writes actions as plain words", () => {
    expect(formatActionName("comment_pull_request")).toBe(
      "comment pull request",
    );
    expect(formatActionName("deploy")).toBe("deploy");
  });

  it("names product statuses", () => {
    expect(
      (["active", "paused", "archived"] as const).map(formatProductStatusLabel),
    ).toEqual(["Active", "Paused", "Archived"]);
  });

  it("names outcomes, and shows one it does not know as it is", () => {
    expect(
      [
        "running",
        "cancelling",
        "unknown_hold",
        "completed",
        "failed",
        "cancelled",
        "new_outcome",
      ].map(formatOutcomeLabel),
    ).toEqual([
      "Running",
      "Stopping",
      "Hold",
      "Completed",
      "Failed",
      "Cancelled",
      "new_outcome",
    ]);
  });
});

describe("status styles", () => {
  it("styles every outcome that stopped short alike, and unlike success", () => {
    const stopped = ["failed", "cancelled", "unknown_hold"].map(
      outcomePillClass,
    );
    expect(new Set(stopped).size).toBe(1);
    const styles = ["running", "cancelling", "completed", "new_outcome"].map(
      outcomePillClass,
    );
    expect(new Set([...styles, stopped[0]]).size).toBe(5);
  });

  it("gives each stage in flight its own style", () => {
    const inFlight = (
      ["in_progress", "blocked", "in_review", "done"] as const
    ).map(stagePillClass);
    expect(new Set(inFlight).size).toBe(4);
    expect(inFlight).not.toContain(stagePillClass("backlog"));
    expect(stagePillClass("ready")).toBe(stagePillClass("backlog"));
  });

  it("tells product statuses apart", () => {
    expect(
      new Set(
        (["active", "paused", "archived"] as const).map(productStatusPillClass),
      ).size,
    ).toBe(3);
  });
});

describe("product names", () => {
  it.each([
    ["prod_atlas_core", "Atlas Core"],
    ["proj-mobile-app", "Mobile App"],
    ["PROD_atlas", "Atlas"],
    ["atlas", "Atlas"],
    ["product_x", "Product X"],
    ["prod__double__gap", "Double Gap"],
    ["prod_", "prod_"],
    ["", ""],
  ])("reads the ID %j as %j", (id, label) => {
    expect(formatProductLabel(id)).toBe(label);
  });

  it("prefers the name from the server unless it is blank", () => {
    expect(resolveProductName("prod_atlas", "  Atlas Cloud ")).toBe(
      "Atlas Cloud",
    );
    for (const missing of [undefined, null, "", "   "]) {
      expect(resolveProductName("prod_atlas", missing)).toBe("Atlas");
    }
  });

  it.each([
    ["Atlas Cloud", "atlas-cloud"],
    ["  --Atlas!! (v2)--  ", "atlas-v2"],
    ["already-a-slug", "already-a-slug"],
    ["Café", "caf"],
    ["日本語", "product"],
    ["", "product"],
  ])("makes the slug of %j %j", (name, slug) => {
    expect(slugifyProductName(name)).toBe(slug);
  });

  it("only makes valid slugs, which it leaves alone", () => {
    for (const name of [
      "a".repeat(300),
      `${"a".repeat(127)} b`,
      `${"ab ".repeat(90)}`,
      "-",
      "A_B.C/D",
    ]) {
      const slug = slugifyProductName(name);
      expect(slug).toMatch(/^[a-z0-9]+(-[a-z0-9]+)*$/);
      expect(slug.length).toBeLessThanOrEqual(128);
      expect(slugifyProductName(slug)).toBe(slug);
    }
  });
});

describe("formatAgentInitials", () => {
  it.each([
    ["Ada Builder", "AB"],
    ["ada van builder", "AV"],
    ["Ada", "AD"],
    ["x", "X"],
    ["  ada   builder  ", "AB"],
    ["   ", "?"],
    ["", "?"],
  ])("shortens %j to %j", (name, initials) => {
    expect(formatAgentInitials(name)).toBe(initials);
  });
});

describe("buildTrackerIssueUrl", () => {
  it("links issue keys and keeps full links", () => {
    expect(buildTrackerIssueUrl(" ENG-142 ")).toBe(
      "https://linear.app/issue/ENG-142",
    );
    expect(buildTrackerIssueUrl("https://tracker.example.com/ENG-142")).toBe(
      "https://tracker.example.com/ENG-142",
    );
  });

  it.each([
    undefined,
    null,
    "",
    "  ",
    "tkt_export",
    "eng-142",
    "ENG-",
    "ENG-142/../x",
    "http://tracker.example.com/ENG-142",
    "javascript:alert(1)",
  ])("has no link for %j", (id) => {
    expect(buildTrackerIssueUrl(id)).toBeNull();
  });
});

describe("formatRelativeTime", () => {
  const NOW = Date.UTC(2026, 11, 20, 12);
  beforeEach(() => {
    vi.useFakeTimers({ now: NOW });
  });
  afterEach(() => {
    vi.useRealTimers();
  });

  const MINUTE = 60;
  const HOUR = 60 * MINUTE;
  const DAY = 24 * HOUR;
  it.each([
    [-90, "0s ago"],
    [0, "0s ago"],
    [MINUTE - 1, "59s ago"],
    [MINUTE, "1m ago"],
    [HOUR - 1, "59m ago"],
    [HOUR, "1h ago"],
    [DAY - 1, "23h ago"],
    [DAY, "1d ago"],
    [40 * DAY, "40d ago"],
  ])("formats %d seconds ago as %s", (seconds, label) => {
    expect(
      formatRelativeTime(new Date(NOW - seconds * 1000).toISOString()),
    ).toBe(label);
  });

  it("shows a time it cannot read as it is", () => {
    expect(formatRelativeTime("yesterday")).toBe("yesterday");
  });
});

describe("summarizeAgentScope", () => {
  const summarize = (
    actions: ActionType[],
    repositories: string[] = ["acme/web"],
    rest: {
      environments?: TargetEnvironment[];
      autoMergeRepositories?: string[];
    } = {},
  ) => summarizeAgentScope({ actions, repositories, environments: [], ...rest });

  it("says when nothing is allowed", () => {
    expect(summarize([], [])).toMatch(/^No repositories or actions enabled/);
    expect(summarize([])).toBe("No agent actions enabled in acme/web.");
  });

  it("joins what agents can do as a sentence", () => {
    expect(summarize(["read_repo"])).toBe("Agents can read code in acme/web.");
    expect(summarize(["read_repo", "run_tests"])).toBe(
      "Agents can read code and run tests in acme/web.",
    );
    expect(summarize(["read_repo", "run_tests", "open_pull_request"])).toBe(
      "Agents can read code, run tests, and open PRs in acme/web.",
    );
  });

  it("orders capabilities by itself and mentions pushing once", () => {
    const actions: ActionType[] = [
      "manage_tickets",
      "modify_infrastructure",
      "merge_pull_request",
      "comment_pull_request",
      "push_code",
      "create_branch",
    ];
    const summary =
      "Agents can push branches, comment on PRs, merge PRs, modify infrastructure, and manage tickets in acme/web.";
    expect(summarize(actions)).toBe(summary);
    expect(summarize([...actions].reverse())).toBe(summary);
  });

  it("counts repositories", () => {
    expect(summarize(["read_repo"], [])).toBe(
      "Agents can read code (no repositories attached).",
    );
    expect(summarize(["read_repo"], ["acme/web", "acme/api"])).toBe(
      "Agents can read code across 2 repositories.",
    );
  });

  it("names only the environments of each deploy target", () => {
    const environments: TargetEnvironment[] = [
      { name: "qa", tier: "staging" },
      { name: "preview", tier: "staging" },
      { name: "live", tier: "production" },
    ];
    expect(
      summarize(["deploy_staging", "deploy_production"], undefined, {
        environments,
      }),
    ).toBe("Agents can deploy to qa and preview and live in acme/web.");
    expect(summarize(["deploy_staging"], undefined, { environments })).toBe(
      "Agents can deploy to qa and preview in acme/web.",
    );
    expect(summarize(["deploy_staging", "deploy_production"])).toBe(
      "Agents can deploy to staging and production in acme/web.",
    );
  });

  it("reports auto-merge only when it is known and there is a repository", () => {
    const repositories = ["acme/web", "acme/api"];
    const withAutoMerge = (autoMergeRepositories: string[], repos?: string[]) =>
      summarize(["read_repo"], repos ?? repositories, { autoMergeRepositories });
    expect(withAutoMerge([])).toMatch(/ · Auto-merge off\.$/);
    expect(withAutoMerge(["acme/web"])).toMatch(
      / · Auto-merge on 1 of 2 repos\.$/,
    );
    expect(withAutoMerge(repositories)).toMatch(/ · Auto-merge on\.$/);
    expect(withAutoMerge([], [])).not.toContain("Auto-merge");
    expect(summarize(["read_repo"])).not.toContain("Auto-merge");
  });
});
