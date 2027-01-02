import { describe, expect, it } from "vitest";
import {
  CHAT_WORKSPACE_TITLES,
  chatWorkspaceSection,
  DEFAULT_RETURN_TARGET,
  resolveChatMode,
  returnTargetFor,
} from "./chatWorkspace";

describe("returnTargetFor", () => {
  it("returns to a top-level page with its filters", () => {
    const search = { stage: "blocked", ticket: "tkt_export" };
    expect(returnTargetFor("/board", search)).toEqual({
      to: "/board",
      label: "Board",
      search,
    });
    expect(returnTargetFor("/agents/", {})).toEqual({
      to: "/agents",
      label: "Agents & Teams",
      search: {},
    });
  });

  it.each([
    "/chat",
    "/chat/",
    "/comms",
    "/",
    "",
    "/board/extra",
    "/Board",
    "/unknown",
    "constructor",
    "toString",
  ])("never returns to %j", (path) => {
    expect(returnTargetFor(path, {})).toBeNull();
  });

  it("knows the default page as any other", () => {
    expect(returnTargetFor(DEFAULT_RETURN_TARGET.to, {})).toEqual(
      DEFAULT_RETURN_TARGET,
    );
  });
});

describe("resolveChatMode", () => {
  it("shows group chats only when asked to", () => {
    expect(resolveChatMode({})).toBe("direct");
    expect(resolveChatMode({ mode: "direct" })).toBe("direct");
    expect(resolveChatMode({ mode: "something" })).toBe("direct");
    expect(resolveChatMode({ mode: "groups" })).toBe("groups");
  });

  it.each([
    "session",
    "agentId",
    "productId",
    "projectId",
    "ticketId",
    "question",
  ])("opens a link with %s in Direct, even in group mode", (param) => {
    expect(resolveChatMode({ mode: "groups", [param]: "id_1" })).toBe("direct");
    expect(resolveChatMode({ mode: "groups", [param]: "" })).toBe("groups");
    expect(resolveChatMode({ mode: "groups", [param]: undefined })).toBe(
      "groups",
    );
  });
});

describe("chatWorkspaceSection", () => {
  it.each([
    ["/chat", {}, "direct"],
    ["/chat/", { mode: "groups" }, "groups"],
    ["/chat", { mode: "groups", session: "chat_1" }, "direct"],
    ["/comms", {}, "rooms"],
    ["/comms/", { mode: "groups" }, "rooms"],
    ["/dashboard", { mode: "groups" }, null],
    ["/chat/other", {}, null],
  ])("places %s with %j in %s", (path, search, section) => {
    expect(chatWorkspaceSection(path, search)).toBe(section);
  });

  it("titles each section differently", () => {
    const titles = Object.values(CHAT_WORKSPACE_TITLES);
    expect(new Set(titles).size).toBe(titles.length);
  });
});
