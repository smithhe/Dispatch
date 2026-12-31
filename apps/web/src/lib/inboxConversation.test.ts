import { describe, expect, it } from "vitest";
import type { InboxCardItem } from "../types";
import { conversationSource, conversationTarget } from "./inboxConversation";

const card = (overrides: Partial<InboxCardItem>) => overrides as InboxCardItem;

describe("conversationSource", () => {
  it("covers questions answered in a chat or a room", () => {
    expect(conversationSource(card({ source_kind: "chat" }))).toBe("chat");
    expect(
      conversationSource(card({ source_kind: "comms", question_id: "q_1" })),
    ).toBe("comms");
  });

  it("leaves ticket work and room cards without an open question to the Inbox", () => {
    expect(conversationSource(card({ source_kind: "ticket" }))).toBeNull();
    expect(
      conversationSource(
        card({ source_kind: "comms", comms_room_id: "room_1" }),
      ),
    ).toBeNull();
    expect(conversationSource(card({}))).toBeNull();
  });
});

describe("conversationTarget", () => {
  it("follows the server's link, even to the chat that opened the room", () => {
    expect(
      conversationTarget(
        card({
          comms_room_id: "room_1",
          deep_link_url: "/chat?session=chat_1&question=q_1",
        }),
      ),
    ).toEqual({
      surface: "chat",
      search: { session: "chat_1", question: "q_1" },
    });
  });

  it("adds the question when a room link leaves it out", () => {
    expect(
      conversationTarget(
        card({ deep_link_url: "/comms?room=room_1", question_id: "q_1" }),
      ),
    ).toEqual({
      surface: "comms",
      search: { room: "room_1", question: "q_1" },
    });
  });

  it("builds the target from ids and ignores links to anywhere else", () => {
    expect(
      conversationTarget(
        card({
          chat_session_id: "chat_1",
          question_id: "q_1",
          deep_link_url: "https://example.com/chat?session=other",
        }),
      ),
    ).toEqual({
      surface: "chat",
      search: { session: "chat_1", question: "q_1" },
    });
    expect(conversationTarget(card({}))).toBeNull();
  });
});
