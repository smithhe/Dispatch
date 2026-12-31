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
  const room = {
    surface: "comms",
    search: { room: "room_1", question: "q_1" },
  };
  const chat = {
    surface: "chat",
    search: { session: "chat_1", question: "q_1" },
  };

  it("sends room cards to their room, never to the chat that opened it", () => {
    expect(
      conversationTarget(
        card({
          source_kind: "comms",
          comms_room_id: "room_1",
          chat_session_id: "chat_1",
          question_id: "q_1",
          deep_link_url: "/chat?session=chat_1&question=q_1",
        }),
      ),
    ).toEqual(room);
  });

  it("adds the question when a room link leaves it out", () => {
    expect(
      conversationTarget(
        card({
          source_kind: "comms",
          deep_link_url: "/comms?room=room_1",
          question_id: "q_1",
        }),
      ),
    ).toEqual(room);
  });

  it("opens a room escalation without a question at the room itself", () => {
    expect(
      conversationTarget(
        card({ source_kind: "comms", comms_room_id: "room_1" }),
      ),
    ).toEqual({ surface: "comms", search: { room: "room_1" } });
  });

  it("sends chat questions to their chat and ignores links to anywhere else", () => {
    expect(
      conversationTarget(
        card({
          source_kind: "chat",
          deep_link_url: "/chat?session=chat_1&question=q_1",
        }),
      ),
    ).toEqual(chat);
    expect(
      conversationTarget(
        card({
          source_kind: "chat",
          chat_session_id: "chat_1",
          question_id: "q_1",
          deep_link_url: "https://example.com/chat?session=other",
        }),
      ),
    ).toEqual(chat);
  });

  it("has nowhere to send ticket work", () => {
    expect(
      conversationTarget(card({ source_kind: "ticket", ticket_id: "ticket_1" })),
    ).toBeNull();
    expect(conversationTarget(card({}))).toBeNull();
  });
});
