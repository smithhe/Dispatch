import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { act, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import type { ChatSessionStreamOptions, DispatchApiClient } from "../api/client";
import { WorkspaceApiProvider } from "../api/workspace";
import { makeQuestion } from "../test/agentQuestionFixture";
import type {
  AgentChatEventItem,
  AgentChatMessageItem,
  AgentChatSessionSummary,
  AgentQuestionItem,
} from "../types";
import { AgentChatPanel, type AgentChatPanelProps } from "./AgentChatPanel";

const at = (minute: number) => `2026-12-27T18:0${minute}:00Z`;

const session: AgentChatSessionSummary = {
  id: "chat_1",
  org_id: "org_demo",
  agent_id: "agent_lead",
  agent_name: "Lead Engineer",
  agent_role: "lead_engineer",
  agent_runtime_kind: "codex",
  agent_status: "active",
  scope_kind: "workspace",
  title: "Release planning",
  status: "active",
  pinned: false,
  needs_attention: false,
  message_count: 2,
  latest_event_seq: 1,
  last_read_seq: 1,
  unread_count: 0,
  created_at: at(0),
  updated_at: at(4),
  last_message_at: at(4),
};

const message = (
  seq: number,
  minute: number,
  content: string,
  role: AgentChatMessageItem["role"] = "agent",
): AgentChatMessageItem => ({
  id: `msg_${seq}`,
  session_id: "chat_1",
  seq,
  role,
  status: "completed",
  content,
  created_at: at(minute),
});

const event = (
  seq: number,
  minute: number,
  event_type: string,
  payload: unknown,
): AgentChatEventItem => ({
  org_id: "org_demo",
  session_id: "chat_1",
  seq,
  event_type,
  payload,
  created_at: at(minute),
});

function renderPanel({
  messages = [
    message(1, 0, "Two regions are ready."),
    message(2, 4, "I will wait for you."),
  ],
  questions = [],
  events = [],
  ...props
}: {
  messages?: AgentChatMessageItem[];
  questions?: AgentQuestionItem[];
  events?: AgentChatEventItem[];
} & Partial<AgentChatPanelProps> = {}) {
  let current = questions;
  let stream: ChatSessionStreamOptions | undefined;
  const settle = (id: string, changes: Partial<AgentQuestionItem>) => {
    const settled = { ...current.find((q) => q.id === id)!, ...changes };
    current = current.map((q) => (q.id === id ? settled : q));
    return settled;
  };
  const client = {
    listAgentsAndTeams: vi.fn(async () => ({
      org_id: "org_demo",
      teams: [],
      agents: [],
    })),
    listProviders: vi.fn(async () => ({ org_id: "org_demo", providers: [] })),
    listChatProviders: vi.fn(async () => ({ providers: [] })),
    listChatSkills: vi.fn(async () => ({ commands: [], skills: [] })),
    listChatSessions: vi.fn(async () => ({
      org_id: "org_demo",
      sessions: [session],
    })),
    getChatSession: vi.fn(async () => ({
      session,
      messages,
      questions: current,
      has_more: false,
      oldest_seq: messages[0]?.seq,
    })),
    listChatTurns: vi.fn(async () => ({
      session_id: "chat_1",
      turns: [],
      has_more: false,
    })),
    listChatEvents: vi.fn(async () => ({
      session_id: "chat_1",
      events,
      latest_seq: events.at(-1)?.seq ?? 1,
    })),
    markChatSessionRead: vi.fn(async () => ({ session })),
    openChatSessionStream: vi.fn(
      (_id: string, options: ChatSessionStreamOptions) => {
        stream = options;
        options.onStateChange?.("open");
        return { close: vi.fn() };
      },
    ),
    answerQuestion: vi.fn<DispatchApiClient["answerQuestion"]>(
      async (id, body) =>
        settle(id, { status: "answered", answers: body.answers }),
    ),
    dismissQuestion: vi.fn<DispatchApiClient["dismissQuestion"]>(async (id) =>
      settle(id, { status: "dismissed" }),
    ),
  };
  render(
    <WorkspaceApiProvider client={client as unknown as DispatchApiClient}>
      <QueryClientProvider client={new QueryClient()}>
        <AgentChatPanel controlledSessionId="chat_1" {...props} />
      </QueryClientProvider>
    </WorkspaceApiProvider>,
  );
  return {
    user: userEvent.setup(),
    client,
    emit: (item: AgentChatEventItem) => act(() => stream!.onEvent(item)),
    setQuestions: (next: AgentQuestionItem[]) => {
      current = next;
    },
  };
}

const questionCard = () =>
  screen.findByRole("region", { name: "Pick a rollout plan" });

describe("AgentChatPanel inline questions", () => {
  it("answers a question where it was asked in the thread", async () => {
    const { user, client } = renderPanel({
      questions: [makeQuestion({ created_at: at(2) })],
    });
    const card = await questionCard();
    expect(
      card.compareDocumentPosition(screen.getByText("Two regions are ready.")) &
        Node.DOCUMENT_POSITION_PRECEDING,
    ).toBeTruthy();
    expect(
      card.compareDocumentPosition(screen.getByText("I will wait for you.")) &
        Node.DOCUMENT_POSITION_FOLLOWING,
    ).toBeTruthy();

    await user.click(within(card).getByRole("radio", { name: "Canary first" }));
    await user.click(within(card).getByRole("button", { name: "Submit answer" }));
    expect(client.answerQuestion).toHaveBeenCalledExactlyOnceWith(
      "q_1",
      { answers: [{ question_id: "plan", selected_option_ids: ["canary"] }] },
      expect.anything(),
    );
    expect(
      await within(card).findByRole("list", { name: "Selected answers" }),
    ).toHaveTextContent("Canary first");
    expect(within(card).queryByRole("form")).toBeNull();
  });

  it("links a question bridged from a room back to it", async () => {
    const onOpenCommsRoom = vi.fn();
    const { user, client } = renderPanel({
      onOpenCommsRoom,
      questions: [
        makeQuestion({
          source_kind: "comms",
          comms_room_id: "room_1",
          comms_room_title: "Release sync",
        }),
      ],
    });
    const card = await questionCard();
    expect(within(card).getByText("From room: Release sync")).toBeInTheDocument();
    await user.click(within(card).getByRole("button", { name: "View room" }));
    expect(onOpenCommsRoom).toHaveBeenCalledWith("room_1", "q_1");

    await user.click(within(card).getByRole("button", { name: "Dismiss" }));
    expect(client.dismissQuestion).toHaveBeenCalledOnce();
    expect(await within(card).findByText("Dismissed")).toBeInTheDocument();
  });

  it("adds a question asked while the thread is open", async () => {
    const { client, emit, setQuestions } = renderPanel();
    await screen.findByText("I will wait for you.");
    await waitFor(() => expect(client.openChatSessionStream).toHaveBeenCalled());
    setQuestions([makeQuestion({ created_at: at(5) })]);
    emit(event(2, 5, "question_requested", { question_id: "q_1" }));
    expect(await questionCard()).toBeInTheDocument();
  });

  it("focuses the question a link names", async () => {
    renderPanel({ linkedQuestionId: "q_1", questions: [makeQuestion()] });
    const card = await questionCard();
    await waitFor(() => expect(card).toHaveFocus());
  });
});

describe("AgentChatPanel room outcomes", () => {
  it("shows how a closed room turned out and keeps the relayed message out of the owner's voice", async () => {
    const onOpenCommsRoom = vi.fn();
    const relayed =
      "[System Bridge: Agent room 'Release sync' closed] Ship on Monday.";
    const { user } = renderPanel({
      onOpenCommsRoom,
      messages: [
        message(1, 0, "I opened a room with QA."),
        message(2, 4, relayed, "owner"),
      ],
      events: [
        event(2, 1, "comms_room_opened", {
          room_id: "room_1",
          title: "Release sync",
        }),
        event(3, 3, "comms_room_closed", {
          room_id: "room_1",
          title: "Release sync",
          summary: "Ship on **Monday**.",
          closed_by_agent_name: "QA Lead",
        }),
      ],
    });
    const outcome = await screen.findByRole("region", {
      name: "Room closed: Release sync",
    });
    expect(outcome).toHaveTextContent("closed by QA Lead");
    expect(within(outcome).getByText("Monday").tagName).toBe("STRONG");
    // The outcome replaces the chip that said the room was opened.
    expect(screen.queryByText(/Opened Agent Comms room/)).toBeNull();
    await user.click(within(outcome).getByRole("button", { name: "View room" }));
    expect(onOpenCommsRoom.mock.lastCall?.[0]).toBe("room_1");

    const note = screen
      .getByText("Room outcome sent to Lead Engineer")
      .closest("details")!;
    expect(note.open).toBe(false);
    expect(note).toHaveTextContent("Ship on Monday.");
  });
});
