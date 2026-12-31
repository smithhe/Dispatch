import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { act, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import {
  ApiError,
  type ChatSessionStreamOptions,
  type DispatchApiClient,
} from "../api/client";
import { WorkspaceApiProvider } from "../api/workspace";
import { makeQuestion } from "../test/agentQuestionFixture";
import type {
  AgentChatEventItem,
  AgentChatMessageItem,
  AgentChatSessionSummary,
  AgentChatTurnItem,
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
  turn_id?: string,
): AgentChatEventItem => ({
  org_id: "org_demo",
  session_id: "chat_1",
  turn_id,
  seq,
  event_type,
  payload,
  created_at: at(minute),
});

const turn = (
  turn_seq: number,
  minute: number,
  status: AgentChatTurnItem["status"],
  changes: Partial<AgentChatTurnItem> = {},
): AgentChatTurnItem => ({
  id: `turn_${turn_seq}`,
  session_id: "chat_1",
  turn_seq,
  mode: "send",
  status,
  created_at: at(minute),
  completed_at: at(minute),
  ...changes,
});

function renderPanel({
  messages = [
    message(1, 0, "Two regions are ready."),
    message(2, 4, "I will wait for you."),
  ],
  questions = [],
  events = [],
  turns = [],
  hasMore = false,
  ...props
}: {
  messages?: AgentChatMessageItem[];
  questions?: AgentQuestionItem[];
  events?: AgentChatEventItem[];
  turns?: AgentChatTurnItem[];
  hasMore?: boolean;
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
    getChatSession: vi.fn(async (id: string) => ({
      session: { ...session, id },
      messages,
      questions: current,
      has_more: hasMore,
      oldest_seq: messages[0]?.seq,
    })),
    listChatTurns: vi.fn(async (id: string) => ({
      session_id: id,
      turns,
      has_more: false,
    })),
    listChatEvents: vi.fn(async (id: string) => ({
      session_id: id,
      events,
      latest_seq: events.at(-1)?.seq ?? 1,
    })),
    updateChatSession: vi.fn<DispatchApiClient["updateChatSession"]>(
      async () => session,
    ),
    createChatTurn: vi.fn<DispatchApiClient["createChatTurn"]>(),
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
  const queryClient = new QueryClient();
  const panel = (sessionId: string) => (
    <WorkspaceApiProvider client={client as unknown as DispatchApiClient}>
      <QueryClientProvider client={queryClient}>
        <AgentChatPanel controlledSessionId={sessionId} {...props} />
      </QueryClientProvider>
    </WorkspaceApiProvider>
  );
  const { rerender } = render(panel("chat_1"));
  return {
    user: userEvent.setup(),
    client,
    showSession: (sessionId: string) => rerender(panel(sessionId)),
    emit: (item: AgentChatEventItem) => act(() => stream!.onEvent(item)),
    emitStreamState: (state: "open" | "error") =>
      act(() => stream!.onStateChange?.(state)),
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

  it("leaves room questions to Agent Comms", async () => {
    renderPanel({
      onOpenCommsRoom: vi.fn(),
      questions: [
        makeQuestion(),
        makeQuestion({
          id: "q_room",
          title: "Which region goes first?",
          source_kind: "comms",
          comms_room_id: "room_1",
          comms_room_title: "Release sync",
        }),
      ],
    });
    expect(await questionCard()).toBeInTheDocument();
    expect(screen.queryByText("Which region goes first?")).toBeNull();
    expect(screen.queryByText(/Release sync/)).toBeNull();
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
    expect(onOpenCommsRoom).toHaveBeenCalledExactlyOnceWith("room_1");

    const note = screen
      .getByText("Room outcome sent to Lead Engineer")
      .closest("details")!;
    expect(note.open).toBe(false);
    expect(note).toHaveTextContent("Ship on Monday.");
  });
});

/** The given elements must appear in this order. */
function expectInOrder(...elements: Element[]) {
  for (const [index, element] of elements.slice(1).entries()) {
    expect(
      elements[index]!.compareDocumentPosition(element) &
        Node.DOCUMENT_POSITION_FOLLOWING,
    ).toBeTruthy();
  }
}

describe("AgentChatPanel failed and interrupted turns", () => {
  const failedTool = (seq: number, turnId: string, tool_name: string) =>
    event(
      seq,
      1,
      "tool_call_completed",
      {
        call_id: `call_${seq}`,
        tool_name,
        succeeded: false,
        summary: "Room limit reached",
      },
      turnId,
    );

  it("keeps each ended turn under the message that started it", async () => {
    const { user } = renderPanel({
      messages: [
        message(1, 0, "First request", "owner"),
        message(2, 2, "Second request", "owner"),
        message(3, 4, "Third request", "owner"),
        message(4, 5, "All done."),
      ],
      turns: [
        // Stopped before it wrote anything, and without a recorded reason.
        turn(1, 0, "interrupted", { owner_message_id: "msg_1" }),
        turn(2, 2, "failed", {
          owner_message_id: "msg_2",
          error_summary: "Provider quota exceeded",
        }),
        turn(3, 4, "completed", {
          owner_message_id: "msg_3",
          agent_message_id: "msg_4",
        }),
      ],
      events: [
        failedTool(2, "turn_2", "MCP Tool open_agent_room"),
        failedTool(3, "turn_3", "github:list_issues"),
      ],
    });
    const failure = await screen.findByText("Provider quota exceeded");
    const failedToolCard = screen.getByTestId("tool-card-call_2");
    const recoveredToolCard = screen.getByTestId("tool-card-call_3");
    expectInOrder(
      screen.getByText("First request"),
      screen.getByText("Interrupted"),
      screen.getByText("Second request"),
      failedToolCard,
      failure,
      screen.getByText("Third request"),
      recoveredToolCard,
      screen.getByText("All done."),
    );

    // Names and reasons are on screen without expanding anything.
    expect(within(failedToolCard).getByText("open_agent_room")).toHaveAttribute(
      "title",
      "MCP Tool open_agent_room",
    );
    expect(
      within(recoveredToolCard).getByText("github:list_issues"),
    ).toBeInTheDocument();
    expect(
      within(recoveredToolCard).getByText("Room limit reached"),
    ).toBeInTheDocument();

    const bubble = failure.closest<HTMLElement>(".agent-chat-bubble")!;
    await user.click(
      within(bubble).getByRole("button", { name: "Copy error details" }),
    );
    expect(await navigator.clipboard.readText()).toBe(
      [
        "Turn Failed: Provider quota exceeded",
        "Failed tool: open_agent_room - Room limit reached",
        "Agent: Lead Engineer",
        "Session: chat_1",
        "Turn: turn_2",
        `Time: ${at(2)}`,
      ].join("\n"),
    );
    await user.click(
      screen.getByRole("button", {
        name: "Copy error details for github:list_issues",
      }),
    );
    expect(await navigator.clipboard.readText()).toContain(
      "Failed tool: github:list_issues - Room limit reached",
    );
  });

  it.each([
    { hasMore: true, shown: false },
    { hasMore: false, shown: true },
  ])(
    "holds back a turn older than the loaded messages only while history remains: $hasMore",
    async ({ hasMore, shown }) => {
      renderPanel({
        hasMore,
        messages: [message(9, 4, "Latest message", "owner")],
        turns: [
          turn(1, 0, "failed", {
            owner_message_id: "msg_1",
            error_summary: "Old failure",
          }),
        ],
        events: [failedTool(2, "turn_1", "ask_question")],
      });
      await screen.findByText("Latest message");
      if (shown) {
        expect(await screen.findByText("Old failure")).toBeInTheDocument();
      } else {
        await screen.findByText("Live");
        expect(screen.queryByText("Old failure")).toBeNull();
        expect(screen.queryByText("ask_question")).toBeNull();
      }
    },
  );
});

describe("AgentChatPanel error banners", () => {
  it("keeps an action error until it is retried or dismissed", async () => {
    const { user, client } = renderPanel();
    client.updateChatSession.mockRejectedValueOnce(
      new ApiError(500, "internal", "Pin did not save"),
    );
    await user.click(await screen.findByRole("button", { name: "Pin" }));
    expect(await screen.findByRole("alert")).toHaveTextContent(
      "Pin did not save",
    );

    // Unrelated work, even when it succeeds, leaves it alone.
    await user.click(screen.getByRole("button", { name: "Rename" }));
    await user.click(screen.getByRole("button", { name: "Save" }));
    await screen.findByRole("button", { name: "Rename" });
    expect(screen.getByRole("alert")).toHaveTextContent("Pin did not save");
    await user.click(screen.getByRole("button", { name: "Copy error details" }));
    expect(await navigator.clipboard.readText()).toMatch(
      /^Pin chat failed: Pin did not save\nSession: chat_1\nTime: /,
    );

    client.updateChatSession.mockRejectedValueOnce(
      new ApiError(500, "internal", "Still not saved"),
    );
    await user.click(screen.getByRole("button", { name: "Retry" }));
    expect(await screen.findByText("Still not saved")).toBeInTheDocument();
    expect(client.updateChatSession.mock.lastCall?.[1]).toMatchObject({
      pinned: true,
    });
    await user.click(screen.getByRole("button", { name: "Dismiss error" }));
    expect(screen.queryByRole("alert")).toBeNull();
  });

  it("resends or dismisses a message that failed to send", async () => {
    const { user, client } = renderPanel();
    client.createChatTurn.mockRejectedValue(
      new ApiError(503, "unavailable", "Agent is offline"),
    );
    await screen.findByText("I will wait for you.");
    await user.type(screen.getByRole("textbox"), "Ship it{Enter}");
    await screen.findByText("Agent is offline");
    await user.click(screen.getByRole("button", { name: "Retry" }));
    await waitFor(() => expect(client.createChatTurn).toHaveBeenCalledTimes(2));
    expect(client.createChatTurn.mock.lastCall?.[1]).toMatchObject({
      content: "Ship it",
    });
    await user.click(
      await screen.findByRole("button", { name: "Dismiss error" }),
    );
    expect(screen.queryByText("Agent is offline")).toBeNull();
  });

  it("retries a failed send with the edited draft", async () => {
    const { user, client } = renderPanel();
    client.createChatTurn.mockRejectedValueOnce(
      new ApiError(503, "unavailable", "Agent is offline"),
    );
    await screen.findByText("I will wait for you.");
    const composer = screen.getByRole("textbox");
    await user.type(composer, "Ship it{Enter}");
    await screen.findByText("Agent is offline");
    client.createChatTurn.mockResolvedValueOnce({
      session,
      owner_message: message(3, 5, "Ship it today", "owner"),
      turn: turn(1, 5, "completed"),
    });
    await user.type(composer, " today");
    await user.click(screen.getByRole("button", { name: "Retry" }));
    await waitFor(() => expect(composer).toHaveValue(""));
    expect(client.createChatTurn.mock.lastCall?.[1]).toMatchObject({
      content: "Ship it today",
    });
    expect(screen.queryByText("Agent is offline")).toBeNull();
  });

  it("keeps a send error dismissed after another session's is dismissed", async () => {
    const { user, client, showSession } = renderPanel();
    client.createChatTurn.mockRejectedValue(
      new ApiError(503, "unavailable", "Agent is offline"),
    );
    const failAndDismiss = async () => {
      await screen.findByText("I will wait for you.");
      await user.type(screen.getByRole("textbox"), "Ship it{Enter}");
      await screen.findByText("Agent is offline");
      await user.click(screen.getByRole("button", { name: "Dismiss error" }));
      expect(screen.queryByText("Agent is offline")).toBeNull();
    };
    await failAndDismiss();
    showSession("chat_2");
    await failAndDismiss();
    showSession("chat_1");
    await screen.findByText("I will wait for you.");
    expect(screen.queryByText("Agent is offline")).toBeNull();
  });

  it("reports a lost live stream until it is back or dismissed", async () => {
    const { user, client, emitStreamState } = renderPanel();
    await screen.findByText("Live");
    emitStreamState("error");
    expect(screen.getByRole("alert")).toHaveTextContent(
      "Live updates disconnected",
    );
    await user.click(screen.getByRole("button", { name: "Dismiss error" }));
    expect(screen.queryByRole("alert")).toBeNull();
    // Reconnecting stays possible once the banner is gone.
    await user.click(screen.getByRole("button", { name: "Reconnect" }));
    expect(client.openChatSessionStream).toHaveBeenCalledTimes(2);
  });

  it("does not carry a lost live stream over to a cached session", async () => {
    const { client, emitStreamState, showSession } = renderPanel();
    await screen.findByText("Live");
    showSession("chat_2");
    await screen.findByText("Live");
    emitStreamState("error");
    expect(screen.getByRole("alert")).toBeInTheDocument();
    // The next stream has yet to report any state.
    client.openChatSessionStream.mockReturnValueOnce({ close: vi.fn() });
    showSession("chat_1");
    expect(client.openChatSessionStream).toHaveBeenCalledTimes(3);
    expect(screen.queryByRole("alert")).toBeNull();
  });

  it("stays live when the open session is selected again", async () => {
    const { user, client } = renderPanel();
    await screen.findByText("Live");
    await user.click(
      await screen.findByRole("button", { name: /^Release planning/ }),
    );
    expect(screen.getByText("Live")).toBeInTheDocument();
    expect(client.openChatSessionStream).toHaveBeenCalledOnce();
  });
});
