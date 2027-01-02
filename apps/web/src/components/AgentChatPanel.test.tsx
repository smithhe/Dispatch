import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import {
  act,
  fireEvent,
  render,
  screen,
  waitFor,
  within,
} from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import {
  ApiError,
  type ChatSessionStreamOptions,
  type DispatchApiClient,
} from "../api/client";
import { WorkspaceApiProvider } from "../api/workspace";
import { makeQuestion } from "../test/agentQuestionFixture";
import { createDeferred, makeAgent } from "../test/fakeClient";
import type {
  AgentChatEventItem,
  AgentChatMessageItem,
  AgentChatSessionSummary,
  AgentChatTurnItem,
  AgentQuestionItem,
  ChatProvidersResponse,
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

const steerableProvider: ChatProvidersResponse["providers"][number] = {
  provider_id: "codex",
  runtime_kind: "codex",
  display_name: "Codex",
  configured: true,
  models: [],
  capabilities: {
    supports_streaming: true,
    supports_session_resume: true,
    supports_steer: true,
    supports_interrupt: true,
    supports_mcp: true,
    supports_worktree_edits: true,
  },
};

function renderPanel({
  messages = [
    message(1, 0, "Two regions are ready."),
    message(2, 4, "I will wait for you."),
  ],
  questions = [],
  events = [],
  turns = [],
  hasMore = false,
  chatProviders = [],
  sessions = [session],
  ...props
}: {
  messages?: AgentChatMessageItem[];
  questions?: AgentQuestionItem[];
  events?: AgentChatEventItem[];
  turns?: AgentChatTurnItem[];
  hasMore?: boolean;
  chatProviders?: ChatProvidersResponse["providers"];
  sessions?: AgentChatSessionSummary[];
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
      agents: [makeAgent()],
    })),
    listProviders: vi.fn(async () => ({ org_id: "org_demo", providers: [] })),
    listChatProviders: vi.fn(async () => ({ providers: chatProviders })),
    listChatSkills: vi.fn(async () => ({ commands: [], skills: [] })),
    listChatSessions: vi.fn(async () => ({
      org_id: "org_demo",
      sessions,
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
    createChatSession: vi.fn<DispatchApiClient["createChatSession"]>(),
    createChatTurn: vi.fn<DispatchApiClient["createChatTurn"]>(),
    steerChatTurn: vi.fn<DispatchApiClient["steerChatTurn"]>(),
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
  const panel = (
    sessionId: string,
    changes: Partial<AgentChatPanelProps> = {},
  ) => (
    <WorkspaceApiProvider client={client as unknown as DispatchApiClient}>
      <QueryClientProvider client={queryClient}>
        <AgentChatPanel
          controlledSessionId={sessionId}
          {...props}
          {...changes}
        />
      </QueryClientProvider>
    </WorkspaceApiProvider>
  );
  const { rerender } = render(panel("chat_1"));
  return {
    user: userEvent.setup(),
    client,
    showSession: (sessionId: string, changes?: Partial<AgentChatPanelProps>) =>
      rerender(panel(sessionId, changes)),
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

describe("AgentChatPanel message length", () => {
  // Far fewer characters than the limit of 8,192 bytes, but more bytes.
  it.each([
    ["CJK", "界".repeat(2731), "8,193 / 8,192 bytes"],
    ["emoji", "🚀".repeat(2049), "8,196 / 8,192 bytes"],
  ])("is limited in UTF-8 bytes for %s", async (_script, text, count) => {
    const { user, client } = renderPanel({
      turns: [turn(1, 5, "running", { completed_at: undefined })],
      chatProviders: [steerableProvider],
    });
    const steer = async () => await screen.findByRole("button", { name: "Steer" });
    await screen.findByText("I will wait for you.");
    const composer = screen.getByRole("textbox");
    fireEvent.change(composer, { target: { value: text } });

    expect(screen.getByRole("alert")).toHaveTextContent(
      "This message exceeds the 8,192-byte limit.",
    );
    expect(screen.getByText(count)).toBeVisible();
    expect(composer).toBeInvalid();
    expect(composer).toHaveAccessibleDescription(new RegExp(`${count}$`));
    expect(screen.getByRole("button", { name: "Queue" })).toBeDisabled();
    expect(await steer()).toBeDisabled();
    await user.type(composer, "{Enter}");
    expect(client.createChatTurn).not.toHaveBeenCalled();
    expect(composer).toHaveValue(text);

    // Exactly as long as the server allows. What surrounds the text is not sent.
    const fitting = `${"界".repeat(2730)}ok`;
    fireEvent.change(composer, { target: { value: `\n${fitting} \u0085` } });
    expect(screen.queryByRole("alert")).toBeNull();
    expect(composer).toBeValid();
    expect(screen.getByText("8,192 / 8,192 bytes")).toBeVisible();
    expect(await steer()).toBeEnabled();
    client.createChatTurn.mockReturnValue(new Promise(() => {}));
    await user.type(composer, "{Enter}");
    await waitFor(() =>
      expect(client.createChatTurn).toHaveBeenCalledWith(
        "chat_1",
        { content: fitting, mode: "send" },
        expect.anything(),
      ),
    );
  });
});

describe("AgentChatPanel draft", () => {
  // The server trims U+0085 off a message but leaves U+FEFF, unlike `String.prototype.trim`.
  it.each([
    ["Queue", "U+0085", "\u0085Go ahead\u0085", "Go ahead"],
    ["Queue", "U+FEFF", "\uFEFFGo ahead\uFEFF", "\uFEFFGo ahead\uFEFF"],
    ["Steer", "U+0085", "\u0085Go ahead\u0085", "Go ahead"],
    ["Steer", "U+FEFF", "\uFEFFGo ahead\uFEFF", "\uFEFFGo ahead\uFEFF"],
  ])("is cleared after %s with %s around it", async (action, _char, draft, content) => {
    const running = turn(1, 5, "running", { completed_at: undefined });
    const { user, client } = renderPanel({
      turns: [running],
      chatProviders: [steerableProvider],
    });
    const owner_message = message(3, 5, content, "owner");
    client.createChatTurn.mockResolvedValue({
      session,
      owner_message,
      turn: turn(2, 5, "queued", { completed_at: undefined }),
    });
    client.steerChatTurn.mockResolvedValue({
      session,
      owner_message,
      steer_turn: turn(2, 5, "completed", { mode: "steer" }),
      target_turn_id: running.id,
      delivered: true,
    });
    await screen.findByText("I will wait for you.");
    const composer = screen.getByRole("textbox");
    fireEvent.change(composer, { target: { value: draft } });
    await user.click(await screen.findByRole("button", { name: action }));

    await waitFor(() => expect(composer).toHaveValue(""));
    const [sent, unused] =
      action === "Steer"
        ? [client.steerChatTurn, client.createChatTurn]
        : [client.createChatTurn, client.steerChatTurn];
    expect(sent).toHaveBeenCalledOnce();
    expect(sent.mock.lastCall).toContainEqual(
      expect.objectContaining({ content }),
    );
    expect(unused).not.toHaveBeenCalled();
  });
});

describe("AgentChatPanel live turns", () => {
  /** Renders a panel whose open chat has streamed text, a tool call, and an approval. */
  async function renderLiveTurn(props: Parameters<typeof renderPanel>[0] = {}) {
    const panel = renderPanel(props);
    await screen.findByText("Live");
    panel.emit(event(2, 5, "turn_started", {}, "turn_1"));
    panel.emit(
      event(3, 5, "delta_text", { delta: "Rolling out to" }, "turn_1"),
    );
    panel.emit(
      event(
        4,
        5,
        "tool_call_completed",
        {
          call_id: "call_1",
          tool_name: "deploy",
          succeeded: false,
          summary: "deploy failed",
        },
        "turn_1",
      ),
    );
    panel.emit(
      event(
        5,
        5,
        "approval_requested",
        {
          decision_card_id: "card_1",
          action: "git_push",
          summary: "Push the release branch",
        },
        "turn_1",
      ),
    );
    expectLiveTurn();
    return panel;
  }
  function expectLiveTurn() {
    expect(screen.getByText("Rolling out to")).toBeInTheDocument();
    expect(screen.getByText("deploy failed")).toBeInTheDocument();
    expect(
      screen.getByRole("region", { name: /^Approval request: / }),
    ).toHaveTextContent("Push the release branch");
  }
  const openRow = () =>
    screen.findByRole("button", { name: /^Release planning/ });

  it("survive a click on the chat that is already open", async () => {
    const onSessionSelect = vi.fn();
    const { user, client, emit } = await renderLiveTurn({ onSessionSelect });
    await user.click(await openRow());

    expectLiveTurn();
    expect(onSessionSelect).toHaveBeenCalledExactlyOnceWith("chat_1");
    expect(client.openChatSessionStream).toHaveBeenCalledOnce();
    emit(event(6, 5, "delta_text", { delta: " both regions" }, "turn_1"));
    expect(screen.getByText("Rolling out to both regions")).toBeInTheDocument();
  });

  it("survive a detour through the new chat form", async () => {
    const { user } = await renderLiveTurn();
    await user.click(screen.getByRole("button", { name: "+ New Chat" }));
    await screen.findByRole("form", { name: "New agent chat session" });
    await user.click(await openRow());

    expect(screen.queryByRole("form")).toBeNull();
    expectLiveTurn();
  });

  it("survive a change of scope that keeps the chat open", async () => {
    const { client, showSession } = await renderLiveTurn();
    // As when the workspace's org becomes known.
    showSession("chat_1", { orgId: "org_demo" });
    await waitFor(() =>
      expect(client.openChatSessionStream).toHaveBeenCalledTimes(2),
    );
    await screen.findByText("I will wait for you.");
    expectLiveTurn();
  });

  it("do not follow the owner into another chat", async () => {
    const { showSession } = await renderLiveTurn();
    showSession("chat_2");
    await screen.findByText("I will wait for you.");
    for (const text of ["Rolling out to", "deploy failed"]) {
      expect(screen.queryByText(text)).toBeNull();
    }
    expect(
      screen.queryByRole("region", { name: /^Approval request: / }),
    ).toBeNull();
  });

  it("stay on screen with the transcript when refreshing it fails", async () => {
    const { user, client, emit } = await renderLiveTurn();
    client.getChatSession.mockRejectedValue(
      new ApiError(503, "unavailable", "The store is offline."),
    );
    emit(event(6, 5, "checkpoint_created", {}, "turn_1"));

    const alert = await screen.findByRole("alert");
    expect(alert).toHaveTextContent(
      "Unable to refresh this chat: The store is offline.",
    );
    expectLiveTurn();
    expect(screen.getByText("I will wait for you.")).toBeInTheDocument();
    emit(event(7, 5, "delta_text", { delta: " both regions" }, "turn_1"));
    expect(screen.getByText("Rolling out to both regions")).toBeInTheDocument();

    client.getChatSession.mockResolvedValue({
      session,
      messages: [message(3, 6, "Refreshed.")],
      questions: [],
      has_more: false,
      oldest_seq: 3,
    });
    client.listChatTurns.mockClear();
    await user.click(within(alert).getByRole("button", { name: "Retry" }));
    expect(await screen.findByText("Refreshed.")).toBeInTheDocument();
    expect(screen.queryByRole("alert")).toBeNull();
    expect(client.listChatTurns).toHaveBeenCalledOnce();
  });

  it("stay on screen when only the turns cannot be refreshed", async () => {
    const { user, client, emit } = await renderLiveTurn();
    const listTurns = client.listChatTurns.getMockImplementation()!;
    client.listChatTurns.mockRejectedValue(
      new ApiError(503, "unavailable", "The store is offline."),
    );
    emit(event(6, 5, "checkpoint_created", {}, "turn_1"));

    const alert = await screen.findByRole("alert");
    expect(alert).toHaveTextContent(
      "Unable to refresh this chat: The store is offline.",
    );
    expectLiveTurn();
    expect(screen.getByText("I will wait for you.")).toBeInTheDocument();

    // Still failing, and still saying so.
    client.listChatTurns.mockClear();
    await user.click(within(alert).getByRole("button", { name: "Retry" }));
    await waitFor(() => expect(client.listChatTurns).toHaveBeenCalledOnce());
    await waitFor(() =>
      expect(
        within(screen.getByRole("alert")).getByRole("button", {
          name: "Retry",
        }),
      ).toBeEnabled(),
    );

    client.listChatTurns.mockImplementation(listTurns);
    await user.click(
      within(screen.getByRole("alert")).getByRole("button", { name: "Retry" }),
    );
    await waitFor(() => expect(screen.queryByRole("alert")).toBeNull());
    expect(client.listChatTurns).toHaveBeenCalledTimes(2);
    expectLiveTurn();
  });

  it("says that the turns are missing when they fail to load with the chat", async () => {
    const { user, client, showSession } = renderPanel();
    await screen.findByText("I will wait for you.");
    const listTurns = client.listChatTurns.getMockImplementation()!;
    client.listChatTurns.mockRejectedValue(
      new ApiError(503, "unavailable", "The store is offline."),
    );
    showSession("chat_2");

    const alert = await screen.findByRole("alert");
    expect(alert).toHaveTextContent(
      "Unable to load chat turns: The store is offline.",
    );
    expect(screen.getByText("I will wait for you.")).toBeInTheDocument();

    client.listChatTurns.mockImplementation(listTurns);
    await user.click(within(alert).getByRole("button", { name: "Retry" }));
    await waitFor(() => expect(screen.queryByRole("alert")).toBeNull());
  });

  it("says once that a listed chat failed to load, although its turns did not", async () => {
    const { client, showSession } = renderPanel({
      sessions: [session, { ...session, id: "chat_2", title: "Listed" }],
    });
    await screen.findByText("I will wait for you.");
    client.getChatSession.mockRejectedValue(
      new ApiError(503, "unavailable", "The store is offline."),
    );
    showSession("chat_2");

    expect(await screen.findByRole("alert")).toHaveTextContent(
      /^The store is offline\.$/,
    );
    await waitFor(() =>
      expect(client.listChatTurns).toHaveBeenLastCalledWith(
        "chat_2",
        expect.anything(),
      ),
    );
    await act(async () => {});
    // The list knows the chat, so it shows as one, with the error where its messages would be.
    expect(
      screen.getByRole("log", { name: "Transcript for Listed" }),
    ).toBeInTheDocument();
    expect(screen.queryByText("Unable to load chat session")).toBeNull();
    expect(screen.getAllByRole("alert")).toHaveLength(1);
  });

  it("keeps the chat list when refreshing it fails", async () => {
    const { user, client, emit } = await renderLiveTurn();
    client.listChatSessions.mockRejectedValue(new TypeError("Failed to fetch"));
    emit(event(6, 5, "checkpoint_created", {}, "turn_1"));

    const alert = await screen.findByRole("alert");
    expect(alert).toHaveTextContent("Unable to refresh chats.");
    expect(await openRow()).toBeInTheDocument();

    client.listChatSessions.mockResolvedValue({
      org_id: "org_demo",
      sessions: [session],
    });
    await user.click(within(alert).getByRole("button", { name: "Retry" }));
    await waitFor(() => expect(screen.queryByRole("alert")).toBeNull());
  });

  it("keeps saying what could not be refreshed while the owner goes on", async () => {
    const { user, client, emit } = await renderLiveTurn({
      questions: [makeQuestion()],
    });
    const card = await questionCard();
    const offline = new ApiError(503, "unavailable", "The store is offline.");
    client.listChatSessions.mockRejectedValue(offline);
    client.getChatSession.mockRejectedValue(offline);
    emit(event(6, 5, "checkpoint_created", {}, "turn_1"));
    const expectAlerts = () =>
      expect(
        screen.getAllByRole("alert").map((alert) => alert.textContent),
      ).toEqual([
        expect.stringContaining("Unable to refresh chats: "),
        expect.stringContaining("Unable to refresh this chat: "),
      ]);
    await waitFor(expectAlerts);

    // No refetch may bring back an alert that an update took away.
    client.listChatSessions.mockReturnValue(new Promise(() => {}));
    client.getChatSession.mockReturnValue(new Promise(() => {}));
    client.updateChatSession.mockResolvedValue({
      ...session,
      title: "Release day",
    });
    await user.click(screen.getByRole("button", { name: "Rename" }));
    await user.type(
      screen.getByLabelText("Rename chat session"),
      " day{Enter}",
    );
    expect(
      await screen.findByRole("heading", { name: "Release day" }),
    ).toBeInTheDocument();
    expect(
      screen.getByRole("button", { name: /^Release day/ }),
    ).toBeInTheDocument();
    expectAlerts();

    await user.click(within(card).getByRole("radio", { name: "Canary first" }));
    await user.click(within(card).getByRole("button", { name: "Submit answer" }));
    expect(
      await within(card).findByRole("list", { name: "Selected answers" }),
    ).toBeInTheDocument();
    expectAlerts();
  });

  it.each(["getChatSession", "listChatTurns"] as const)(
    "keeps saying that %s failed after a message is sent, until it succeeds",
    async (read) => {
      const { user, client, emit } = await renderLiveTurn();
      const sent = message(3, 6, "Ship it", "owner");
      const chat = await client.getChatSession("chat_1");
      const refreshed = {
        getChatSession: { ...chat, messages: [...chat.messages, sent] },
        listChatTurns: await client.listChatTurns("chat_1"),
      };
      const refresh = createDeferred<never>();
      client[read].mockRejectedValue(
        new ApiError(503, "unavailable", "The store is offline."),
      );
      emit(event(6, 5, "turn_completed", {}, "turn_1"));
      const alert = await screen.findByRole("alert");
      const error = "Unable to refresh this chat: The store is offline.";
      expect(alert).toHaveTextContent(error);

      // No refetch may bring back an alert that the message took away.
      client[read].mockClear();
      client.getChatSession.mockResolvedValue(refreshed.getChatSession);
      client[read].mockReturnValue(refresh.promise);
      client.createChatTurn.mockResolvedValue({
        session: { ...session, message_count: 3 },
        owner_message: sent,
        turn: turn(2, 6, "completed"),
      });
      const composer = screen.getByRole("textbox");
      await user.type(composer, "Ship it{Enter}");
      await waitFor(() => expect(composer).toHaveValue(""));
      await waitFor(() => expect(client[read]).toHaveBeenCalled());
      expect(screen.getByText("Ship it")).toBeInTheDocument();
      expect(screen.getByText("I will wait for you.")).toBeInTheDocument();
      expect(screen.getByRole("alert")).toBe(alert);
      expect(alert).toHaveTextContent(error);

      refresh.resolve(refreshed[read] as never);
      await waitFor(() => expect(screen.queryByRole("alert")).toBeNull());
    },
  );

  it("keeps saying that the chats could not be refreshed after one is started", async () => {
    const { user, client, emit } = await renderLiveTurn();
    client.listChatSessions.mockRejectedValue(
      new ApiError(503, "unavailable", "The store is offline."),
    );
    emit(event(6, 5, "checkpoint_created", {}, "turn_1"));
    const alert = await screen.findByRole("alert");
    const error = "Unable to refresh chats: The store is offline.";
    expect(alert).toHaveTextContent(error);

    // No refetch may bring back an alert that the new chat took away.
    const refresh =
      createDeferred<Awaited<ReturnType<typeof client.listChatSessions>>>();
    client.listChatSessions.mockReturnValue(refresh.promise);
    const created = { ...session, id: "chat_2", title: "Release notes" };
    client.createChatSession.mockResolvedValue({
      session: created,
      messages: [],
    });
    await user.click(screen.getByRole("button", { name: "+ New Chat" }));
    const form = await screen.findByRole("form", {
      name: "New agent chat session",
    });
    await user.click(within(form).getByRole("button", { name: "Start Chat" }));
    expect(
      await screen.findByRole("button", { name: /^Release notes/ }),
    ).toBeInTheDocument();
    expect(await openRow()).toBeInTheDocument();
    expect(screen.getByRole("alert")).toBe(alert);
    expect(alert).toHaveTextContent(error);

    refresh.resolve({ org_id: "org_demo", sessions: [created, session] });
    await waitFor(() => expect(screen.queryByRole("alert")).toBeNull());
  });

  it("gives the error the whole pane when there is nothing to keep", async () => {
    const { client, showSession } = renderPanel();
    await screen.findByText("I will wait for you.");
    client.getChatSession.mockRejectedValue(
      new ApiError(503, "unavailable", "The store is offline."),
    );
    showSession("chat_2");

    expect(
      await screen.findByText("Unable to load chat session"),
    ).toBeInTheDocument();
    expect(screen.getByRole("alert")).toHaveTextContent(
      /^The store is offline\.$/,
    );
    expect(screen.queryByText("I will wait for you.")).toBeNull();
  });
});
