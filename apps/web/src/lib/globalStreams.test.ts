import { createElement } from "react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import {
  createMemoryHistory,
  createRootRoute,
  createRoute,
  createRouter,
  RouterProvider,
} from "@tanstack/react-router";
import { act, render, waitFor } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import type { ChatStreamState } from "../api/client";
import { WorkspaceApiProvider } from "../api/workspace";
import { ShellLayout } from "../components/ShellLayout";
import {
  createFakeWorkspace,
  makeChatEvent,
  makeChatSession,
  makeCommsEvent,
  makeRoomSnapshot,
  type FakeWorkspace,
} from "../test/fakeClient";
import type { CommsStreamEvent, OrgChatStreamEvent } from "../types";
import {
  useGlobalChatStream,
  type GlobalChatStreamContextValue,
} from "./globalChatStream";
import {
  createCommsStreamHub,
  snapshotRoom,
  useGlobalCommsStream,
  type GlobalCommsStreamContextValue,
} from "./globalCommsStream";

const SESSION = "chat_rollout";

/** Opens an empty page in the shell, returning what the shell's streams tell that page. */
async function openPage({ client, chatStream, commsStream }: FakeWorkspace) {
  const page: {
    chat?: GlobalChatStreamContextValue;
    comms?: GlobalCommsStreamContextValue | null;
  } = {};
  function Page() {
    page.chat = useGlobalChatStream();
    page.comms = useGlobalCommsStream();
    return null;
  }
  const rootRoute = createRootRoute({ component: ShellLayout });
  const router = createRouter({
    history: createMemoryHistory({ initialEntries: ["/page"] }),
    routeTree: rootRoute.addChildren([
      createRoute({
        getParentRoute: () => rootRoute,
        path: "/page",
        component: Page,
      }),
    ]),
  });
  const view = render(
    createElement(WorkspaceApiProvider, {
      client,
      children: createElement(
        QueryClientProvider,
        {
          client: new QueryClient({
            defaultOptions: { queries: { retry: false } },
          }),
        },
        createElement(RouterProvider, { router: router as never }),
      ),
    }),
  );
  await waitFor(() => {
    expect(chatStream.openCount()).toBe(1);
    expect(commsStream.openCount()).toBe(1);
  });
  return {
    chat: () => page.chat!,
    comms: () => page.comms!,
    unmount: view.unmount,
  };
}

/** A comms listener that keeps everything it is told. */
function createListener() {
  const events: CommsStreamEvent[] = [];
  const recoveries: CommsStreamEvent[] = [];
  const states: ChatStreamState[] = [];
  return {
    events,
    recoveries,
    states,
    onEvent: (event: CommsStreamEvent, isLagRecovery?: boolean) => {
      events.push(event);
      if (isLagRecovery) recoveries.push(event);
    },
    onStateChange: (state: ChatStreamState) => void states.push(state),
  };
}

describe("globalChatStream", () => {
  const turnEvent = (
    overrides: Partial<OrgChatStreamEvent> = {},
  ): OrgChatStreamEvent =>
    makeChatEvent({
      kind: "turn_running",
      turn_id: "turn_1",
      turn_status: "running",
      latest_event_seq: 5,
      ...overrides,
    });

  it("never replaces an event with an older one", async () => {
    const workspace = createFakeWorkspace({ chatSessions: [makeChatSession()] });
    const page = await openPage(workspace);

    workspace.chatStream.emit(
      turnEvent({
        kind: "turn_completed",
        turn_status: "completed",
        latest_event_seq: 8,
      }),
      turnEvent({ latest_event_seq: 6 }),
    );

    expect(page.chat().eventsBySession[SESSION]).toMatchObject({
      kind: "turn_completed",
      latest_event_seq: 8,
    });
    expect(page.chat().runningSessionIds).toEqual({});
  });

  it("is unchanged by a repeated event", async () => {
    const workspace = createFakeWorkspace({ chatSessions: [makeChatSession()] });
    const page = await openPage(workspace);
    const event = turnEvent({ unread_count: 4 });
    workspace.chatStream.emit(event);
    const before = page.chat().eventsBySession;

    workspace.chatStream.emit(event, { ...event });

    expect(page.chat().eventsBySession).toEqual(before);
    expect(page.chat().runningSessionIds).toEqual({ [SESSION]: true });
  });

  it("keeps each chat's events apart", async () => {
    const workspace = createFakeWorkspace({
      chatSessions: [makeChatSession(), makeChatSession({ id: "chat_other" })],
    });
    const page = await openPage(workspace);

    workspace.chatStream.emit(
      turnEvent(),
      makeChatEvent({
        session_id: "chat_other",
        kind: "approval_requested",
        latest_event_seq: 2,
      }),
    );

    expect(page.chat().eventsBySession).toMatchObject({
      [SESSION]: { kind: "turn_running", latest_event_seq: 5 },
      chat_other: { kind: "approval_requested", latest_event_seq: 2 },
    });
    expect(page.chat().runningSessionIds).toEqual({ [SESSION]: true });
  });

  it("replaces a stale running state with the snapshot sent after lag", async () => {
    const workspace = createFakeWorkspace({
      chatSessions: [makeChatSession(), makeChatSession({ id: "chat_other" })],
    });
    const page = await openPage(workspace);
    workspace.chatStream.emit(turnEvent());
    expect(page.chat().runningSessionIds).toEqual({ [SESSION]: true });

    workspace.chatStream.emit(
      makeChatEvent({
        kind: "session_snapshot",
        latest_event_seq: 9,
        active_turn_ids: [],
      }),
      makeChatEvent({
        session_id: "chat_other",
        kind: "session_snapshot",
        latest_event_seq: 3,
        active_turn_ids: ["turn_7"],
      }),
    );

    expect(page.chat().runningSessionIds).toEqual({ chat_other: true });
    expect(page.chat().eventsBySession[SESSION]?.latest_event_seq).toBe(9);
  });

  it("runs until the last of several turns ends", async () => {
    const workspace = createFakeWorkspace({ chatSessions: [makeChatSession()] });
    const page = await openPage(workspace);
    const completed = { kind: "turn_completed", turn_status: "completed" } as const;
    workspace.chatStream.emit(
      turnEvent({ turn_id: "turn_1", latest_event_seq: 5 }),
      turnEvent({ turn_id: "turn_2", latest_event_seq: 6 }),
      turnEvent({ ...completed, turn_id: "turn_1", latest_event_seq: 7 }),
    );
    expect(page.chat().runningSessionIds).toEqual({ [SESSION]: true });

    workspace.chatStream.emit(
      turnEvent({ ...completed, turn_id: "turn_2", latest_event_seq: 8 }),
    );
    expect(page.chat().runningSessionIds).toEqual({});
  });

  it("clears an event only once the page has caught up with it", async () => {
    const workspace = createFakeWorkspace({ chatSessions: [makeChatSession()] });
    const page = await openPage(workspace);
    workspace.chatStream.emit(turnEvent({ latest_event_seq: 8 }));

    act(() =>
      page.chat().clearSessionEvent(SESSION, {
        latestEventSeq: 7,
        lastReadSeq: 7,
      }),
    );
    expect(page.chat().eventsBySession).toHaveProperty(SESSION);

    act(() =>
      page.chat().clearSessionEvent(SESSION, {
        latestEventSeq: 8,
        lastReadSeq: 8,
      }),
    );
    expect(page.chat().eventsBySession).toEqual({});
  });

  it("closes both streams with the shell", async () => {
    const workspace = createFakeWorkspace();
    const page = await openPage(workspace);

    page.unmount();

    expect(workspace.chatStream.openCount()).toBe(0);
    expect(workspace.commsStream.openCount()).toBe(0);
  });
});

describe("globalCommsStream", () => {
  const messagePosted = (seq: number, room_id = "room_sync") =>
    makeCommsEvent({ event_type: "message_posted", room_id, seq });

  it("delivers every event to every listener in order", () => {
    const hub = createCommsStreamHub();
    const first = createListener();
    const second = createListener();
    hub.subscribe(first);
    hub.subscribe(second);
    const events = [messagePosted(1), messagePosted(2), messagePosted(3)];

    for (const event of events) hub.publishEvent(event);

    expect(first.events).toEqual(events);
    expect(second.events).toEqual(events);
  });

  it("delivers once to a listener that subscribed twice", () => {
    const hub = createCommsStreamHub();
    const listener = createListener();
    hub.subscribe(listener);
    hub.subscribe(listener);

    hub.publishEvent(messagePosted(1));

    expect(listener.events).toHaveLength(1);
  });

  it("tells a late listener the state and only the latest snapshot of each room", () => {
    const hub = createCommsStreamHub();
    hub.publishState("open");
    hub.publishEvent(makeRoomSnapshot({ title: "Old title" }));
    hub.publishEvent(makeRoomSnapshot({ title: "New title" }));
    hub.publishEvent(makeRoomSnapshot({ id: "room_other", title: "Other" }));
    const late = createListener();

    hub.subscribe(late);

    expect(late.states).toEqual(["open"]);
    expect(late.events.map((event) => snapshotRoom(event)?.title)).toEqual([
      "New title",
      "Other",
    ]);
  });

  it("does not replay a snapshot that a later event outdates", () => {
    const hub = createCommsStreamHub();
    hub.publishEvent(makeRoomSnapshot());
    hub.publishEvent(makeRoomSnapshot({ id: "room_other" }));
    hub.publishEvent(messagePosted(4));
    const late = createListener();

    hub.subscribe(late);

    expect(late.events.map(({ room_id }) => room_id)).toEqual(["room_other"]);
  });

  it("marks only snapshots sent after live events as recovery from lag", () => {
    const hub = createCommsStreamHub();
    const listener = createListener();
    hub.subscribe(listener);
    hub.publishState("open");
    hub.publishEvent(makeRoomSnapshot());
    hub.publishEvent(makeRoomSnapshot({ id: "room_other" }));
    hub.publishEvent(messagePosted(4));
    expect(listener.recoveries).toEqual([]);

    const recovery = makeRoomSnapshot({ title: "After the gap" });
    hub.publishEvent(recovery);

    expect(listener.recoveries).toEqual([recovery]);
  });

  it("forgets its snapshots on disconnect and takes the next ones as a greeting", () => {
    const hub = createCommsStreamHub();
    const early = createListener();
    hub.subscribe(early);
    hub.publishState("open");
    hub.publishEvent(makeRoomSnapshot());
    hub.publishEvent(messagePosted(4, "room_other"));

    hub.publishState("reconnecting");
    const late = createListener();
    hub.subscribe(late);
    expect(late.states).toEqual(["reconnecting"]);
    expect(late.events).toEqual([]);

    hub.publishState("open");
    hub.publishEvent(makeRoomSnapshot());
    expect(late.events).toHaveLength(1);
    expect(early.recoveries).toEqual([]);
  });

  it("tells an unsubscribed listener nothing more", () => {
    const hub = createCommsStreamHub();
    const leaving = createListener();
    const staying = createListener();
    const unsubscribe = hub.subscribe(leaving);
    hub.subscribe(staying);

    unsubscribe();
    hub.publishState("open");
    hub.publishEvent(messagePosted(1));

    expect(leaving.events).toEqual([]);
    expect(leaving.states).toEqual(["connecting"]);
    expect(staying.events).toHaveLength(1);
    expect(hub.hasListeners()).toBe(true);
  });

  it("still tells the others when a listener leaves during an event", () => {
    const hub = createCommsStreamHub();
    const staying = createListener();
    const unsubscribe = hub.subscribe({ onEvent: () => unsubscribe() });
    hub.subscribe(staying);

    hub.publishEvent(messagePosted(1));
    hub.publishEvent(messagePosted(2));

    expect(staying.events).toHaveLength(2);
  });

  it("shares the shell's one connection with a page", async () => {
    const workspace = createFakeWorkspace();
    const page = await openPage(workspace);
    workspace.commsStream.setState("open");
    workspace.commsStream.emit(makeRoomSnapshot());
    const listener = createListener();

    let unsubscribe!: () => void;
    act(() => {
      unsubscribe = page.comms().subscribe(listener);
    });
    workspace.commsStream.emit(messagePosted(2));
    unsubscribe();
    workspace.commsStream.emit(messagePosted(3));

    expect(page.comms().streamState).toBe("open");
    expect(listener.events.map(({ event_type }) => event_type)).toEqual([
      "room_snapshot",
      "message_posted",
    ]);
    expect(workspace.client.openCommsEventsStream).toHaveBeenCalledTimes(1);
  });

  it("reconnects a stream that gave up when a page subscribes", async () => {
    const workspace = createFakeWorkspace();
    const page = await openPage(workspace);
    workspace.commsStream.setState("error");
    expect(page.comms().streamState).toBe("error");

    act(() => {
      page.comms().subscribe(createListener());
    });

    await waitFor(() =>
      expect(workspace.client.openCommsEventsStream).toHaveBeenCalledTimes(2),
    );
    expect(workspace.commsStream.openCount()).toBe(1);
  });
});
