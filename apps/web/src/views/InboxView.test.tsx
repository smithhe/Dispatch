import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import {
  createMemoryHistory,
  createRootRoute,
  createRoute,
  createRouter,
  RouterProvider,
} from "@tanstack/react-router";
import { act, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import type { DispatchApiClient } from "../api/client";
import { WorkspaceApiProvider } from "../api/workspace";
import type { InboxCardItem } from "../types";
import { InboxView } from "./InboxView";

function makeCard(id: string, overrides: Partial<InboxCardItem> = {}) {
  return {
    id,
    org_id: "org_demo",
    product_id: "prod_alpha",
    product_name: "Alpha Platform",
    kind: "clarification_question",
    status: "pending",
    title: `Title ${id}`,
    recommendation: "Take the first option.",
    why_you: "Needs your sign-off.",
    evidence: [],
    options: ["First option", "Second option"],
    impact: "Unblocks work.",
    after_your_answer: "Work continues.",
    is_unknown_outcome_hold: false,
    created_at: "2026-12-27T18:00:00Z",
    ...overrides,
  } satisfies InboxCardItem as InboxCardItem;
}

const resolvedCard = makeCard("old", {
  status: "resolved",
  resolution: { action: "accept", summary: "Approved" },
});

/** Lets a test decide when a request is allowed to finish. */
function makeGate() {
  let open = () => {};
  const opened = new Promise<void>((resolve) => {
    open = resolve;
  });
  return { open, opened };
}

function renderInbox(
  initial: InboxCardItem[],
  url = "/inbox",
  cachedPending?: InboxCardItem[],
  commsRoomDelivered?: boolean,
  cachedAll?: { cards: InboxCardItem[]; updatedAt?: number },
) {
  let cards = initial;
  const queryClient = new QueryClient();
  if (cachedPending) {
    queryClient.setQueryData(["inbox", "pending", ""], {
      org_id: "org_demo",
      cards: cachedPending,
      total: cachedPending.length,
      pending_count: cachedPending.length,
      resolved_count: 1,
    });
  }
  if (cachedAll) {
    queryClient.setQueryData(
      ["inbox", "all", ""],
      {
        org_id: "org_demo",
        cards: cachedAll.cards,
        total: cachedAll.cards.length,
        pending_count: cachedAll.cards.filter((c) => c.status === "pending")
          .length,
        resolved_count: cachedAll.cards.filter((c) => c.status === "resolved")
          .length,
      },
      cachedAll.updatedAt === undefined
        ? undefined
        : { updatedAt: cachedAll.updatedAt },
    );
  }
  const client = {
    listInbox: vi.fn<DispatchApiClient["listInbox"]>(async (params) => {
      const status = params?.status ?? "pending";
      const visible = cards.filter(
        (c) => status === "all" || c.status === status,
      );
      return {
        org_id: "org_demo",
        cards: visible,
        total: visible.length,
        pending_count: cards.filter((c) => c.status === "pending").length,
        resolved_count: cards.filter((c) => c.status === "resolved").length,
      };
    }),
    resolveInboxCard: vi.fn<DispatchApiClient["resolveInboxCard"]>(
      async (cardId, body) => {
        const current = cards.find((c) => c.id === cardId)!;
        const card: InboxCardItem =
          body.action === "ask_question"
            ? current
            : {
                ...current,
                status: "resolved",
                resolution: { action: body.action, summary: "Done" },
              };
        cards = cards.map((c) => (c.id === cardId ? card : c));
        return {
          card,
          answered_questions: 0,
          ticket_unblocked: false,
          comms_room_delivered: commsRoomDelivered,
        };
      },
    ),
  };
  const history = createMemoryHistory({ initialEntries: [url] });
  const rootRoute = createRootRoute();
  const inboxRoute = createRoute({
    getParentRoute: () => rootRoute,
    path: "/inbox",
    validateSearch: (search: Record<string, unknown>): { card?: string } => ({
      card: typeof search.card === "string" ? search.card : undefined,
    }),
    component: function Inbox() {
      return <InboxView initialCardId={inboxRoute.useSearch().card} />;
    },
  });
  const commsRoute = createRoute({
    getParentRoute: () => rootRoute,
    path: "/comms",
    component: () => <p>Comms page</p>,
  });
  const chatRoute = createRoute({
    getParentRoute: () => rootRoute,
    path: "/chat",
    component: () => <p>Chat page</p>,
  });
  const router = createRouter({
    routeTree: rootRoute.addChildren([inboxRoute, chatRoute, commsRoute]),
    history,
  });
  render(
    <WorkspaceApiProvider client={client as unknown as DispatchApiClient}>
      <QueryClientProvider client={queryClient}>
        {/* This router is local to the test, not the app's registered one. */}
        <RouterProvider router={router as never} />
      </QueryClientProvider>
    </WorkspaceApiProvider>,
  );
  return {
    user: userEvent.setup(),
    client,
    history,
    queryClient,
    setCards: (next: InboxCardItem[]) => {
      cards = next;
    },
  };
}

const viewer = (id: string) =>
  screen.findByRole("region", { name: `Decision Card: Title ${id}` });
const tab = (name: RegExp) => screen.getByRole("tab", { name });
/** The title of each queued card, in order. `makeCard` names them `Title <id>`. */
const queueTitles = () =>
  within(screen.getByRole("listbox", { name: "Decision cards queue" }))
    .getAllByRole("option")
    .map((option) => within(option).getByText(/^Title \w+$/).textContent);

describe("InboxView resolving cards", () => {
  it.each([
    ["Accept", async () => {}],
    [
      "Choose alternative",
      async (user: ReturnType<typeof userEvent.setup>) => {
        await user.click(screen.getByRole("radio", { name: "Second option" }));
        await user.click(
          screen.getByRole("button", { name: "Submit alternative" }),
        );
      },
    ],
    [
      "Request changes",
      async (user: ReturnType<typeof userEvent.setup>) => {
        await user.type(screen.getByLabelText("What should change?"), "More");
        await user.click(
          screen.getByRole("button", { name: "Send change request" }),
        );
      },
    ],
  ])(
    "%s removes a deep-linked card from Pending and moves to the next one",
    async (button, finish) => {
      const { user, client, history } = renderInbox(
        [
          makeCard("a"),
          makeCard("b", { comms_room_id: "room_1" }),
          makeCard("c"),
          resolvedCard,
        ],
        "/inbox?card=b",
      );
      await viewer("b");
      await user.click(screen.getByRole("button", { name: button }));
      await finish(user);

      await viewer("c");
      expect(queueTitles()).toEqual(["Title a", "Title c"]);
      expect(tab(/^Pending \(2\)/)).toHaveAttribute("aria-selected", "true");
      expect(screen.getByRole("heading", { name: "Title c" })).toHaveFocus();
      await waitFor(() =>
        expect(history.location.search).not.toContain("card="),
      );

      // Still true once the refetch has landed; All was never requested.
      await waitFor(() => expect(client.listInbox).toHaveBeenCalledTimes(2));
      expect(queueTitles()).toEqual(["Title a", "Title c"]);
      expect(tab(/^All/)).toHaveAttribute("aria-selected", "false");
      expect(
        client.listInbox.mock.calls.every(([p]) => p?.status === "pending"),
      ).toBe(true);
    },
  );

  it("shows the empty state after the last card and links back to its room", async () => {
    const { user, history } = renderInbox(
      [makeCard("a", { comms_room_id: "room_1" }), resolvedCard],
      "/inbox?card=a",
    );
    await viewer("a");
    await user.click(screen.getByRole("button", { name: "Accept" }));

    expect(
      await screen.findByRole("heading", { name: "Inbox Zero" }),
    ).toHaveFocus();
    expect(tab(/^Pending \(0\)/)).toHaveAttribute("aria-selected", "true");
    const banner = screen.getByRole("status");
    expect(banner).toHaveTextContent("Your answer was sent back to the room.");
    await user.click(within(banner).getByRole("button", { name: "Open room" }));
    await screen.findByText("Comms page");
    expect(history.location.search).toContain("room_1");
  });

  it("warns when the answer could not be delivered to the room", async () => {
    const { user, history } = renderInbox(
      [makeCard("a", { comms_room_id: "room_1" })],
      "/inbox",
      undefined,
      false,
    );
    await viewer("a");
    await user.click(screen.getByRole("button", { name: "Accept" }));

    const banner = await screen.findByRole("status");
    expect(banner).toHaveTextContent("Decision recorded");
    expect(banner).toHaveTextContent(
      "The answer could not be delivered to the room automatically. Open the room to post your update or resume manually.",
    );
    expect(banner).not.toHaveTextContent(
      "Your answer was sent back to the room.",
    );
    // The decision itself went through, so this is a notice and not an alert. InboxView renders
    // role="status" for both outcomes, and the banner's tone is what marks `roomDeliveryFailed`.
    expect(screen.queryByRole("alert")).toBeNull();
    expect(banner).toHaveClass("error-banner");
    expect(banner).not.toHaveClass("success-banner");
    await user.click(within(banner).getByRole("button", { name: "Open room" }));
    await screen.findByText("Comms page");
    expect(history.location.search).toContain("room_1");
  });

  it("confirms delivery when the server reports the room received the answer", async () => {
    const { user } = renderInbox(
      [makeCard("a", { comms_room_id: "room_1" })],
      "/inbox",
      undefined,
      true,
    );
    await viewer("a");
    await user.click(screen.getByRole("button", { name: "Accept" }));

    const banner = await screen.findByRole("status");
    expect(banner).toHaveTextContent("Your answer was sent back to the room.");
    expect(banner).not.toHaveTextContent("could not be delivered");
    expect(screen.queryByRole("alert")).toBeNull();
    expect(banner).toHaveClass("success-banner");
    expect(banner).not.toHaveClass("error-banner");
    expect(
      within(banner).getByRole("button", { name: "Open room" }),
    ).toBeInTheDocument();
  });

  it("does not mention a room for cards that did not come from one", async () => {
    const { user } = renderInbox([makeCard("a")]);
    await viewer("a");
    await user.click(screen.getByRole("button", { name: "Accept" }));
    const banner = await screen.findByRole("status");
    expect(banner).toHaveTextContent("Decision recorded");
    expect(banner).not.toHaveTextContent("room");
  });

  it("keeps a card selected and linked when a question leaves it pending", async () => {
    const { user, history } = renderInbox(
      [makeCard("a"), makeCard("b"), resolvedCard],
      "/inbox?card=b",
    );
    await viewer("b");
    await user.click(screen.getByRole("button", { name: "Ask a question" }));
    await user.type(screen.getByLabelText("What do you want to know?"), "Why?");
    await user.click(screen.getByRole("button", { name: "Send question" }));
    expect(await screen.findByRole("status")).toHaveTextContent(
      "card remains pending",
    );
    await viewer("b");
    expect(queueTitles()).toEqual(["Title a", "Title b"]);
    expect(history.location.search).toContain("card=b");
  });

  it("opens a link to an already-resolved card under All", async () => {
    renderInbox([makeCard("a"), resolvedCard], "/inbox?card=old");
    await viewer("old");
    expect(tab(/^All/)).toHaveAttribute("aria-selected", "true");
  });

  it("does not switch to All later when the linked card never existed", async () => {
    const { user } = renderInbox(
      [makeCard("a"), makeCard("b")],
      "/inbox?card=missing",
    );
    await viewer("a");
    await user.click(screen.getByRole("button", { name: "Accept" }));
    await viewer("b");
    expect(tab(/^Pending \(1\)/)).toHaveAttribute("aria-selected", "true");
    expect(queueTitles()).toEqual(["Title b"]);
  });
});

describe("InboxView links opened over a cached Pending list", () => {
  it("refetches Pending to find a new card, then retires it cleanly", async () => {
    const { user, client, history } = renderInbox(
      [makeCard("a"), makeCard("new"), resolvedCard],
      "/inbox?card=new",
      [makeCard("a")],
    );
    const gate = makeGate();
    const list = client.listInbox.getMockImplementation()!;
    client.listInbox.mockImplementationOnce(async (...args) => {
      await gate.opened;
      return list(...args);
    });
    // The cached list alone must not offer another card's buttons.
    expect(
      await screen.findByText("Loading Decision Inbox cards..."),
    ).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Accept" })).toBeNull();

    gate.open();
    await viewer("new");
    expect(tab(/^Pending \(2\)/)).toHaveAttribute("aria-selected", "true");
    expect(client.listInbox).toHaveBeenCalledTimes(1);

    await user.click(screen.getByRole("button", { name: "Accept" }));
    await viewer("a");
    expect(queueTitles()).toEqual(["Title a"]);
    await waitFor(() => expect(history.location.search).not.toContain("card="));
    await waitFor(() => expect(client.listInbox).toHaveBeenCalledTimes(2));
    expect(tab(/^Pending \(1\)/)).toHaveAttribute("aria-selected", "true");
    expect(
      client.listInbox.mock.calls.every(([p]) => p?.status === "pending"),
    ).toBe(true);
  });

  it("does the same for a link followed while the inbox is open", async () => {
    const { client, history, setCards } = renderInbox([
      makeCard("a"),
      resolvedCard,
    ]);
    await viewer("a");
    setCards([makeCard("a"), makeCard("new"), resolvedCard]);
    act(() => history.push("/inbox?card=new"));
    await viewer("new");
    expect(tab(/^Pending \(2\)/)).toHaveAttribute("aria-selected", "true");
    expect(
      client.listInbox.mock.calls.every(([p]) => p?.status === "pending"),
    ).toBe(true);
  });

  it("opens a card under All when the refetch shows it was resolved elsewhere", async () => {
    const { client } = renderInbox(
      [makeCard("a"), resolvedCard],
      "/inbox?card=old",
      [makeCard("a"), makeCard("old")],
    );
    await waitFor(() =>
      expect(tab(/^All/)).toHaveAttribute("aria-selected", "true"),
    );
    await viewer("old");
    expect(screen.getByLabelText("Resolution summary")).toBeInTheDocument();
    expect(client.listInbox.mock.calls.map(([p]) => p?.status)).toEqual([
      "pending",
      "all",
    ]);
  });

  it("falls back to the cached list when the refetch fails, without looping", async () => {
    const { client, queryClient } = renderInbox([], "/inbox?card=new", [
      makeCard("a"),
    ]);
    client.listInbox.mockRejectedValue(new Error("offline"));
    const fallback = await viewer("a");
    expect(tab(/^Pending/)).toHaveAttribute("aria-selected", "true");
    expect(client.listInbox).toHaveBeenCalledTimes(1);

    const gate = makeGate();
    client.listInbox.mockImplementationOnce(async () => {
      await gate.opened;
      throw new Error("still offline");
    });
    await act(async () => {
      void queryClient.invalidateQueries({ queryKey: ["inbox"] });
      await new Promise((resolve) => setTimeout(resolve, 0));
    });
    expect(fallback).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Retry" })).toBeInTheDocument();
    gate.open();
    await waitFor(() => expect(queryClient.isFetching()).toBe(0));
    expect(fallback).toBeInTheDocument();
    expect(client.listInbox).toHaveBeenCalledTimes(2);
  });

  it("opens a resolved card under All instead of sticking to stale cached All data", async () => {
    const otherCard = makeCard("other");
    const { client } = renderInbox(
      [otherCard, resolvedCard],
      "/inbox?card=old",
      undefined,
      undefined,
      { cards: [otherCard], updatedAt: 0 },
    );
    const allGate = makeGate();
    const list = client.listInbox.getMockImplementation()!;
    client.listInbox.mockImplementation(async (params, signal) => {
      if (params?.status === "all") {
        await allGate.opened;
      }
      return list(params, signal);
    });

    await waitFor(() =>
      expect(tab(/^All/)).toHaveAttribute("aria-selected", "true"),
    );
    expect(
      screen.getByText("Loading Decision Inbox cards..."),
    ).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Accept" })).toBeNull();

    allGate.open();
    await viewer("old");
    expect(screen.getByLabelText("Resolution summary")).toBeInTheDocument();
    expect(screen.getByRole("option", { name: /Title old/ })).toHaveAttribute(
      "aria-selected",
      "true",
    );
    expect(client.listInbox.mock.calls.map(([p]) => p?.status)).toEqual([
      "pending",
      "all",
    ]);
  });

  function renderWithFreshAll(status: "success" | "error") {
    const otherCard = makeCard("other");
    const inbox = renderInbox(
      [otherCard, resolvedCard],
      "/inbox?card=old",
      undefined,
      undefined,
      { cards: [otherCard], updatedAt: Date.now() },
    );
    if (status === "error") {
      // Seed the error without invalidating the list, so switching to All
      // won't start a stale-data refetch on its own.
      const all = inbox.queryClient
        .getQueryCache()
        .find({ queryKey: ["inbox", "all", ""] })!;
      all.setState({ status, error: new Error("offline") });
    }
    const { client, user } = inbox;
    const allGate = makeGate();
    const list = client.listInbox.getMockImplementation()!;
    client.listInbox.mockImplementation(async (params, signal) => {
      if (params?.status === "all") {
        await allGate.opened;
      }
      return list(params, signal);
    });
    return { client, user, allGate };
  }

  it.each(["success", "error"] as const)(
    "refetches a fresh All list with cached status %s once for the link",
    async (status) => {
      const { client, allGate } = renderWithFreshAll(status);
      await waitFor(() =>
        expect(client.listInbox.mock.calls.map(([p]) => p?.status)).toEqual([
          "pending",
          "all",
        ]),
      );
      expect(tab(/^All/)).toHaveAttribute("aria-selected", "true");
      expect(
        screen.getByText("Loading Decision Inbox cards..."),
      ).toBeInTheDocument();
      expect(screen.queryByRole("button", { name: "Accept" })).toBeNull();

      allGate.open();
      await viewer("old");
      expect(screen.getByLabelText("Resolution summary")).toBeInTheDocument();
      expect(client.listInbox).toHaveBeenCalledTimes(2);
    },
  );

  it("falls back if All fails again and opens the linked card on Retry", async () => {
    const { user, client, allGate } = renderWithFreshAll("error");
    client.listInbox
      .mockImplementationOnce(client.listInbox.getMockImplementation()!)
      .mockRejectedValueOnce(new Error("still offline"));

    await viewer("other");
    expect(
      screen.getByText(/^Unable to refresh Decision Inbox/),
    ).toBeInTheDocument();
    expect(client.listInbox).toHaveBeenCalledTimes(2);

    await user.click(screen.getByRole("button", { name: "Retry" }));
    expect(
      await screen.findByText("Loading Decision Inbox cards..."),
    ).toBeInTheDocument();
    allGate.open();
    await viewer("old");
    expect(screen.getByLabelText("Resolution summary")).toBeInTheDocument();
    expect(client.listInbox.mock.calls.map(([p]) => p?.status)).toEqual([
      "pending",
      "all",
      "all",
    ]);
  });

  it("opens a resolved card once a cached All list that failed before recovers", async () => {
    const otherCard = makeCard("other");
    const { user, client, history } = renderInbox(
      [otherCard, resolvedCard],
      "/inbox",
      undefined,
      undefined,
      { cards: [otherCard], updatedAt: 0 },
    );
    const allGate = makeGate();
    const list = client.listInbox.getMockImplementation()!;
    let allRequests = 0;
    client.listInbox.mockImplementation(async (params, signal) => {
      if (params?.status === "all") {
        allRequests += 1;
        if (allRequests === 1) throw new Error("offline");
        await allGate.opened;
      }
      return list(params, signal);
    });
    const refreshFailed = /^Unable to refresh Decision Inbox/;

    await viewer("other");
    await user.click(tab(/^All/));
    expect(await screen.findByText(refreshFailed)).toBeInTheDocument();
    await user.click(tab(/^Pending/));
    await viewer("other");

    act(() => history.push("/inbox?card=old"));
    await waitFor(() => expect(allRequests).toBe(2));
    // The earlier failure still shows while the list is requested again.
    expect(screen.getByText(refreshFailed)).toBeInTheDocument();
    expect(
      screen.getByText("Loading Decision Inbox cards..."),
    ).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Accept" })).toBeNull();

    allGate.open();
    await viewer("old");
    expect(screen.getByLabelText("Resolution summary")).toBeInTheDocument();
    expect(screen.queryByText(refreshFailed)).toBeNull();
    expect(allRequests).toBe(2);
  });

  it("falls back cleanly under All when a deep-linked card does not exist", async () => {
    const otherCard = makeCard("other");
    const { client } = renderInbox(
      [otherCard, resolvedCard],
      "/inbox?card=missing",
      undefined,
      undefined,
      { cards: [otherCard], updatedAt: 0 },
    );
    const allGate = makeGate();
    const list = client.listInbox.getMockImplementation()!;
    client.listInbox.mockImplementation(async (params, signal) => {
      if (params?.status === "all") {
        await allGate.opened;
      }
      return list(params, signal);
    });

    await waitFor(() =>
      expect(tab(/^All/)).toHaveAttribute("aria-selected", "true"),
    );
    expect(
      screen.getByText("Loading Decision Inbox cards..."),
    ).toBeInTheDocument();

    allGate.open();
    await viewer("other");
    expect(screen.getByRole("option", { name: /Title other/ })).toHaveAttribute(
      "aria-selected",
      "true",
    );
    expect(client.listInbox.mock.calls.map(([p]) => p?.status)).toEqual([
      "pending",
      "all",
    ]);
  });
});

describe("InboxView slow resolutions", () => {
  /** Holds the response back after the server has already recorded the answer. */
  function delayResolve(client: ReturnType<typeof renderInbox>["client"]) {
    const gate = makeGate();
    const resolve = client.resolveInboxCard.getMockImplementation()!;
    client.resolveInboxCard.mockImplementation(async (...args) => {
      const result = await resolve(...args);
      await gate.opened;
      return result;
    });
    return gate;
  }

  it("does not return to the inbox after the owner has left it", async () => {
    const { user, client, history, queryClient } = renderInbox(
      [makeCard("a"), makeCard("b", { comms_room_id: "room_1" })],
      "/inbox?card=b",
    );
    const gate = delayResolve(client);
    await viewer("b");
    await user.click(screen.getByRole("button", { name: "Accept" }));
    await user.click(screen.getByRole("link", { name: "Open in Comms" }));
    await screen.findByText("Comms page");

    await act(async () => gate.open());
    await waitFor(() => expect(queryClient.isMutating()).toBe(0));
    await act(() => new Promise((resolve) => setTimeout(resolve, 20)));
    expect(history.location.pathname).toBe("/comms");
    expect(history.location.search).toContain("room_1");
    expect(screen.getByText("Comms page")).toBeInTheDocument();
  });

  it("keeps a newer link when an earlier card's response arrives", async () => {
    const { user, client, history, queryClient } = renderInbox(
      [makeCard("a"), makeCard("b"), makeCard("c")],
      "/inbox?card=b",
    );
    const gate = delayResolve(client);
    await viewer("b");
    await user.click(screen.getByRole("button", { name: "Accept" }));
    act(() => history.push("/inbox?card=a"));
    await viewer("a");

    await act(async () => gate.open());
    await waitFor(() => expect(queryClient.isMutating()).toBe(0));
    await waitFor(() => expect(queueTitles()).toEqual(["Title a", "Title c"]));
    await viewer("a");
    expect(history.location.search).toContain("card=a");
  });

  it("moves to the neighbour when a refetch drops the card first", async () => {
    const { user, client } = renderInbox([
      makeCard("a"),
      makeCard("b"),
      makeCard("c"),
    ]);
    const gate = delayResolve(client);
    await viewer("a");
    await user.click(screen.getByRole("option", { name: /Title b/ }));
    await user.click(screen.getByRole("button", { name: "Accept" }));
    await user.click(screen.getByRole("button", { name: "Refresh" }));
    await waitFor(() => expect(queueTitles()).toEqual(["Title a", "Title c"]));
    await viewer("c");

    await act(async () => gate.open());
    await waitFor(() =>
      expect(screen.getByRole("heading", { name: "Title c" })).toHaveFocus(),
    );
    expect(queueTitles()).toEqual(["Title a", "Title c"]);
  });
});

describe("InboxView refetches in the background", () => {
  type Inbox = ReturnType<typeof renderInbox>;
  /** Changes the cards on the server and refetches, as an event from its stream does. */
  async function refetchWith({ setCards, queryClient }: Inbox, ids: string[]) {
    setCards(ids.map((id) => makeCard(id)));
    await act(() => queryClient.invalidateQueries({ queryKey: ["inbox"] }));
    await waitFor(() =>
      expect(queueTitles()).toEqual(ids.map((id) => `Title ${id}`)),
    );
  }

  it("stays on a card nobody selected while others move around it", async () => {
    const inbox = renderInbox([makeCard("a"), makeCard("b")]);
    const { user, client } = inbox;
    await viewer("a");
    await user.click(screen.getByRole("button", { name: "Request changes" }));
    await user.type(screen.getByLabelText("What should change?"), "Use tabs");

    await refetchWith(inbox, ["new", "b", "a"]);

    await viewer("a");
    expect(screen.getByRole("option", { name: /Title a/ })).toHaveAttribute(
      "aria-selected",
      "true",
    );
    const reply = screen.getByLabelText("What should change?");
    expect(reply).toHaveValue("Use tabs");
    expect(reply).toHaveFocus();
    await user.click(screen.getByRole("button", { name: "Send change request" }));
    expect(client.resolveInboxCard).toHaveBeenCalledExactlyOnceWith(
      "a",
      expect.objectContaining({ action: "request_changes", note: "Use tabs" }),
    );
  });

  it("moves to the neighbor of a card answered elsewhere, and stays there", async () => {
    const inbox = renderInbox([makeCard("a"), makeCard("b"), makeCard("c")]);
    const { user, client } = inbox;
    await viewer("a");
    await user.click(screen.getByRole("option", { name: /Title b/ }));
    act(() => screen.getByRole("button", { name: "Accept" }).focus());

    await refetchWith(inbox, ["new", "a", "c"]);

    await viewer("c");
    // Enter was meant for the card that left, so it must not reach this one's Accept.
    expect(screen.getByRole("heading", { name: "Title c" })).toHaveFocus();
    await user.keyboard("{Enter}");
    expect(client.resolveInboxCard).not.toHaveBeenCalled();

    await refetchWith(inbox, ["b", "new", "a", "c"]);
    await viewer("c");
  });

  it("moves back when the last card in the queue was answered elsewhere", async () => {
    const inbox = renderInbox([makeCard("a"), makeCard("b"), makeCard("c")]);
    await viewer("a");
    await inbox.user.click(screen.getByRole("option", { name: /Title c/ }));

    await refetchWith(inbox, ["a", "b"]);

    await viewer("b");
  });

  it("moves to the nearer neighbor when several cards leave at once", async () => {
    const inbox = renderInbox(["a", "b", "c", "d"].map((id) => makeCard(id)));
    await viewer("a");
    await inbox.user.click(screen.getByRole("option", { name: /Title b/ }));

    await refetchWith(inbox, ["a", "d"]);

    await viewer("a");
  });

  it("follows the queue as it is now, not as it was when a question was asked", async () => {
    const inbox = renderInbox(["a", "b", "c", "d"].map((id) => makeCard(id)));
    const { user } = inbox;
    await viewer("a");
    await user.click(screen.getByRole("button", { name: "Ask a question" }));
    await user.type(screen.getByLabelText("What do you want to know?"), "Why?");
    await user.click(screen.getByRole("button", { name: "Send question" }));
    await screen.findByText(/card remains pending/);

    await refetchWith(inbox, ["b", "d", "a", "c"]);
    await refetchWith(inbox, ["b", "d", "c"]);

    await viewer("c");
  });

  it("never lets a press on one card's button end on another card's", async () => {
    const inbox = renderInbox([makeCard("a"), makeCard("b")]);
    const { user, client } = inbox;
    await viewer("a");
    const accept = () => screen.getByRole("button", { name: "Accept" });
    await user.pointer({ keys: "[MouseLeft>]", target: accept() });

    await refetchWith(inbox, ["b"]);
    await viewer("b");
    await user.pointer({ keys: "[/MouseLeft]", target: accept() });

    expect(client.resolveInboxCard).not.toHaveBeenCalled();
    await user.click(accept());
    expect(client.resolveInboxCard).toHaveBeenCalledExactlyOnceWith(
      "b",
      expect.objectContaining({ action: "accept" }),
    );
  });

  it("does not carry an open note over to the next card", async () => {
    const inbox = renderInbox([makeCard("a"), makeCard("b")]);
    await viewer("a");
    await inbox.user.click(screen.getByRole("button", { name: "Add a note" }));
    await inbox.user.type(screen.getByLabelText("Note (optional)"), "For a");

    await refetchWith(inbox, ["b"]);

    await viewer("b");
    expect(screen.queryByLabelText("Note (optional)")).toBeNull();
    expect(screen.getByRole("heading", { name: "Title b" })).toHaveFocus();
  });

  it("stays on the card shown for a missing link when the linked one arrives", async () => {
    const inbox = renderInbox([makeCard("a")], "/inbox?card=b");
    const { user, client } = inbox;
    await viewer("a");
    act(() => screen.getByRole("button", { name: "Accept" }).focus());

    await refetchWith(inbox, ["b", "a"]);

    await viewer("a");
    expect(screen.getByRole("button", { name: "Accept" })).toHaveFocus();
    // The linked card is one click away.
    await user.click(screen.getByRole("option", { name: /Title b/ }));
    await viewer("b");
    await user.click(screen.getByRole("option", { name: /Title a/ }));
    await viewer("a");

    act(() => screen.getByRole("button", { name: "Accept" }).focus());
    await user.keyboard("{Enter}");
    expect(client.resolveInboxCard).toHaveBeenCalledExactlyOnceWith(
      "a",
      expect.objectContaining({ action: "accept" }),
    );
  });

  it("opens a linked card that arrived late when its link is followed again", async () => {
    const inbox = renderInbox([makeCard("a")], "/inbox?card=b");
    await viewer("a");
    // Following it twice in a row is one visit, so the first has to have been left.
    await act(async () => {
      inbox.history.push("/inbox");
      await new Promise((resolve) => setTimeout(resolve, 0));
    });
    await viewer("a");
    inbox.setCards([makeCard("a"), makeCard("b")]);

    act(() => inbox.history.push("/inbox?card=b"));

    await viewer("b");
  });

  it("leaves the focus on another queue entry", async () => {
    const inbox = renderInbox(["a", "b", "c"].map((id) => makeCard(id)));
    await viewer("a");
    const entry = screen.getByRole("option", { name: /Title c/ });
    act(() => entry.focus());

    await refetchWith(inbox, ["b", "c"]);

    await viewer("b");
    expect(entry).toHaveFocus();
  });

  it("does not take the focus from the rest of the page", async () => {
    const inbox = renderInbox([makeCard("a"), makeCard("b")]);
    await viewer("a");
    const filter = screen.getByLabelText("Filter by decision kind");
    act(() => filter.focus());

    await refetchWith(inbox, ["b"]);

    await viewer("b");
    expect(filter).toHaveFocus();
  });
});

describe("InboxView decision packets", () => {
  it("renders the question and summary as structured Markdown", async () => {
    renderInbox([
      makeCard("a", {
        evidence: [
          {
            label: "Question",
            kind: "question",
            reference:
              "Please confirm: 1. **Scope**: all regions. 2. Budget: net. 3. Migration: `copy`.",
          },
        ],
        why_you: "Two limits apply:\n\n- **Cost** is capped\n- Time is short",
      }),
    ]);
    const card = await viewer("a");
    const [asked, summary] = within(card).getAllByRole("list");
    expect(within(card).getByText("Please confirm:").tagName).toBe("P");
    expect(asked!.tagName).toBe("OL");
    expect(within(asked!).getAllByRole("listitem")).toHaveLength(3);
    expect(within(asked!).getByText("Scope").tagName).toBe("STRONG");
    expect(within(asked!).getByText("copy").tagName).toBe("CODE");

    expect(within(card).getByText("Two limits apply:").tagName).toBe("P");
    expect(summary!.tagName).toBe("UL");
    expect(within(summary!).getAllByRole("listitem")).toHaveLength(2);
    expect(within(summary!).getByText("Cost").tagName).toBe("STRONG");
  });

  it("keeps the author's numbering when a list resumes after a paragraph", async () => {
    renderInbox([
      makeCard("a", { why_you: "1. Scope\n\nSee the note.\n\n2. Budget" }),
    ]);
    const lists = within(await viewer("a")).getAllByRole("list");
    expect(lists.map((list) => list.tagName)).toEqual(["OL", "OL"]);
    expect(lists[1]).toHaveAttribute("start", "2");
  });
});

describe("InboxView cards from conversations", () => {
  const decisionButton =
    /^(Accept|Choose alternative|Request changes|Ask a question)$/;

  it.each([
    {
      name: "a chat question",
      card: {
        source_kind: "chat",
        chat_session_id: "chat_1",
        question_id: "q_1",
        deep_link_url: "/chat?session=chat_1&question=q_1",
      },
      badge: "Chat",
      link: "Open in Chat",
      href: "/chat?session=chat_1&question=q_1",
    },
    {
      name: "a room question",
      card: {
        source_kind: "comms",
        comms_room_id: "room_1",
        question_id: "q_1",
        deep_link_url: "/comms?room=room_1",
        impact: "Room: Release sync",
      },
      badge: "Agent Comms",
      link: "Open in Comms",
      href: "/comms?room=room_1&question=q_1",
    },
    {
      name: "a room escalation still linked to the chat that opened the room",
      card: {
        kind: "escalation_hold_resolution" as const,
        source_kind: "comms",
        comms_room_id: "room_1",
        chat_session_id: "chat_1",
        question_id: "q_1",
        deep_link_url: "/chat?session=chat_1&question=q_1",
        impact: "Room: Release sync",
      },
      badge: "Agent Comms",
      link: "Open in Comms",
      href: "/comms?room=room_1&question=q_1",
    },
  ])(
    "previews $name and links to it instead of offering a decision",
    async ({ card, badge, link, href }) => {
      renderInbox([
        makeCard("a", {
          ...card,
          requested_by_name: "Lead Engineer",
          why_you: "Two regions are ready.",
          evidence: [
            { label: "Question", kind: "question", reference: "Ship today?" },
          ],
        }),
      ]);
      const triage = await screen.findByRole("region", {
        name: "Conversation card: Title a",
      });
      expect(within(triage).getByText(badge)).toBeInTheDocument();
      expect(triage).toHaveTextContent("from Lead Engineer");
      expect(triage).toHaveTextContent("Ship today?");
      expect(triage).toHaveTextContent("Two regions are ready.");
      if (badge === "Agent Comms") {
        expect(triage).toHaveTextContent("in Release sync");
      }
      expect(within(triage).getByRole("link", { name: link })).toHaveAttribute(
        "href",
        href,
      );
      expect(screen.queryByRole("button", { name: decisionButton })).toBeNull();
      expect(
        within(screen.getByRole("option", { name: /Title a/ })).getByText(badge),
      ).toBeInTheDocument();
    },
  );

  it.each([
    ["ticket work", { source_kind: "ticket", ticket_id: "ticket_1" }, []],
    [
      "a room card with no open question",
      { source_kind: "comms", comms_room_id: "room_1" },
      ["/comms?room=room_1"],
    ],
  ])("keeps every decision control for %s", async (_, overrides, links) => {
    renderInbox([makeCard("a", overrides)]);
    const card = await viewer("a");
    expect(
      within(card)
        .getAllByRole("button", { name: decisionButton })
        .map((button) => button.textContent),
    ).toEqual([
      "Accept",
      "Choose alternative",
      "Request changes",
      "Ask a question",
    ]);
    expect(
      within(card)
        .queryAllByRole("link", { name: "Open in Comms" })
        .map((link) => link.getAttribute("href")),
    ).toEqual(links);
    expect(within(card).queryByRole("link", { name: "Open in Chat" })).toBeNull();
  });
});
