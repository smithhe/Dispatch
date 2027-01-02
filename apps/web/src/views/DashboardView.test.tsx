import { screen, waitFor, within } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import {
  apiError,
  createFakeWorkspace,
  makeAttentionItem,
  makeTicket,
} from "../test/fakeClient";
import { currentUrl, renderApp } from "../test/renderWithClient";
import type { AttentionItem } from "../types";

const findAttention = () =>
  screen.findByRole("region", { name: "Attention Required" });

function openDashboard(items: AttentionItem[] = [], total = items.length) {
  const workspace = createFakeWorkspace({
    attention: { items, total_attention_count: total },
    tickets: [
      makeTicket({ stage: "in_review" }),
      makeTicket({ id: "tkt_notes", stage: "in_progress" }),
    ],
  });
  return { ...renderApp("/dashboard", workspace.client), ...workspace };
}

/** The title, summary, and tags of every row, in order. */
async function readRows(): Promise<string[]> {
  const list = within(await findAttention());
  return (await list.findAllByRole("listitem")).map(
    (row) => row.textContent ?? "",
  );
}

describe("attention items", () => {
  const decision = makeAttentionItem({
    id: "att_decision",
    kind: "pending_decision",
    title: "Approve the callback origin",
    summary: "Pending owner decision card in Inbox.",
    decision_card_id: "card_origin",
    ticket_id: "tkt_export",
  });
  const question = makeAttentionItem({
    id: "att_question",
    kind: "pending_question",
    title: "Which origin should sign-in use?",
    summary: "Asked by Ada Builder",
    decision_card_id: "card_origin",
  });
  const hold = makeAttentionItem({
    id: "att_hold",
    kind: "execution_hold",
    title: "Build the export job",
    summary: "The run ended without a result",
    ticket_id: "tkt_export",
  });
  const blocked = makeAttentionItem({
    id: "att_blocked",
    kind: "blocked_ticket",
    title: "Write the notes",
    summary: "No staging access — Owner: Dana",
    ticket_id: "tkt_notes",
  });

  it("shows a question and the decision that answers it once", async () => {
    openDashboard([question, decision]);

    const rows = await readRows();

    expect(rows).toHaveLength(1);
    expect(rows[0]).toContain("Approve the callback origin");
    expect(rows[0]).toContain("Which origin should sign-in use?");
    expect(rows[0]).toContain("Decision");
    expect(
      screen.getByRole("heading", { name: "1 item needs your attention" }),
    ).toBeVisible();
  });

  it("shows a decision and the ticket it holds up once", async () => {
    openDashboard([decision, hold, { ...blocked, ticket_id: "tkt_export" }]);

    const rows = await readRows();

    expect(rows).toHaveLength(1);
    expect(rows[0]).toContain("Approve the callback origin");
    expect(rows[0]).toContain("The run ended without a result");
    expect(rows[0]).toContain("Blocks ticket");
    expect(rows[0]).toContain("Hold");
  });

  it("keeps unrelated items apart, the most urgent first", async () => {
    openDashboard([
      { ...question, decision_card_id: "card_other" },
      { ...decision, ticket_id: undefined },
      blocked,
      hold,
    ]);

    const rows = await readRows();

    expect(rows).toHaveLength(4);
    expect(rows[0]).toMatch(/Build the export job.*Hold/);
    expect(rows[1]).toMatch(/Write the notes.*No staging access.*Blocked/);
    expect(rows[2]).toMatch(/Approve the callback origin.*Decision/);
    expect(rows[3]).toMatch(/Which origin should sign-in use\?.*Question/);
    expect(
      screen.getByRole("heading", { name: "4 items need your attention" }),
    ).toBeVisible();
  });

  // Decisions and questions open the Inbox. A later change may open the card itself.
  it.each([
    ["a decision", decision, "/inbox"],
    ["a question", question, "/inbox"],
    ["a hold", hold, "/board?ticket=tkt_export"],
    ["a blocked ticket", blocked, "/board?ticket=tkt_notes"],
    [
      "a stopped project",
      makeAttentionItem({
        id: "att_stop",
        kind: "stop_control",
        project_id: "proj_launch",
      }),
      "/projects",
    ],
  ])("opens %s where it can be settled", async (_name, item, url) => {
    const { user, history } = openDashboard([item]);

    await user.click(
      await within(await findAttention()).findByRole("listitem"),
    );

    await waitFor(() => expect(currentUrl(history)).toBe(url));
  });

  it("lists the first five and leads to the rest", async () => {
    const items = Array.from({ length: 7 }, (_value, index) =>
      makeAttentionItem({
        id: `att_${index}`,
        kind: "blocked_ticket",
        title: `Blocked ticket ${index + 1}`,
        ticket_id: `tkt_${index}`,
      }),
    );
    const { user, history } = openDashboard(items);

    expect(await readRows()).toHaveLength(5);
    const attention = within(await findAttention());
    expect(attention.getByText("+2 more in Inbox")).toBeVisible();

    await user.click(attention.getByRole("button", { name: /View all/ }));
    await waitFor(() => expect(currentUrl(history)).toBe("/inbox"));
  });

  it("says when the server left items out", async () => {
    openDashboard([blocked], 40);

    expect(
      await within(await findAttention()).findByText(
        "Showing 1 of 40 attention items.",
      ),
    ).toBeVisible();
  });
});

describe("the page", () => {
  it("is all clear when nothing waits", async () => {
    openDashboard();

    expect(
      await screen.findByRole("heading", { name: "All clear" }),
    ).toBeVisible();
    expect(
      within(await findAttention()).getByText(
        "Nothing is blocked, on hold, or waiting on a decision right now.",
      ),
    ).toBeVisible();
    expect(
      within(await findAttention()).queryByRole("listitem"),
    ).not.toBeInTheDocument();
  });

  it.each([
    [/Needs Attention/, "/inbox"],
    [/In Flight.*1 in progress · 1 in review/, "/board?stage=in_progress"],
    [/Active Agents.*1 of 1 online/, "/agents"],
  ])("opens the page behind the %s tile", async (name, url) => {
    const { user, history } = openDashboard();
    const overview = await screen.findByRole("region", {
      name: "Workspace overview",
    });

    await user.click(within(overview).getByRole("button", { name }));

    await waitFor(() => expect(currentUrl(history)).toBe(url));
  });

  it.each([
    [
      "asks a signed-out owner to sign in",
      apiError(401, "No session."),
      "Owner sign-in is required to load live workspace metrics from dispatch-server.",
    ],
    [
      "reports an unreachable server",
      new TypeError("Failed to fetch"),
      "dispatch-server is currently unreachable.",
    ],
  ])("%s, and can try again", async (_name, error, message) => {
    const { client } = createFakeWorkspace();
    client.getDashboard.mockRejectedValueOnce(error);
    const { user } = renderApp("/dashboard", client);
    expect(await screen.findByText(message, { exact: false })).toBeVisible();
    expect(
      screen.queryByRole("region", { name: "Attention Required" }),
    ).not.toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: "Retry" }));

    expect(
      await screen.findByRole("heading", { name: "All clear" }),
    ).toBeVisible();
  });

  it("keeps the last numbers when a refresh fails", async () => {
    const { user, client } = openDashboard();
    await screen.findByRole("heading", { name: "All clear" });
    client.getDashboard.mockRejectedValueOnce(apiError(503, "Offline."));

    await user.click(screen.getByRole("button", { name: "Refresh" }));

    expect(
      await screen.findByText(
        "Background refresh failed — showing last loaded workspace metrics.",
      ),
    ).toBeVisible();
    expect(screen.getByRole("heading", { name: "All clear" })).toBeVisible();
  });

  it("follows the workspace as it changes", async () => {
    const { state, commsStream } = openDashboard();
    await screen.findByRole("heading", { name: "All clear" });
    await waitFor(() => expect(commsStream.openCount()).toBe(1));

    state.attention = {
      items: [
        makeAttentionItem({
          id: "att_new",
          kind: "pending_decision",
          title: "Rotate the key",
        }),
      ],
    };
    commsStream.setState("open", "reconnecting", "open");

    expect(
      await screen.findByRole("heading", { name: "1 item needs your attention" }),
    ).toBeVisible();
  });
});
