import { act, screen, waitFor, within } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import type { DispatchApiClient } from "../api/client";
import {
  apiError,
  createDeferred,
  createFakeClient,
  makeAgent,
  makeProduct,
  makeProject,
  makeTicket,
  ORG_ID,
  toAgentSummary,
  toProductSummary,
  toProjectSummary,
  type Deferred,
} from "../test/fakeClient";
import { currentUrl, renderWithClient } from "../test/renderWithClient";
import { GlobalSearch } from "./GlobalSearch";

type SearchResults = Awaited<ReturnType<DispatchApiClient["searchWorkspace"]>>;

function results(overrides: Partial<SearchResults> = {}): SearchResults {
  return {
    org_id: ORG_ID,
    query: "",
    tickets: [],
    projects: [],
    products: [],
    agents: [],
    ...overrides,
  };
}

const searchBox = () => screen.getByRole("searchbox", { name: "Global search" });
const findResults = () => screen.findByRole("region", { name: "Search results" });
const queryResults = () =>
  screen.queryByRole("region", { name: "Search results" });

describe("GlobalSearch", () => {
  it("never shows a slow answer to an earlier search", async () => {
    const answers: Record<string, Deferred<SearchResults>> = {
      first: createDeferred(),
      second: createDeferred(),
    };
    const client = createFakeClient({
      searchWorkspace: ({ q }) => answers[q]!.promise,
    });
    const { user } = renderWithClient(<GlobalSearch />, client);
    const searched = (q: string) =>
      waitFor(() =>
        expect(client.searchWorkspace).toHaveBeenLastCalledWith(
          expect.objectContaining({ q }),
          expect.anything(),
        ),
      );

    await user.type(searchBox(), "first");
    await searched("first");
    await user.clear(searchBox());
    await user.type(searchBox(), "second");
    await searched("second");
    await act(async () =>
      answers.second!.resolve(
        results({ tickets: [makeTicket({ title: "Newer result" })] }),
      ),
    );
    expect(
      await screen.findByRole("button", { name: /Newer result/ }),
    ).toBeVisible();

    await act(async () =>
      answers.first!.resolve(
        results({ tickets: [makeTicket({ title: "Stale result" })] }),
      ),
    );

    expect(screen.getByRole("button", { name: /Newer result/ })).toBeVisible();
    expect(
      screen.queryByRole("button", { name: /Stale result/ }),
    ).not.toBeInTheDocument();
  });

  it("searches once the typing stops, without surrounding spaces", async () => {
    const client = createFakeClient({
      searchWorkspace: async () => results(),
    });
    const { user } = renderWithClient(<GlobalSearch />, client);

    await user.type(searchBox(), "  export ");

    expect(await screen.findByText("No matches for “export”.")).toBeVisible();
    expect(client.searchWorkspace).toHaveBeenLastCalledWith(
      { q: "export", limit: 8 },
      expect.any(AbortSignal),
    );
  });

  it("does not search for spaces", async () => {
    const client = createFakeClient({
      searchWorkspace: async () => results(),
    });
    const { user } = renderWithClient(<GlobalSearch />, client);

    await user.type(searchBox(), "   ");
    await user.type(searchBox(), "x");
    await screen.findByText("No matches for “x”.");

    expect(client.searchWorkspace).toHaveBeenCalledTimes(1);
  });

  const everything = results({
    tickets: [makeTicket()],
    projects: [toProjectSummary(makeProject())],
    products: [toProductSummary(makeProduct())],
    agents: [toAgentSummary(makeAgent())],
  });

  it.each([
    ["ticket", /Build the export job/, "/board?ticket=tkt_export"],
    ["project", /^Launch/, "/board?projectId=proj_launch"],
    ["product", /^Core Platform/, "/board?productId=prod_core"],
    ["agent", /Ada Builder/, "/board?agentId=agent_ada"],
  ])("opens the board at a chosen %s", async (_kind, name, url) => {
    const client = createFakeClient({
      searchWorkspace: async () => everything,
    });
    const { user, history } = renderWithClient(<GlobalSearch />, client);
    await user.type(searchBox(), "a");

    await user.click(
      await within(await findResults()).findByRole("button", { name }),
    );

    await waitFor(() => expect(currentUrl(history)).toBe(url));
    expect(queryResults()).not.toBeInTheDocument();
  });

  // Results are reached with Tab. Arrow keys may be added to this later.
  it("can be used with the keyboard alone", async () => {
    const client = createFakeClient({
      searchWorkspace: async () => everything,
    });
    const { user, history } = renderWithClient(<GlobalSearch />, client);

    await user.keyboard("{Control>}k{/Control}");
    expect(searchBox()).toHaveFocus();
    await user.keyboard("launch");
    const ticket = await screen.findByRole("button", {
      name: /Build the export job/,
    });
    await user.tab();
    expect(ticket).toHaveFocus();
    await user.tab();
    expect(screen.getByRole("button", { name: /^Launch/ })).toHaveFocus();
    await user.keyboard("{Enter}");

    await waitFor(() =>
      expect(currentUrl(history)).toBe("/board?projectId=proj_launch"),
    );
  });

  it("closes with Escape, keeping the text to come back to", async () => {
    const client = createFakeClient({
      searchWorkspace: async () => everything,
    });
    const { user, history } = renderWithClient(<GlobalSearch />, client);
    await user.type(searchBox(), "export");
    await findResults();

    await user.keyboard("{Escape}");

    expect(queryResults()).not.toBeInTheDocument();
    expect(searchBox()).not.toHaveFocus();
    expect(searchBox()).toHaveValue("export");
    expect(currentUrl(history)).toBe("/");

    await user.click(searchBox());
    expect(await findResults()).toBeVisible();
  });

  it("closes with Escape from a result", async () => {
    const client = createFakeClient({
      searchWorkspace: async () => everything,
    });
    const { user } = renderWithClient(<GlobalSearch />, client);
    await user.type(searchBox(), "export");
    const ticket = await screen.findByRole("button", {
      name: /Build the export job/,
    });
    await user.tab();
    expect(ticket).toHaveFocus();

    await user.keyboard("{Escape}");

    expect(queryResults()).not.toBeInTheDocument();
  });

  it("closes on a click elsewhere", async () => {
    const client = createFakeClient({
      searchWorkspace: async () => everything,
    });
    const { user } = renderWithClient(
      <>
        <GlobalSearch />
        <p>Elsewhere</p>
      </>,
      client,
    );
    await user.type(searchBox(), "export");
    await findResults();

    await user.click(screen.getByText("Elsewhere"));

    expect(queryResults()).not.toBeInTheDocument();
  });

  it.each([
    [
      "asks a signed-out owner to sign in",
      apiError(401, "No session."),
      "Sign in as workspace owner to search the workspace.",
    ],
    ["passes on a refusal", apiError(422, "Too short."), "Too short."],
    [
      "reports a server error",
      apiError(503, "Index offline."),
      "Search failed (503): Index offline.",
    ],
    [
      "reports an unreachable server",
      new TypeError("Failed to fetch"),
      "Search unavailable while dispatch-server is unreachable.",
    ],
  ])("%s", async (_name, error, message) => {
    const client = createFakeClient({
      searchWorkspace: async () => {
        throw error;
      },
    });
    const { user } = renderWithClient(<GlobalSearch />, client);

    await user.type(searchBox(), "export");

    expect(await screen.findByRole("alert")).toHaveTextContent(message);
  });
});
