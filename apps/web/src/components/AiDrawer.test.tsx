import { act, fireEvent, screen, waitFor } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { createFakeWorkspace } from "../test/fakeClient";
import {
  currentUrl,
  renderApp,
  renderWithClient,
} from "../test/renderWithClient";
import { AiDrawer } from "./AiDrawer";

const desktopWidth = window.innerWidth;
beforeEach(() => {
  // The drawer lies over the page, and closes with Escape, on narrow screens only.
  window.innerWidth = 390;
});
afterEach(() => {
  window.innerWidth = desktopWidth;
});

const drawer = () =>
  screen.queryByRole("complementary", { name: "AI Assistant panel" });
const ticketPane = () =>
  screen.queryByRole("complementary", { name: "Ticket detail pane" });

describe("sending from the AI drawer with Enter", () => {
  it.each([
    ["while composing", { isComposing: true }],
    ["as Safari reports the end of a composition", { keyCode: 229 }],
  ])("leaves an input method its Enter, %s", async (_when, press) => {
    const { client } = createFakeWorkspace();
    client.sendAiChat.mockReturnValue(new Promise(() => {}));
    const { user } = renderWithClient(
      <AiDrawer open onClose={vi.fn()} serverMeta={null} />,
      client,
    );
    const question = screen.getByRole("textbox", { name: "Ask Workspace AI" });
    await user.type(question, "にほんご");

    // The input method needs the key's default action to take the text over.
    expect(fireEvent.keyDown(question, { key: "Enter", ...press })).toBe(true);
    // A request would start a moment after the key press.
    await act(() => new Promise((resolve) => setTimeout(resolve, 0)));
    expect(client.sendAiChat).not.toHaveBeenCalled();
    expect(question).toHaveValue("にほんご");

    await user.type(question, "{Enter}");
    await waitFor(() =>
      expect(client.sendAiChat).toHaveBeenCalledOnce(),
    );
  });
});

describe("closing the AI drawer with Escape", () => {
  function setup(neighbor?: React.ReactNode) {
    const onClose = vi.fn();
    const view = renderWithClient(
      <>
        {neighbor}
        <AiDrawer open onClose={onClose} serverMeta={null} />
      </>,
      createFakeWorkspace().client,
    );
    return { ...view, onClose };
  }

  it("works from anywhere, its own field included", async () => {
    const { user, onClose } = setup();
    await user.keyboard("{Escape}");
    await user.type(
      screen.getByRole("textbox", { name: "Ask Workspace AI" }),
      "{Escape}",
    );
    expect(onClose).toHaveBeenCalledTimes(2);
  });

  it("does nothing beside the page on a wide screen", async () => {
    window.innerWidth = 1280;
    const { user, onClose } = setup();
    await user.keyboard("{Escape}");
    expect(onClose).not.toHaveBeenCalled();
  });

  it.each([
    ["a modal dialog", <div role="dialog" aria-modal="true" />],
    ["open search results", <input type="search" aria-expanded="true" />],
  ])("leaves the key to %s", async (_what, neighbor) => {
    const { user, onClose } = setup(neighbor);
    await user.keyboard("{Escape}");
    expect(onClose).not.toHaveBeenCalled();
  });

  it("closes what lies on top first: the search, then the ticket, then the drawer", async () => {
    const { client } = createFakeWorkspace();
    const { user, history } = renderApp("/board?ticket=tkt_export", client);
    await screen.findByRole("textbox", { name: "Title" });
    await user.click(screen.getByRole("button", { name: /^AI/ }));
    expect(drawer()).toBeVisible();
    const search = screen.getByRole("searchbox", { name: "Global search" });
    await user.click(search);

    await user.keyboard("{Escape}");
    expect(search).not.toHaveFocus();
    expect(ticketPane()).toBeVisible();
    expect(drawer()).toBeVisible();

    await user.keyboard("{Escape}");
    await waitFor(() => expect(ticketPane()).not.toBeInTheDocument());
    expect(currentUrl(history)).toBe("/board");
    expect(drawer()).toBeVisible();

    await user.keyboard("{Escape}");
    await waitFor(() => expect(drawer()).not.toBeInTheDocument());
  });
});
