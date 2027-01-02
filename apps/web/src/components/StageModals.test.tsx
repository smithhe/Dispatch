import { fireEvent, render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import { makeTicket } from "../test/fakeClient";
import type { OwnerTicketSummary } from "../types";
import {
  BlockTicketModal,
  CompleteTicketModal,
  StopTicketModal,
} from "./StageModals";

describe("BlockTicketModal", () => {
  function setup(ticket = makeTicket()) {
    const onCancel = vi.fn();
    const onConfirm = vi.fn();
    const modal = (props: { pending?: boolean; error?: string } = {}) => (
      <BlockTicketModal
        ticket={ticket}
        pending={props.pending ?? false}
        error={props.error}
        onCancel={onCancel}
        onConfirm={onConfirm}
      />
    );
    const view = render(modal());
    return {
      onCancel,
      onConfirm,
      user: userEvent.setup(),
      update: (props: { pending?: boolean; error?: string }) =>
        view.rerender(modal(props)),
    };
  }
  const reason = () => screen.getByRole("textbox", { name: "Blocker Reason" });
  const owner = () => screen.getByRole("textbox", { name: "Blocker Owner" });
  const nextAction = () => screen.getByRole("textbox", { name: "Next Action" });
  const confirm = () => screen.getByRole("button", { name: "Confirm Blocked" });

  it("requires the reason, owner, and next action", () => {
    setup();

    expect(
      screen.getByRole("dialog", { name: "Move to Blocked — tkt_export" }),
    ).toBeVisible();
    expect(reason()).toBeRequired();
    expect(owner()).toBeRequired();
    expect(nextAction()).toBeRequired();
  });

  it.each([
    { missing: "reason", values: ["", "Dana", "Ask for access"] },
    { missing: "owner", values: ["No access", "", "Ask for access"] },
    { missing: "next action", values: ["No access", "Dana", ""] },
    { missing: "reason but spaces", values: ["  ", "Dana", "Ask for access"] },
    { missing: "owner but spaces", values: ["No access", "  ", "Ask for access"] },
    { missing: "next action but spaces", values: ["No access", "Dana", "  "] },
  ])("does not submit without the $missing", async ({ values }) => {
    const { user, onConfirm } = setup();
    for (const [index, field] of [reason(), owner(), nextAction()].entries()) {
      await user.clear(field);
      if (values[index]) await user.type(field, values[index]);
    }

    await user.click(confirm());

    expect(onConfirm).not.toHaveBeenCalled();
    expect(reason()).toHaveValue(values[0]);
    expect(owner()).toHaveValue(values[1]);
    expect(nextAction()).toHaveValue(values[2]);
  });

  it("says what is missing when a field holds only spaces", async () => {
    const { user } = setup();
    await user.type(reason(), "   ");
    await user.type(nextAction(), "Ask for access");

    await user.click(confirm());

    expect(screen.getByRole("alert")).toHaveTextContent(
      "Reason, owner, and next action are all required.",
    );
  });

  it("submits the trimmed values once all are given", async () => {
    const { user, onConfirm } = setup();
    await user.type(reason(), " No access to staging ");
    await user.clear(owner());
    await user.type(owner(), " Dana ");
    await user.type(nextAction(), " Ask for access ");

    await user.click(confirm());

    expect(onConfirm).toHaveBeenCalledExactlyOnceWith({
      reason: "No access to staging",
      owner: "Dana",
      next_action: "Ask for access",
    });
  });

  it("keeps the values when the server refuses them", async () => {
    const { user, onConfirm, update } = setup();
    await user.type(reason(), "No access");
    await user.type(nextAction(), "Ask for access");
    await user.click(confirm());

    update({ pending: true });
    expect(screen.getByRole("button", { name: "Blocking..." })).toBeDisabled();

    update({ error: "The ticket is already stopped." });
    expect(screen.getByRole("alert")).toHaveTextContent(
      "The ticket is already stopped.",
    );
    expect(reason()).toHaveValue("No access");
    expect(nextAction()).toHaveValue("Ask for access");

    await user.click(confirm());
    expect(onConfirm).toHaveBeenCalledTimes(2);
  });

  it("starts from the blocker the ticket already has", () => {
    setup(
      makeTicket({
        blocker: {
          reason: "Waiting for a key",
          owner: "Dana",
          next_action: "Rotate the key",
          prior_stage: "ready",
        },
      }),
    );

    expect(reason()).toHaveValue("Waiting for a key");
    expect(owner()).toHaveValue("Dana");
    expect(nextAction()).toHaveValue("Rotate the key");
  });

  it("cancels from the button and with Escape", async () => {
    const { user, onCancel, onConfirm } = setup();

    await user.click(screen.getByRole("button", { name: "Cancel" }));
    await user.keyboard("{Escape}");

    expect(onCancel).toHaveBeenCalledTimes(2);
    expect(onConfirm).not.toHaveBeenCalled();
  });
});

describe("CompleteTicketModal", () => {
  function setup(
    ticket = makeTicket(),
    props: { pending?: boolean; error?: string } = {},
  ) {
    const onCancel = vi.fn();
    const onConfirm = vi.fn();
    render(
      <CompleteTicketModal
        ticket={ticket}
        pending={props.pending ?? false}
        error={props.error}
        onCancel={onCancel}
        onConfirm={onConfirm}
      />,
    );
    return { onCancel, onConfirm, user: userEvent.setup() };
  }
  const verified = () =>
    screen.getByRole("checkbox", { name: "Verification checks completed" });
  const merged = () =>
    screen.getByRole("checkbox", {
      name: "Pull request merged with unlocked review gate",
    });
  const markDone = () => screen.getByRole("button", { name: "Mark Done" });

  it("attests to nothing on the owner's behalf", async () => {
    const { user, onConfirm } = setup();
    expect(
      screen.getByRole("dialog", { name: "Complete Ticket — tkt_export" }),
    ).toBeVisible();
    expect(verified()).not.toBeChecked();
    expect(merged()).not.toBeChecked();
    expect(markDone()).toBeDisabled();

    await user.click(verified());
    await user.click(merged());
    await user.click(markDone());

    expect(onConfirm).toHaveBeenCalledExactlyOnceWith({
      verified: true,
      prMerged: true,
    });
  });

  it.each([
    ["the verification", verified],
    ["the merge", merged],
  ])("is not confirmed by %s alone", async (_what, checkbox) => {
    const { user, onConfirm } = setup();

    await user.click(checkbox());
    await user.click(markDone());
    fireEvent.submit(markDone().closest("form")!);

    expect(markDone()).toBeDisabled();
    expect(onConfirm).not.toHaveBeenCalled();
  });

  it("starts over for the next ticket", async () => {
    const modal = (ticket: OwnerTicketSummary) => (
      <CompleteTicketModal
        ticket={ticket}
        pending={false}
        onCancel={vi.fn()}
        onConfirm={vi.fn()}
      />
    );
    const user = userEvent.setup();
    const { rerender } = render(modal(makeTicket()));
    await user.click(verified());
    await user.click(merged());

    rerender(modal(makeTicket({ id: "tkt_import" })));

    expect(verified()).not.toBeChecked();
    expect(merged()).not.toBeChecked();
    expect(markDone()).toBeDisabled();
  });

  it("does not ask about a pull request for other work", async () => {
    const { user, onConfirm } = setup(makeTicket({ kind: "non_code" }));
    expect(
      screen.queryByRole("checkbox", { name: /pull request/i }),
    ).not.toBeInTheDocument();
    expect(markDone()).toBeDisabled();

    await user.click(verified());
    await user.click(markDone());

    expect(onConfirm).toHaveBeenCalledExactlyOnceWith({
      verified: true,
      prMerged: false,
    });
  });

  it("cannot be confirmed twice while completing", () => {
    setup(makeTicket(), { pending: true });

    expect(screen.getByRole("button", { name: "Completing..." })).toBeDisabled();
  });

  it("shows why the server refused", () => {
    setup(makeTicket(), { error: "The review gate is locked." });

    expect(screen.getByRole("alert")).toHaveTextContent(
      "The review gate is locked.",
    );
  });

  it("sends nothing when cancelled", async () => {
    const { user, onCancel, onConfirm } = setup();

    await user.click(screen.getByRole("button", { name: "Cancel" }));
    await user.keyboard("{Escape}");

    expect(onCancel).toHaveBeenCalledTimes(2);
    expect(onConfirm).not.toHaveBeenCalled();
  });
});

describe("StopTicketModal", () => {
  it("needs a reason", async () => {
    const user = userEvent.setup();
    const onConfirm = vi.fn();
    render(
      <StopTicketModal
        ticket={makeTicket()}
        pending={false}
        onCancel={vi.fn()}
        onConfirm={onConfirm}
      />,
    );
    const reason = screen.getByRole("textbox", { name: "Halt Reason" });
    const confirm = screen.getByRole("button", { name: "Confirm Halt Ticket" });

    await user.clear(reason);
    expect(confirm).toBeDisabled();
    await user.type(reason, "   ");
    expect(confirm).toBeDisabled();

    await user.type(reason, "Wrong approach ");
    await user.click(confirm);
    expect(onConfirm).toHaveBeenCalledExactlyOnceWith("Wrong approach");
  });
});
