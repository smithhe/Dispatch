import { render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import { ApiError } from "../api/client";
import { makeQuestion } from "../test/agentQuestionFixture";
import type { AgentQuestionItem } from "../types";
import {
  InlineQuestionCard,
  type InlineQuestionCardProps,
} from "./InlineQuestionCard";

function renderCard(
  question: AgentQuestionItem,
  props: Partial<InlineQuestionCardProps> = {},
) {
  const onAnswer = vi.fn<InlineQuestionCardProps["onAnswer"]>(async () => {});
  const onDismiss = vi.fn<InlineQuestionCardProps["onDismiss"]>(async () => {});
  const element = (item: AgentQuestionItem) => (
    <InlineQuestionCard
      question={item}
      surface="chat"
      onAnswer={onAnswer}
      onDismiss={onDismiss}
      {...props}
    />
  );
  const view = render(element(question));
  return {
    user: userEvent.setup(),
    onAnswer,
    onDismiss,
    update: (item: AgentQuestionItem) => view.rerender(element(item)),
  };
}

const submit = () => screen.getByRole("button", { name: "Submit answer" });

describe("InlineQuestionCard", () => {
  it("answers a single-choice question, marking the recommended option without choosing it", async () => {
    const question = makeQuestion({ context: "Traffic is **low** today." });
    const { user, onAnswer } = renderCard(question);

    const card = screen.getByRole("region", { name: "Pick a rollout plan" });
    expect(within(card).getByText("Needs your answer")).toBeInTheDocument();
    expect(within(card).getByText("Lead Engineer")).toBeInTheDocument();
    expect(within(card).getByText("Rollout")).toBeInTheDocument();
    expect(within(card).getByText("low").tagName).toBe("STRONG");

    const canary = screen.getByRole("radio", { name: "Canary first" });
    expect(canary).toHaveAccessibleDescription(
      /Recommended.*One region for a day\./,
    );
    expect(
      screen.getByRole("radio", { name: "Everywhere at once" }),
    ).not.toHaveAccessibleDescription();
    for (const radio of screen.getAllByRole("radio")) {
      expect(radio).not.toBeChecked();
    }
    expect(submit()).toBeDisabled();

    await user.click(canary);
    await user.click(submit());
    expect(onAnswer).toHaveBeenCalledExactlyOnceWith(question, {
      answers: [{ question_id: "plan", selected_option_ids: ["canary"] }],
    });
  });

  it("sends every option picked in a multi-select question", async () => {
    const [prompt] = makeQuestion().questions;
    const { user, onAnswer } = renderCard(
      makeQuestion({
        questions: [{ ...prompt!, multi_select: true, allow_custom: false }],
      }),
    );
    expect(screen.queryByRole("textbox")).toBeNull();

    const canary = screen.getByRole("checkbox", { name: "Canary first" });
    await user.click(canary);
    await user.click(
      screen.getByRole("checkbox", { name: "Everywhere at once" }),
    );
    await user.click(submit());
    expect(onAnswer.mock.lastCall?.[1].answers).toEqual([
      { question_id: "plan", selected_option_ids: ["canary", "all"] },
    ]);

    await user.click(canary);
    await user.click(submit());
    expect(onAnswer.mock.lastCall?.[1].answers).toEqual([
      { question_id: "plan", selected_option_ids: ["all"] },
    ]);
  });

  it("lets the owner write an answer in place of the listed options", async () => {
    const { user, onAnswer } = renderCard(makeQuestion());
    await user.click(screen.getByRole("radio", { name: "Canary first" }));
    await user.click(screen.getByRole("radio", { name: "Something else" }));

    // Choosing it is not an answer until there is text.
    const field = screen.getByRole("textbox", { name: "Your own answer" });
    expect(field).toHaveFocus();
    expect(submit()).toBeDisabled();
    await user.type(field, "   ");
    expect(submit()).toBeDisabled();

    await user.type(field, "Wait for Monday");
    expect(screen.getByRole("radio", { name: "Canary first" })).not.toBeChecked();
    await user.click(submit());
    expect(onAnswer.mock.lastCall?.[1].answers).toEqual([
      {
        question_id: "plan",
        selected_option_ids: [],
        custom_text: "Wait for Monday",
      },
    ]);
  });

  it("submits several questions together once all are answered, with an optional note", async () => {
    const [prompt] = makeQuestion().questions;
    const { user, onAnswer } = renderCard(
      makeQuestion({
        questions: [prompt!, { id: "owner", prompt: "Who watches the rollout?" }],
      }),
    );
    expect(screen.getByText("0 of 2 answered")).toBeInTheDocument();
    await user.click(screen.getByRole("radio", { name: "Everywhere at once" }));
    expect(screen.getByText("1 of 2 answered")).toBeInTheDocument();
    expect(submit()).toBeDisabled();

    await user.type(
      screen.getByRole("textbox", { name: "Who watches the rollout?" }),
      "The on-call lead",
    );
    await user.click(screen.getByRole("button", { name: "Add a note" }));
    await user.type(
      screen.getByRole("textbox", { name: "Note (optional)" }),
      "Announce it first",
    );
    await user.click(submit());
    expect(onAnswer.mock.lastCall?.[1]).toEqual({
      answers: [
        { question_id: "plan", selected_option_ids: ["all"] },
        {
          question_id: "owner",
          selected_option_ids: [],
          custom_text: "The on-call lead",
        },
      ],
      note: "Announce it first",
    });
  });

  it("keeps the draft and explains when the answer is refused", async () => {
    const { user, onAnswer } = renderCard(makeQuestion());
    onAnswer.mockRejectedValueOnce(
      new ApiError(409, "conflict", "This question was already answered."),
    );
    await user.click(screen.getByRole("radio", { name: "Canary first" }));
    await user.click(submit());
    expect(await screen.findByRole("alert")).toHaveTextContent(
      "This question was already answered.",
    );
    expect(screen.getByRole("radio", { name: "Canary first" })).toBeChecked();
    expect(submit()).toBeEnabled();
  });

  it("dismisses without an answer and moves focus to the settled card", async () => {
    const question = makeQuestion();
    const { user, onAnswer, onDismiss, update } = renderCard(question);
    await user.click(screen.getByRole("button", { name: "Dismiss" }));
    expect(onDismiss).toHaveBeenCalledExactlyOnceWith(question);
    expect(onAnswer).not.toHaveBeenCalled();

    update({ ...question, status: "dismissed" });
    const card = screen.getByRole("region", { name: "Pick a rollout plan" });
    await waitFor(() => expect(card).toHaveFocus());
    expect(within(card).getByText("Dismissed")).toBeInTheDocument();
    expect(card).toHaveTextContent("Dismissed without an answer");
    expect(within(card).queryByRole("button")).toBeNull();
  });

  it("shows what was answered, read-only", () => {
    renderCard(
      makeQuestion({
        status: "answered",
        answers: [
          {
            question_id: "plan",
            selected_option_ids: ["canary"],
            custom_text: "Then two more regions",
          },
        ],
        answer_note: "Good plan",
        answered_at: "2026-12-27T18:05:00Z",
      }),
    );
    const card = screen.getByRole("region", { name: "Pick a rollout plan" });
    expect(
      within(card).getByText("Answered", { selector: ".pill" }),
    ).toBeInTheDocument();
    const chosen = within(card).getByRole("list", { name: "Selected answers" });
    expect(chosen).toHaveTextContent("Canary first");
    expect(chosen).not.toHaveTextContent("Everywhere at once");
    expect(card).toHaveTextContent("Then two more regions");
    expect(card).toHaveTextContent("Good plan");
    expect(within(card).queryByRole("form")).toBeNull();
    expect(within(card).queryByRole("radio")).toBeNull();
    expect(within(card).queryByRole("button")).toBeNull();
  });

  it("names the room a chat question came from and opens it there", async () => {
    const onOpenCommsRoom = vi.fn();
    const bridged = makeQuestion({
      source_kind: "comms",
      comms_room_id: "room_1",
      comms_room_title: "Release sync",
    });
    const { user } = renderCard(bridged, { onOpenCommsRoom });
    expect(screen.getByText("From room: Release sync")).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "View room" }));
    expect(onOpenCommsRoom).toHaveBeenCalledWith("room_1", "q_1");
  });

  it("leaves the room out when the card is already in that room", () => {
    renderCard(
      makeQuestion({ source_kind: "comms", comms_room_id: "room_1" }),
      { surface: "comms" },
    );
    expect(screen.queryByText(/^From room/)).toBeNull();
  });
});
