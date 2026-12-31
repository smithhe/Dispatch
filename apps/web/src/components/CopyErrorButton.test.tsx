import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { expect, it, onTestFinished, vi } from "vitest";
import { CopyErrorButton } from "./CopyErrorButton";

const details = {
  title: "Turn Failed",
  message: "Provider quota exceeded",
  failedTools: [
    { toolName: "open_agent_room", reason: "Room limit reached" },
    { toolName: "github:list_issues" },
  ],
  sessionId: "chat_1",
  turnId: "turn_1",
  timestamp: "2026-12-27T18:00:00Z",
};

it("copies what failed, why, and where, then confirms", async () => {
  const user = userEvent.setup();
  render(<CopyErrorButton details={details} />);
  await user.click(screen.getByRole("button", { name: "Copy error details" }));
  expect(await screen.findByRole("button", { name: "Copied" })).toBeVisible();
  expect(await navigator.clipboard.readText()).toBe(
    [
      "Turn Failed: Provider quota exceeded",
      "Failed tool: open_agent_room - Room limit reached",
      "Failed tool: github:list_issues",
      "Session: chat_1",
      "Turn: turn_1",
      "Time: 2026-12-27T18:00:00Z",
    ].join("\n"),
  );
});

it.each([
  { copied: true, label: "Copied" },
  { copied: false, label: "Copy failed" },
])(
  "falls back to a selection without the clipboard API: $label",
  async ({ copied, label }) => {
    const user = userEvent.setup();
    vi.spyOn(navigator.clipboard, "writeText").mockRejectedValue(new Error());
    let selected = "";
    const execCommand = vi.fn(() => {
      selected = (document.activeElement as HTMLTextAreaElement).value;
      return copied;
    });
    Object.defineProperty(document, "execCommand", {
      configurable: true,
      value: execCommand,
    });
    onTestFinished(() => {
      Reflect.deleteProperty(document, "execCommand");
    });
    render(<CopyErrorButton details={details} />);
    await user.click(screen.getByRole("button", { name: "Copy error details" }));
    const button = await screen.findByRole("button", { name: label });
    expect(selected).toContain("Failed tool: open_agent_room");
    expect(button).toHaveFocus();
    expect(document.querySelector("textarea")).toBeNull();
  },
);
