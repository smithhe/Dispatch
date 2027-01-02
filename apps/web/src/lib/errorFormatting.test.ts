import { afterEach, describe, expect, it, vi } from "vitest";
import { apiError } from "../test/fakeClient";
import { formatErrorDetails, reportError } from "./errorFormatting";

describe("reportError", () => {
  afterEach(() => {
    vi.useRealTimers();
  });

  it("repeats what the server said and records when", () => {
    vi.useFakeTimers({ now: Date.UTC(2026, 11, 20, 12) });
    expect(reportError(apiError(409, "Already answered."), "Try again.")).toEqual(
      { message: "Already answered.", at: "2026-12-20T12:00:00.000Z" },
    );
  });

  it.each([new TypeError("x is undefined"), "text", undefined])(
    "hides the details of any other failure",
    (error) => {
      expect(reportError(error, "Could not send.").message).toBe(
        "Could not send.",
      );
    },
  );
});

describe("formatErrorDetails", () => {
  it("writes one fact per line in a fixed order", () => {
    expect(
      formatErrorDetails({
        timestamp: "2026-12-20T12:00:00Z",
        turnId: "turn_1",
        roomId: "room_1",
        sessionId: "chat_1",
        agentName: "Ada Builder",
        failedTools: [
          { toolName: "run_tests", reason: " exit 1 " },
          { toolName: "deploy", reason: "  " },
          { toolName: "lint" },
        ],
        message: "  The harness stopped.\n",
        title: "Turn Failed",
      }),
    ).toBe(
      [
        "Turn Failed: The harness stopped.",
        "Failed tool: run_tests - exit 1",
        "Failed tool: deploy",
        "Failed tool: lint",
        "Agent: Ada Builder",
        "Session: chat_1",
        "Room: room_1",
        "Turn: turn_1",
        "Time: 2026-12-20T12:00:00Z",
      ].join("\n"),
    );
  });

  it("leaves out whatever is unknown", () => {
    expect(
      formatErrorDetails({
        title: "Turn Failed",
        message: "   ",
        failedTools: [],
        agentName: "",
      }),
    ).toBe("Turn Failed");
  });
});
