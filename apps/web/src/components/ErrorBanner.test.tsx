import type { UseQueryResult } from "@tanstack/react-query";
import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import {
  MAX_MESSAGE_BYTES,
  messageByteLength,
  MessageLengthNotice,
  StaleDataBanner,
} from "./ErrorBanner";

describe("StaleDataBanner", () => {
  const failed = (data?: unknown) =>
    ({
      isError: true,
      isFetching: false,
      data,
      error: new TypeError("Failed to fetch"),
      errorUpdatedAt: 0,
    }) as unknown as UseQueryResult<unknown>;

  it.each([
    ["the query has data", failed([]), undefined, true],
    ["the query has none", failed(), undefined, false],
    ["other data is on screen", failed(), true, true],
    ["nothing else is on screen", failed([]), false, false],
  ])("when %s", (_when, query, hasData, isShown) => {
    render(
      <StaleDataBanner
        query={query}
        hasData={hasData}
        message="Unable to refresh this chat"
      />,
    );
    expect(screen.queryAllByRole("button", { name: "Retry" })).toHaveLength(
      isShown ? 1 : 0,
    );
  });
});

describe("message length", () => {
  it("is counted as the server does, in the UTF-8 bytes of the trimmed text", () => {
    expect(messageByteLength("  plain\n")).toBe(5);
    expect(messageByteLength("é")).toBe(2);
    expect(messageByteLength("界")).toBe(3);
    expect(messageByteLength("🚀")).toBe(4);
  });

  it("is shown near the limit, and as an error past it", () => {
    const { container, rerender } = render(<MessageLengthNotice bytes={7000} />);
    expect(container).toBeEmptyDOMElement();

    rerender(<MessageLengthNotice bytes={MAX_MESSAGE_BYTES} />);
    expect(container).toHaveTextContent(/^8,192 \/ 8,192 bytes$/);
    expect(screen.queryByRole("alert")).toBeNull();

    rerender(<MessageLengthNotice bytes={MAX_MESSAGE_BYTES + 1} />);
    expect(container).toHaveTextContent("8,193 / 8,192 bytes");
    expect(screen.getByRole("alert")).toHaveTextContent(
      "This message is too long to send.",
    );
  });
});
