import type { UseQueryResult } from "@tanstack/react-query";
import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import {
  MAX_MESSAGE_BYTES,
  messageByteLength,
  messageLengthAria,
  MessageLengthNotice,
  StaleDataBanner,
  trimMessage,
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

  it.each([
    "",
    " \n\t ",
    "a",
    "\u007f\u0080\u07ff\u0800\uffff",
    "naïve 界 🚀👩‍🚀 e\u0301",
    "🚀",
    // Half of a surrogate pair, at the start, in the middle, and at the end.
    "\udc00a\ud800b\ud800",
  ])("counts %j as an encoder does", (text) => {
    expect(messageByteLength(text)).toBe(
      new TextEncoder().encode(trimMessage(text)).length,
    );
  });

  it("leaves out what the server trims, which is not quite what `trim` does", () => {
    // `char::is_whitespace` in Rust is the Unicode property. All of it is in the first plane.
    for (let code = 0; code <= 0xffff; code += 1) {
      const char = String.fromCharCode(code);
      const isTrimmed = trimMessage(`${char}a${char}`) === "a";
      if (isTrimmed !== /\p{White_Space}/u.test(char)) {
        expect.fail(`U+${code.toString(16)} is trimmed: ${isTrimmed}`);
      }
    }
    expect(messageByteLength("\u0085 ok \u0085")).toBe(2);
    expect(messageByteLength("\u0085")).toBe(0);
    expect(messageByteLength("a\u0085b")).toBe(4);
    expect(messageByteLength("\ufeffok")).toBe(5);
  });

  it("is shown near the limit, and as an error past it", () => {
    // Nine tenths of the limit, in whole bytes.
    const { container, rerender } = render(<MessageLengthNotice bytes={7371} />);
    expect(container).toBeEmptyDOMElement();
    expect(messageLengthAria(7371, "length")).toEqual({});

    rerender(<MessageLengthNotice id="length" bytes={7372} />);
    expect(container).toHaveTextContent(/^7,372 \/ 8,192 bytes$/);
    expect(container.firstElementChild).toHaveAttribute("id", "length");
    expect(messageLengthAria(7372, "length")).toEqual({
      "aria-describedby": "length",
    });

    rerender(<MessageLengthNotice bytes={MAX_MESSAGE_BYTES} />);
    expect(container).toHaveTextContent(/^8,192 \/ 8,192 bytes$/);
    expect(screen.queryByRole("alert")).toBeNull();

    rerender(<MessageLengthNotice bytes={MAX_MESSAGE_BYTES + 1} />);
    expect(container).toHaveTextContent("8,193 / 8,192 bytes");
    expect(screen.getByRole("alert")).toHaveTextContent(
      /^This message exceeds the 8,192-byte limit\.$/,
    );
    expect(messageLengthAria(MAX_MESSAGE_BYTES + 1, "length")).toEqual({
      "aria-invalid": true,
      "aria-describedby": "length",
    });
  });
});
