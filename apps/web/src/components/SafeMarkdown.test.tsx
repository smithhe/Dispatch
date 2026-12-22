import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import { SafeMarkdown, sanitizeMarkdownUrl } from "./SafeMarkdown";

describe("SafeMarkdown", () => {
  it("renders headings, inline formatting, lists, blockquotes, and valid http(s) links safely", () => {
    const markdown = [
      "## Summary",
      "",
      "Check **bold**, *italic*, and `inline_code` with [Docs](https://example.org/docs).",
      "",
      "> Quoted policy note",
      "",
      "- First item",
      "- Second item",
      "",
      "1. Step one",
      "2. Step two",
    ].join("\n");

    render(<SafeMarkdown content={markdown} />);

    expect(
      screen.getByRole("heading", { level: 2, name: "Summary" }),
    ).toBeInTheDocument();
    expect(screen.getByText("bold").tagName).toBe("STRONG");
    expect(screen.getByText("italic").tagName).toBe("EM");
    expect(screen.getByText("inline_code").tagName).toBe("CODE");

    const link = screen.getByRole("link", { name: "Docs" });
    expect(link).toHaveAttribute("href", "https://example.org/docs");
    expect(link).toHaveAttribute("rel", "noopener noreferrer");
    expect(link).toHaveAttribute("target", "_blank");

    expect(screen.getByText("Quoted policy note")).toBeInTheDocument();
    expect(screen.getByText("First item")).toBeInTheDocument();
    expect(screen.getByText("Step two")).toBeInTheDocument();
  });

  it("blocks javascript:, data:, and credentialed URLs and never executes raw HTML", () => {
    const markdown = [
      'Raw HTML: <img src=x onerror="alert(1)"><script>alert(2)</script>',
      "Unsafe JS: [Click me](javascript:alert(1))",
      "Unsafe Data: [Payload](data:text/html,<script>alert(1)</script>)",
      "Unsafe Creds: [Creds](https://user:pass@example.org/)",
      "Safe HTTP: [Local](http://localhost:8080/healthz)",
    ].join("\n\n");

    const { container } = render(<SafeMarkdown content={markdown} />);

    expect(container.querySelector("script")).toBeNull();
    expect(container.querySelector("img")).toBeNull();
    expect(screen.queryByRole("link", { name: "Click me" })).toBeNull();
    expect(screen.queryByRole("link", { name: "Payload" })).toBeNull();
    expect(screen.queryByRole("link", { name: "Creds" })).toBeNull();

    // Blocked link labels still render safely as plain text.
    expect(screen.getByText("Click me")).toBeInTheDocument();
    expect(screen.getByText("Payload")).toBeInTheDocument();
    expect(screen.getByText("Creds")).toBeInTheDocument();

    const safeLink = screen.getByRole("link", { name: "Local" });
    expect(safeLink).toHaveAttribute("href", "http://localhost:8080/healthz");

    expect(sanitizeMarkdownUrl("javascript:alert(1)")).toBeNull();
    expect(sanitizeMarkdownUrl("data:text/plain;base64,SGVsbG8=")).toBeNull();
    expect(sanitizeMarkdownUrl("vbscript:msgbox(1)")).toBeNull();
    expect(sanitizeMarkdownUrl("https://example.org/path")).toBe(
      "https://example.org/path",
    );
  });

  it("renders fenced code blocks with language badge and working copy button", async () => {
    const user = userEvent.setup();
    const writeText = vi.fn(async () => undefined);
    Object.defineProperty(navigator, "clipboard", {
      value: { writeText },
      configurable: true,
    });

    const markdown = "```ts\nconst answer = 42;\nconsole.log(answer);\n```";
    render(<SafeMarkdown content={markdown} />);

    expect(screen.getByText("ts")).toBeInTheDocument();
    expect(screen.getByText(/const answer = 42;/)).toBeInTheDocument();

    const copyBtn = screen.getByRole("button", { name: "Copy" });
    await user.click(copyBtn);
    expect(writeText).toHaveBeenCalledWith(
      "const answer = 42;\nconsole.log(answer);",
    );
    expect(
      await screen.findByRole("button", { name: "Copied" }),
    ).toBeInTheDocument();
  });
});
