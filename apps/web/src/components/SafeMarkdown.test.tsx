import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";
import { SafeMarkdown, sanitizeMarkdownUrl } from "./SafeMarkdown";
import { buildSandboxedHtmlSrcDoc } from "./SandboxedHtmlPreview";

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

  it("renders fenced code blocks with language badge, copy success, and copy failure feedback", async () => {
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

    writeText.mockRejectedValueOnce(new Error("permission denied"));
    await user.click(screen.getByRole("button", { name: "Copied" }));
    expect(
      await screen.findByRole("button", { name: "Copy failed" }),
    ).toBeInTheDocument();
  });

  it("terminates safely on mid-stream headings, rich code fences, nested backticks, and pathological bracket strings", () => {
    // Previously caused an infinite loop on "# ", "## ", ```ts title="a.ts", ```c#, ````md
    const cases = [
      "# ",
      "## ",
      '```ts title="a.ts"\nconst x = 1;\n```',
      "```c#\nConsole.WriteLine(1);\n```",
      "````md\n```ts\ninner()\n```\n````",
    ];

    for (const input of cases) {
      const { unmount } = render(<SafeMarkdown content={input} />);
      unmount();
    }

    render(
      <SafeMarkdown
        content={'```ts title="a.ts"\nexport const n = 1;\n```\n\n````md\n```js\n1+1\n```\n````'}
      />,
    );
    expect(screen.getByText("ts")).toBeInTheDocument();
    expect(screen.getByText("export const n = 1;")).toBeInTheDocument();
    expect(screen.getByText("md")).toBeInTheDocument();
    expect(screen.getByText(/```js/)).toBeInTheDocument();

    // Pathological repeated '[' should complete quickly without quadratic ReDoS.
    const start = performance.now();
    const adversarial = "[".repeat(4_000) + "a](https://example.org)";
    const { unmount } = render(<SafeMarkdown content={adversarial} />);
    const elapsedMs = performance.now() - start;
    expect(elapsedMs).toBeLessThan(500);
    unmount();
  });

  it("preserves unquoted snake_case identifiers while still rendering standalone underscore emphasis", () => {
    render(
      <SafeMarkdown
        content="Set chat_autonomy_mode on agent_chat_sessions (and foo__bar__baz), with _italic_ and __bold__."
      />,
    );

    expect(
      screen.getByText(/chat_autonomy_mode on agent_chat_sessions/),
    ).toBeInTheDocument();
    expect(screen.getByText(/foo__bar__baz/)).toBeInTheDocument();
    expect(screen.getByText("italic").tagName).toBe("EM");
    expect(screen.getByText("bold").tagName).toBe("STRONG");
  });

  it("does not treat single-line triple-backtick prose as an unclosed fenced code block and renders horizontal rules", () => {
    const { container } = render(
      <SafeMarkdown
        content={"```inline_token```\n\n---\n\nFollowing paragraph stays outside code block."}
      />,
    );

    expect(container.querySelector("hr.md-hr")).toBeInTheDocument();
    expect(
      screen.getByText("Following paragraph stays outside code block.").tagName,
    ).toBe("P");
  });

  it("renders full GFM tables, task lists, strikethrough, autolinks, and blocks unsafe image schemes", () => {
    const md = [
      "| Service | Status |",
      "| --- | --- |",
      "| API | **Healthy** |",
      "| Worker | ~~Degraded~~ |",
      "",
      "- [x] Deploy build",
      "- [ ] Run smoke tests",
      "",
      "Docs: https://example.org/docs",
      "",
      "![Bad img](javascript:alert(1))",
    ].join("\n");

    const { container } = render(<SafeMarkdown content={md} />);

    expect(container.querySelector("table.md-table")).toBeInTheDocument();
    expect(screen.getByText("Service").tagName).toBe("TH");
    expect(screen.getByText("Healthy").tagName).toBe("STRONG");
    expect(screen.getByText("Degraded").tagName).toBe("DEL");

    const checkboxes = container.querySelectorAll('input[type="checkbox"]');
    expect(checkboxes).toHaveLength(2);
    expect((checkboxes[0] as HTMLInputElement).checked).toBe(true);
    expect((checkboxes[1] as HTMLInputElement).checked).toBe(false);

    const autolink = screen.getByRole("link", {
      name: "https://example.org/docs",
    });
    expect(autolink).toHaveAttribute("href", "https://example.org/docs");
    expect(autolink).toHaveAttribute("rel", "noopener noreferrer");

    expect(container.querySelector("img")).toBeNull();
    expect(screen.getByText("Bad img")).toBeInTheDocument();
  });

  it("renders HTML/SVG visual blocks in an opaque-origin sandboxed iframe with strict CSP and Preview/Code toggle", async () => {
    const user = userEvent.setup();
    const htmlVisual = [
      "```html-preview",
      "<style>body { color: var(--foreground); }</style>",
      '<svg width="100" height="40"><rect width="100" height="40" /></svg>',
      "```",
    ].join("\n");

    const { unmount: unmountFirst } = render(
      <SafeMarkdown content={htmlVisual} />,
    );

    // Defaults to Preview when not streaming.
    const iframe = screen.getByTitle(
      "Sandboxed HTML visualization",
    ) as HTMLIFrameElement;
    expect(iframe.tagName).toBe("IFRAME");
    expect(iframe.getAttribute("sandbox")).toBe("allow-scripts");
    expect(iframe.getAttribute("sandbox")).not.toContain("allow-same-origin");
    expect(iframe.getAttribute("sandbox")).not.toContain("allow-top-navigation");
    expect(iframe.getAttribute("sandbox")).not.toContain("allow-forms");
    expect(iframe.getAttribute("sandbox")).not.toContain("allow-popups");
    expect(iframe.getAttribute("referrerpolicy")).toBe("no-referrer");

    const srcDoc = iframe.getAttribute("srcdoc") ?? "";
    expect(srcDoc).toContain(
      "default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; img-src data: https:; font-src data:;",
    );
    expect(srcDoc).toContain("--background:");
    expect(srcDoc).toContain("--chart-1:");

    // Toggle Preview -> Code -> Preview.
    await user.click(screen.getByRole("button", { name: "Code" }));
    expect(
      screen.queryByTitle("Sandboxed HTML visualization"),
    ).not.toBeInTheDocument();
    expect(screen.getByText(/<svg width="100"/)).toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: "Preview" }));
    expect(
      screen.getByTitle("Sandboxed HTML visualization"),
    ).toBeInTheDocument();

    unmountFirst();

    // Cleanly mount fresh streaming instance to verify default mode, then transition to non-streaming
    // without remounting and flip automatically to Preview.
    const streamed = render(
      <SafeMarkdown
        content={"```html\n<!doctype html><html><body>Streamed</body></html>\n```"}
        isStreaming
      />,
    );
    expect(streamed.getByText(/Streamed/)).toBeInTheDocument();
    expect(
      streamed.queryByTitle("Sandboxed HTML visualization"),
    ).not.toBeInTheDocument();

    streamed.rerender(
      <SafeMarkdown
        content={"```html\n<!doctype html><html><body>Streamed</body></html>\n```"}
        isStreaming={false}
      />,
    );
    expect(
      streamed.getByTitle("Sandboxed HTML visualization"),
    ).toBeInTheDocument();
    streamed.unmount();
  });

  it("hardens buildSandboxedHtmlSrcDoc against comment CSP bypasses, untrusted meta/base tags, and $ replacement tokens", () => {
    const hostile =
      '<!-- <html><head> --><base href="https://evil.test/"><meta http-equiv="Content-Security-Policy" content="default-src *"><script>fetch("https://evil.test"); const x = "$&$1";</script><p>Price: $&</p>';
    const srcDoc = buildSandboxedHtmlSrcDoc(hostile, "sbx_sec_1", {
      "--background": "#1f1e1c",
      "--foreground": "#f5f4f0",
    });

    const parsed = new DOMParser().parseFromString(srcDoc, "text/html");
    const headChildren = Array.from(parsed.head.children);
    expect(headChildren[0]?.tagName).toBe("META");
    expect(headChildren[0]?.getAttribute("charset")).toBe("utf-8");
    expect(headChildren[1]?.tagName).toBe("META");
    expect(headChildren[1]?.getAttribute("http-equiv")).toBe(
      "Content-Security-Policy",
    );
    expect(headChildren[1]?.getAttribute("content")).toContain(
      "default-src 'none'",
    );
    expect(headChildren[2]?.tagName).toBe("STYLE");

    // Untrusted <base> and attacker CSP meta must be completely stripped.
    expect(parsed.querySelectorAll("base")).toHaveLength(0);
    const allCspMetas = Array.from(
      parsed.querySelectorAll("meta[http-equiv]"),
    ).filter(
      (m) =>
        (m.getAttribute("http-equiv") ?? "").toLowerCase() ===
        "content-security-policy",
    );
    expect(allCspMetas).toHaveLength(1);

    // Literal `$&` / `$1` preserved without String.replace corruption.
    expect(srcDoc).toContain('const x = "$&$1";');
    expect(srcDoc).toContain("<p>Price: $&amp;</p>");
    // Height measurement script must measure body only (never docEl.scrollHeight) so visuals can shrink.
    expect(srcDoc).not.toContain("docEl.scrollHeight");
  });
});
