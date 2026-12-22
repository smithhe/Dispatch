import { Fragment, memo, useEffect, useRef, useState, type ReactNode } from "react";

const MAX_INLINE_RECURSION_DEPTH = 6;

/**
 * Strictly validates that a link destination uses `https:` or `http:` without
 * embedded credentials. Blocks `javascript:`, `data:`, `vbscript:`, `file:`, etc.
 */
export function sanitizeMarkdownUrl(raw: string): string | null {
  const trimmed = raw.trim();
  if (!trimmed) {
    return null;
  }
  // Reject control characters or whitespace-smuggled protocols before URL parsing.
  if (/[\x00-\x1F\x7F]/.test(trimmed)) {
    return null;
  }
  try {
    const parsed = new URL(trimmed);
    if (
      (parsed.protocol === "https:" || parsed.protocol === "http:") &&
      parsed.username === "" &&
      parsed.password === ""
    ) {
      return parsed.href;
    }
    return null;
  } catch {
    return null;
  }
}

interface CodeBlockProps {
  language?: string;
  code: string;
}

function FencedCodeBlock({ language, code }: CodeBlockProps) {
  const [copyState, setCopyState] = useState<"idle" | "copied" | "failed">(
    "idle",
  );
  const timerRef = useRef<number | null>(null);

  useEffect(() => {
    return () => {
      if (timerRef.current !== null) {
        window.clearTimeout(timerRef.current);
        timerRef.current = null;
      }
    };
  }, []);

  async function handleCopy() {
    if (timerRef.current !== null) {
      window.clearTimeout(timerRef.current);
      timerRef.current = null;
    }
    try {
      await navigator.clipboard.writeText(code);
      setCopyState("copied");
      timerRef.current = window.setTimeout(() => {
        timerRef.current = null;
        setCopyState("idle");
      }, 1800);
    } catch {
      setCopyState("failed");
      timerRef.current = window.setTimeout(() => {
        timerRef.current = null;
        setCopyState("idle");
      }, 2200);
    }
  }

  return (
    <div className="md-code-block">
      <div className="md-code-head">
        <span className="md-code-lang">{language || "text"}</span>
        <button
          type="button"
          className="md-code-copy-btn"
          onClick={() => void handleCopy()}
        >
          {copyState === "copied"
            ? "Copied"
            : copyState === "failed"
              ? "Copy failed"
              : "Copy"}
        </button>
      </div>
      <pre className="md-code-pre">
        <code>{code}</code>
      </pre>
    </div>
  );
}

/**
 * Parses inline markdown tokens (inline code, links, bold, italic) into React nodes
 * without ever using HTML injection.
 * Uses bounded character classes (no nested `[` or `(` in link tokens) and a strict
 * recursion depth cap to prevent quadratic backtracking or stack overflows.
 */
function renderInline(
  text: string,
  keyPrefix: string,
  depth = 0,
): ReactNode[] {
  if (depth >= MAX_INLINE_RECURSION_DEPTH) {
    return [text];
  }
  const nodes: ReactNode[] = [];
  const pattern =
    /(`[^`\n]+`)|(\[([^\]\[\n]+)\]\(((?:[^()\n]|\([^()\n]*\))+)\))|(\*\*([^*\n]+)\*\*|(?<![A-Za-z0-9_])__([^_\n]+)__(?![A-Za-z0-9_]))|(\*([^*\n]+)\*|(?<![A-Za-z0-9_])_([^_\n]+)_(?![A-Za-z0-9_]))/g;
  let lastIndex = 0;
  let match: RegExpExecArray | null;
  let tokenIndex = 0;

  while ((match = pattern.exec(text)) !== null) {
    if (match.index > lastIndex) {
      nodes.push(text.slice(lastIndex, match.index));
    }
    const key = `${keyPrefix}-i-${tokenIndex++}`;
    if (match[1]) {
      // Inline code
      nodes.push(
        <code key={key} className="md-inline-code">
          {match[1].slice(1, -1)}
        </code>,
      );
    } else if (match[2]) {
      // Markdown link [label](href)
      const label = match[3] ?? "";
      const rawHref = match[4] ?? "";
      const safeHref = sanitizeMarkdownUrl(rawHref);
      if (safeHref) {
        nodes.push(
          <a
            key={key}
            href={safeHref}
            target="_blank"
            rel="noopener noreferrer"
            className="md-link"
          >
            {label}
          </a>,
        );
      } else {
        // Unsafe or non-http(s) URL: render plain label text only (no <a> element).
        nodes.push(
          <span key={key} className="md-blocked-link">
            {label}
          </span>,
        );
      }
    } else if (match[5]) {
      // Bold
      const content = match[6] ?? match[7] ?? "";
      nodes.push(
        <strong key={key}>{renderInline(content, key, depth + 1)}</strong>,
      );
    } else if (match[8]) {
      // Italic
      const content = match[9] ?? match[10] ?? "";
      nodes.push(<em key={key}>{renderInline(content, key, depth + 1)}</em>);
    }
    lastIndex = pattern.lastIndex;
  }

  if (lastIndex < text.length) {
    nodes.push(text.slice(lastIndex));
  }
  return nodes;
}

type BlockNode =
  | { type: "code"; language: string; code: string }
  | { type: "heading"; level: number; text: string }
  | { type: "hr" }
  | { type: "blockquote"; lines: string[] }
  | { type: "ul"; items: string[] }
  | { type: "ol"; items: string[] }
  | { type: "paragraph"; lines: string[] };

// Shared block-start matchers so branch detection and paragraph stop-guards stay 100% identical.
function matchFenceOpen(
  line: string,
): { tickLen: number; language: string } | null {
  const m = /^(`{3,})\s*([^`\n]*)$/.exec(line.trim());
  if (!m) return null;
  const ticks = m[1]!;
  const info = (m[2] ?? "").trim();
  const language = info.split(/\s+/)[0] ?? "";
  return { tickLen: ticks.length, language };
}

function isFenceClose(line: string, minTicks: number): boolean {
  const m = /^(`{3,})\s*$/.exec(line.trim());
  return Boolean(m && m[1]!.length >= minTicks);
}

function matchHeading(line: string): { level: number; text: string } | null {
  const m = /^(#{1,6})\s+(.+)$/.exec(line);
  if (!m) return null;
  const text = m[2]!.trim();
  if (!text) return null;
  return { level: m[1]!.length, text };
}

function isHorizontalRuleLine(line: string): boolean {
  return /^\s*([-*_])(?:\s*\1){2,}\s*$/.test(line);
}

function isBlockquoteLine(line: string): boolean {
  return /^>\s?/.test(line);
}

function isUnorderedListLine(line: string): boolean {
  return /^\s*[-*]\s+/.test(line);
}

function isOrderedListLine(line: string): boolean {
  return /^\s*\d+\.\s+/.test(line);
}

function isSpecialBlockStart(line: string): boolean {
  return (
    line.trim() === "" ||
    matchFenceOpen(line) !== null ||
    matchHeading(line) !== null ||
    isHorizontalRuleLine(line) ||
    isBlockquoteLine(line) ||
    isUnorderedListLine(line) ||
    isOrderedListLine(line)
  );
}

function parseMarkdownBlocks(content: string): BlockNode[] {
  const normalized = content.replace(/\r\n/g, "\n").replace(/\r/g, "\n");
  const lines = normalized.split("\n");
  const blocks: BlockNode[] = [];
  let i = 0;

  while (i < lines.length) {
    const line = lines[i] ?? "";

    // Blank line separator
    if (line.trim() === "") {
      i += 1;
      continue;
    }

    // Fenced code block (3+ backticks, optional info string with language token)
    const fence = matchFenceOpen(line);
    if (fence) {
      const codeLines: string[] = [];
      i += 1;
      while (i < lines.length && !isFenceClose(lines[i] ?? "", fence.tickLen)) {
        codeLines.push(lines[i] ?? "");
        i += 1;
      }
      if (i < lines.length) {
        i += 1; // consume closing fence
      }
      blocks.push({
        type: "code",
        language: fence.language,
        code: codeLines.join("\n"),
      });
      continue;
    }

    // ATX Heading (# .. ###### with non-empty text)
    const heading = matchHeading(line);
    if (heading) {
      blocks.push({
        type: "heading",
        level: heading.level,
        text: heading.text,
      });
      i += 1;
      continue;
    }

    // Horizontal rule (---, ***, ___)
    if (isHorizontalRuleLine(line)) {
      blocks.push({ type: "hr" });
      i += 1;
      continue;
    }

    // Blockquote (> ...)
    if (isBlockquoteLine(line)) {
      const quoteLines: string[] = [];
      while (i < lines.length && isBlockquoteLine(lines[i] ?? "")) {
        quoteLines.push((lines[i] ?? "").replace(/^>\s?/, ""));
        i += 1;
      }
      blocks.push({ type: "blockquote", lines: quoteLines });
      continue;
    }

    // Unordered list (- or * item)
    if (isUnorderedListLine(line)) {
      const items: string[] = [];
      while (i < lines.length && isUnorderedListLine(lines[i] ?? "")) {
        items.push((lines[i] ?? "").replace(/^\s*[-*]\s+/, ""));
        i += 1;
      }
      blocks.push({ type: "ul", items });
      continue;
    }

    // Ordered list (1. item)
    if (isOrderedListLine(line)) {
      const items: string[] = [];
      while (i < lines.length && isOrderedListLine(lines[i] ?? "")) {
        items.push((lines[i] ?? "").replace(/^\s*\d+\.\s+/, ""));
        i += 1;
      }
      blocks.push({ type: "ol", items });
      continue;
    }

    // Paragraph (accumulate consecutive non-special lines)
    const paraLines: string[] = [];
    while (i < lines.length && !isSpecialBlockStart(lines[i] ?? "")) {
      paraLines.push(lines[i] ?? "");
      i += 1;
    }
    // Unconditional progress invariant: never stall on any line.
    if (paraLines.length === 0) {
      paraLines.push(line);
      i += 1;
    }
    blocks.push({ type: "paragraph", lines: paraLines });
  }

  return blocks;
}

export interface SafeMarkdownProps {
  content: string;
  className?: string;
}

/**
 * XSS-safe Markdown renderer that produces pure React elements and validates
 * all link targets strictly to `http://` and `https://`.
 */
export const SafeMarkdown = memo(function SafeMarkdown({
  content,
  className,
}: SafeMarkdownProps) {
  const blocks = parseMarkdownBlocks(content);
  if (blocks.length === 0) {
    return null;
  }

  return (
    <div className={className ? `md-root ${className}` : "md-root"}>
      {blocks.map((block, idx) => {
        const key = `b-${idx}`;
        switch (block.type) {
          case "code":
            return (
              <FencedCodeBlock
                key={key}
                language={block.language}
                code={block.code}
              />
            );
          case "heading": {
            const children = renderInline(block.text, key);
            if (block.level === 1) {
              return (
                <h1 key={key} className="md-h1">
                  {children}
                </h1>
              );
            }
            if (block.level === 2) {
              return (
                <h2 key={key} className="md-h2">
                  {children}
                </h2>
              );
            }
            if (block.level === 3) {
              return (
                <h3 key={key} className="md-h3">
                  {children}
                </h3>
              );
            }
            return (
              <h4 key={key} className="md-h4">
                {children}
              </h4>
            );
          }
          case "hr":
            return <hr key={key} className="md-hr" />;
          case "blockquote":
            return (
              <blockquote key={key} className="md-blockquote">
                {block.lines.map((line, lIdx) => (
                  <Fragment key={`${key}-q-${lIdx}`}>
                    {lIdx > 0 ? <br /> : null}
                    {renderInline(line, `${key}-q-${lIdx}`)}
                  </Fragment>
                ))}
              </blockquote>
            );
          case "ul":
            return (
              <ul key={key} className="md-list">
                {block.items.map((item, iIdx) => (
                  <li key={`${key}-li-${iIdx}`}>
                    {renderInline(item, `${key}-li-${iIdx}`)}
                  </li>
                ))}
              </ul>
            );
          case "ol":
            return (
              <ol key={key} className="md-list md-list-ordered">
                {block.items.map((item, iIdx) => (
                  <li key={`${key}-oli-${iIdx}`}>
                    {renderInline(item, `${key}-oli-${iIdx}`)}
                  </li>
                ))}
              </ol>
            );
          case "paragraph":
            return (
              <p key={key} className="md-p">
                {block.lines.map((line, lIdx) => (
                  <Fragment key={`${key}-p-${lIdx}`}>
                    {lIdx > 0 ? <br /> : null}
                    {renderInline(line, `${key}-p-${lIdx}`)}
                  </Fragment>
                ))}
              </p>
            );
        }
      })}
    </div>
  );
});
