import { Fragment, useState, type ReactNode } from "react";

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
  const [copied, setCopied] = useState(false);

  async function handleCopy() {
    try {
      await navigator.clipboard.writeText(code);
      setCopied(true);
      window.setTimeout(() => setCopied(false), 1800);
    } catch {
      setCopied(false);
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
          {copied ? "Copied" : "Copy"}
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
 * without ever using HTML injection or `dangerouslySetInnerHTML`.
 */
function renderInline(text: string, keyPrefix: string): ReactNode[] {
  const nodes: ReactNode[] = [];
  // Token order: inline code, markdown link, bold (** or __), italic (* or _).
  const pattern =
    /(`[^`\n]+`)|(\[([^\]\n]+)\]\(([^)\n]+)\))|(\*\*([^*\n]+)\*\*|__([^_\n]+)__)|(\*([^*\n]+)\*|_([^_\n]+)_)/g;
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
      nodes.push(<strong key={key}>{renderInline(content, key)}</strong>);
    } else if (match[8]) {
      // Italic
      const content = match[9] ?? match[10] ?? "";
      nodes.push(<em key={key}>{renderInline(content, key)}</em>);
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
  | { type: "blockquote"; lines: string[] }
  | { type: "ul"; items: string[] }
  | { type: "ol"; items: string[] }
  | { type: "paragraph"; lines: string[] };

function parseMarkdownBlocks(content: string): BlockNode[] {
  const normalized = content.replace(/\r\n/g, "\n");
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

    // Fenced code block ```lang
    const fenceMatch = /^```([A-Za-z0-9_+-]*)\s*$/.exec(line.trim());
    if (fenceMatch) {
      const language = fenceMatch[1] ?? "";
      const codeLines: string[] = [];
      i += 1;
      while (i < lines.length && !/^```\s*$/.test((lines[i] ?? "").trim())) {
        codeLines.push(lines[i] ?? "");
        i += 1;
      }
      if (i < lines.length) {
        i += 1; // consume closing ```
      }
      blocks.push({
        type: "code",
        language,
        code: codeLines.join("\n"),
      });
      continue;
    }

    // ATX Heading (# .. ######)
    const headingMatch = /^(#{1,6})\s+(.+)$/.exec(line);
    if (headingMatch) {
      blocks.push({
        type: "heading",
        level: headingMatch[1]!.length,
        text: headingMatch[2]!.trim(),
      });
      i += 1;
      continue;
    }

    // Blockquote (> ...)
    if (/^>\s?/.test(line)) {
      const quoteLines: string[] = [];
      while (i < lines.length && /^>\s?/.test(lines[i] ?? "")) {
        quoteLines.push((lines[i] ?? "").replace(/^>\s?/, ""));
        i += 1;
      }
      blocks.push({ type: "blockquote", lines: quoteLines });
      continue;
    }

    // Unordered list (- or * item)
    if (/^\s*[-*]\s+/.test(line)) {
      const items: string[] = [];
      while (i < lines.length && /^\s*[-*]\s+/.test(lines[i] ?? "")) {
        items.push((lines[i] ?? "").replace(/^\s*[-*]\s+/, ""));
        i += 1;
      }
      blocks.push({ type: "ul", items });
      continue;
    }

    // Ordered list (1. item)
    if (/^\s*\d+\.\s+/.test(line)) {
      const items: string[] = [];
      while (i < lines.length && /^\s*\d+\.\s+/.test(lines[i] ?? "")) {
        items.push((lines[i] ?? "").replace(/^\s*\d+\.\s+/, ""));
        i += 1;
      }
      blocks.push({ type: "ol", items });
      continue;
    }

    // Paragraph (accumulate consecutive non-special lines)
    const paraLines: string[] = [];
    while (
      i < lines.length &&
      (lines[i] ?? "").trim() !== "" &&
      !/^```/.test((lines[i] ?? "").trim()) &&
      !/^#{1,6}\s+/.test(lines[i] ?? "") &&
      !/^>\s?/.test(lines[i] ?? "") &&
      !/^\s*[-*]\s+/.test(lines[i] ?? "") &&
      !/^\s*\d+\.\s+/.test(lines[i] ?? "")
    ) {
      paraLines.push(lines[i] ?? "");
      i += 1;
    }
    if (paraLines.length > 0) {
      blocks.push({ type: "paragraph", lines: paraLines });
    }
  }

  return blocks;
}

export interface SafeMarkdownProps {
  content: string;
  className?: string;
}

/**
 * XSS-safe Markdown renderer that produces pure React elements (zero `dangerouslySetInnerHTML`)
 * and validates all link targets strictly to `http://` and `https://`.
 */
export function SafeMarkdown({ content, className }: SafeMarkdownProps) {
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
}
