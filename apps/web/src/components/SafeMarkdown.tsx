import {
  Children,
  isValidElement,
  memo,
  useEffect,
  useMemo,
  useRef,
  useState,
  type ReactNode,
} from "react";
import ReactMarkdown, { type Components } from "react-markdown";
import remarkGfm from "remark-gfm";
import {
  isHtmlPreviewLanguage,
  SandboxedHtmlPreview,
} from "./SandboxedHtmlPreview";

const REMARK_PLUGINS = [remarkGfm];

/**
 * Strictly validates that a link or image destination uses `https:` or `http:`
 * without embedded credentials. Blocks `javascript:`, `data:`, `vbscript:`, `file:`, etc.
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

function extractTextFromChildren(children: ReactNode): string {
  if (typeof children === "string") return children;
  if (typeof children === "number") return String(children);
  if (Array.isArray(children)) {
    return children.map(extractTextFromChildren).join("");
  }
  if (isValidElement<{ children?: ReactNode }>(children)) {
    return extractTextFromChildren(children.props.children);
  }
  return "";
}

export interface SafeMarkdownProps {
  content: string;
  className?: string;
  /** True while the owning assistant turn is actively streaming partial output. */
  isStreaming?: boolean;
}

/**
 * XSS-safe GitHub Flavored Markdown renderer built on `react-markdown` + `remark-gfm`
 * (pure React elements, zero `dangerouslySetInnerHTML`, no `rehype-raw`).
 * Strictly validates all URLs to `http://` / `https://` without credentials and
 * renders HTML/SVG visual blocks in an opaque-origin sandboxed iframe.
 */
export const SafeMarkdown = memo(function SafeMarkdown({
  content,
  className,
  isStreaming = false,
}: SafeMarkdownProps) {
  const components = useMemo<Components>(
    () => ({
      h1: ({ children }) => <h1 className="md-h1">{children}</h1>,
      h2: ({ children }) => <h2 className="md-h2">{children}</h2>,
      h3: ({ children }) => <h3 className="md-h3">{children}</h3>,
      h4: ({ children }) => <h4 className="md-h4">{children}</h4>,
      h5: ({ children }) => <h4 className="md-h4">{children}</h4>,
      h6: ({ children }) => <h4 className="md-h4">{children}</h4>,
      p: ({ children }) => <p className="md-p">{children}</p>,
      hr: () => <hr className="md-hr" />,
      blockquote: ({ children }) => (
        <blockquote className="md-blockquote">{children}</blockquote>
      ),
      ul: ({ children, className: ulClass }) => (
        <ul
          className={
            ulClass?.includes("contains-task-list")
              ? "md-list md-task-list"
              : "md-list"
          }
        >
          {children}
        </ul>
      ),
      ol: ({ children }) => (
        <ol className="md-list md-list-ordered">{children}</ol>
      ),
      li: ({ children, className: liClass }) => (
        <li
          className={
            liClass?.includes("task-list-item") ? "md-task-item" : undefined
          }
        >
          {children}
        </li>
      ),
      input: ({ type, checked }) => {
        if (type === "checkbox") {
          return (
            <input
              type="checkbox"
              className="md-task-checkbox"
              checked={Boolean(checked)}
              disabled
              readOnly
            />
          );
        }
        return null;
      },
      table: ({ children }) => (
        <div className="md-table-wrap">
          <table className="md-table">{children}</table>
        </div>
      ),
      a: ({ href, children }) => {
        const safeHref = href ? sanitizeMarkdownUrl(href) : null;
        if (!safeHref) {
          return <span className="md-blocked-link">{children}</span>;
        }
        return (
          <a
            href={safeHref}
            target="_blank"
            rel="noopener noreferrer"
            className="md-link"
          >
            {children}
          </a>
        );
      },
      img: ({ src, alt }) => {
        const safeSrc = src ? sanitizeMarkdownUrl(src) : null;
        if (!safeSrc) {
          return (
            <span className="md-blocked-link">{alt || "[blocked image]"}</span>
          );
        }
        return (
          <img
            src={safeSrc}
            alt={alt ?? ""}
            loading="lazy"
            referrerPolicy="no-referrer"
            className="md-image"
          />
        );
      },
      code: ({ children }) => (
        <code className="md-inline-code">{children}</code>
      ),
      pre: ({ children }) => {
        const childArray = Children.toArray(children);
        const firstChild = childArray[0];
        if (
          childArray.length === 1 &&
          isValidElement<{ className?: string; children?: ReactNode }>(
            firstChild,
          )
        ) {
          const classList = firstChild.props.className ?? "";
          const langMatch = /language-([^\s]+)/.exec(classList);
          const language = langMatch ? langMatch[1]! : "";
          const rawCode = extractTextFromChildren(firstChild.props.children);
          const code = rawCode.endsWith("\n") ? rawCode.slice(0, -1) : rawCode;
          if (isHtmlPreviewLanguage(language)) {
            return (
              <SandboxedHtmlPreview
                code={code}
                language={language}
                isStreaming={isStreaming}
              />
            );
          }
          return <FencedCodeBlock language={language} code={code} />;
        }
        return <pre className="md-code-pre">{children}</pre>;
      },
    }),
    [isStreaming],
  );

  if (!content.trim()) {
    return null;
  }

  return (
    <div className={className ? `md-root ${className}` : "md-root"}>
      <ReactMarkdown
        remarkPlugins={REMARK_PLUGINS}
        urlTransform={(url) => sanitizeMarkdownUrl(url) ?? ""}
        components={components}
      >
        {content}
      </ReactMarkdown>
    </div>
  );
});
