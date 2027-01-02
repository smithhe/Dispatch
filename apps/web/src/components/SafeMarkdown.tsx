import {
  Children,
  createContext,
  isValidElement,
  memo,
  useContext,
  useEffect,
  useRef,
  useState,
  type ReactNode,
} from "react";
import ReactMarkdown, { type Components } from "react-markdown";
import remarkGfm from "remark-gfm";
import {
  isHtmlPreviewLanguage,
  MarkdownStreamingContext,
  SandboxedHtmlPreview,
} from "./SandboxedHtmlPreview";

const REMARK_PLUGINS = [remarkGfm];

/** True inside a link, which must not contain another one. */
const InsideLinkContext = createContext(false);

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

/**
 * Stands in for an image, which is never loaded: agents write this markdown, and requesting
 * an address of their choosing would send whatever it contains to its host unasked.
 */
function ImageLink({ src, alt }: { src: string; alt?: string }) {
  const isInsideLink = useContext(InsideLinkContext);
  const label = alt?.trim() || "Image";
  // A click follows the link around the image, so naming the image's host would mislead.
  return isInsideLink ? (
    <span className="md-image-link">{label}</span>
  ) : (
    <a
      href={src}
      target="_blank"
      rel="noopener noreferrer"
      className="md-link md-image-link"
      title="Images are not loaded automatically. Opens in a new tab."
    >
      {label} <span className="md-image-host">({new URL(src).host})</span>
    </a>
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

/**
 * Reference-stable ReactMarkdown component map so code blocks and sandboxed HTML
 * previews never unmount/remount across streaming transitions.
 */
const MARKDOWN_COMPONENTS: Components = {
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
  // `start` keeps the author's numbering when a list resumes after other content.
  ol: ({ children, start }) => (
    <ol className="md-list md-list-ordered" start={start}>
      {children}
    </ol>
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
        <InsideLinkContext.Provider value={true}>
          {children}
        </InsideLinkContext.Provider>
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
    return <ImageLink src={safeSrc} alt={alt} />;
  },
  code: ({ children }) => <code className="md-inline-code">{children}</code>,
  pre: ({ children }) => {
    const childArray = Children.toArray(children);
    const firstChild = childArray[0];
    if (
      childArray.length === 1 &&
      isValidElement<{ className?: string; children?: ReactNode }>(firstChild)
    ) {
      const classList = firstChild.props.className ?? "";
      const langMatch = /language-([^\s]+)/.exec(classList);
      const language = langMatch ? langMatch[1]! : "";
      const rawCode = extractTextFromChildren(firstChild.props.children);
      const code = rawCode.endsWith("\n") ? rawCode.slice(0, -1) : rawCode;
      if (isHtmlPreviewLanguage(language)) {
        return <SandboxedHtmlPreview code={code} language={language} />;
      }
      return <FencedCodeBlock language={language} code={code} />;
    }
    return <pre className="md-code-pre">{children}</pre>;
  },
};

function transformMarkdownUrl(url: string): string {
  return sanitizeMarkdownUrl(url) ?? "";
}

export interface SafeMarkdownProps {
  content: string;
  className?: string;
  /** True while the owning assistant turn is actively streaming partial output. */
  isStreaming?: boolean;
}

/**
 * XSS-safe GitHub Flavored Markdown renderer built on `react-markdown` + `remark-gfm`
 * (pure React elements, no raw HTML parsing, no `rehype-raw`).
 * Strictly validates all URLs to `http://` / `https://` without credentials, links to
 * images instead of loading them, and renders HTML/SVG visual blocks in an opaque-origin
 * sandboxed iframe.
 */
export const SafeMarkdown = memo(function SafeMarkdown({
  content,
  className,
  isStreaming = false,
}: SafeMarkdownProps) {
  if (!content.trim()) {
    return null;
  }

  return (
    <MarkdownStreamingContext.Provider value={isStreaming}>
      <div className={className ? `md-root ${className}` : "md-root"}>
        <ReactMarkdown
          remarkPlugins={REMARK_PLUGINS}
          urlTransform={transformMarkdownUrl}
          components={MARKDOWN_COMPONENTS}
        >
          {content}
        </ReactMarkdown>
      </div>
    </MarkdownStreamingContext.Provider>
  );
});
