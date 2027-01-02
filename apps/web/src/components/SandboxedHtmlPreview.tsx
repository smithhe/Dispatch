import {
  createContext,
  useContext,
  useEffect,
  useId,
  useMemo,
  useRef,
  useState,
} from "react";

const MIN_FRAME_HEIGHT_PX = 80;
const MAX_FRAME_HEIGHT_PX = 1400;
const DEFAULT_FRAME_HEIGHT_PX = 240;

/** Lets a preview draw and run its own code, and fetch nothing. */
const SANDBOX_CSP = [
  "default-src 'none'",
  "script-src 'unsafe-inline'",
  "style-src 'unsafe-inline'",
  "img-src data: blob:",
  "font-src data:",
  "base-uri 'none'",
  "form-action 'none'",
].join("; ");

const HTML_PREVIEW_LANGUAGES = new Set([
  "html",
  "html-preview",
  "html-visual",
  "svg",
]);

/**
 * Lightweight streaming context so `SafeMarkdown` keeps its `ReactMarkdown`
 * `components` prop reference-stable across streaming transitions.
 */
export const MarkdownStreamingContext = createContext<boolean>(false);

export function isHtmlPreviewLanguage(language: string): boolean {
  return HTML_PREVIEW_LANGUAGES.has(language.trim().toLowerCase());
}

export function shouldDefaultToHtmlPreview(
  language: string,
  code: string,
  isStreaming?: boolean,
): boolean {
  if (isStreaming) {
    return false;
  }
  const normalized = language.trim().toLowerCase();
  if (
    normalized === "html-preview" ||
    normalized === "html-visual" ||
    normalized === "svg"
  ) {
    return true;
  }
  if (normalized === "html") {
    return /<!doctype\s+html|<html[\s>]|<style[\s>]|<svg[\s>]/i.test(code);
  }
  return false;
}

function readThemeVar(
  computed: CSSStyleDeclaration | null,
  name: string,
  fallback: string,
): string {
  const val = computed?.getPropertyValue(name)?.trim();
  return val || fallback;
}

function collectActiveThemeVars(): Record<string, string> {
  const isLight =
    typeof document !== "undefined" &&
    document.documentElement.getAttribute("data-theme") === "light";
  const computed =
    typeof window !== "undefined" && typeof document !== "undefined"
      ? window.getComputedStyle(document.documentElement)
      : null;

  const bg = readThemeVar(
    computed,
    "--bg-surface",
    isLight ? "#eff2f6" : "#1f1e1c",
  );
  const fg = readThemeVar(
    computed,
    "--text-primary",
    isLight ? "#111827" : "#f5f4f0",
  );
  const muted = readThemeVar(
    computed,
    "--bg-elevated",
    isLight ? "#ffffff" : "#282724",
  );
  const mutedFg = readThemeVar(
    computed,
    "--text-muted",
    isLight ? "#4b5563" : "#b0ada5",
  );
  const card = readThemeVar(
    computed,
    "--bg-elevated",
    isLight ? "#ffffff" : "#282724",
  );
  const secondary = readThemeVar(
    computed,
    "--bg-badge",
    isLight ? "#e6eaf0" : "#302e2a",
  );
  const border = readThemeVar(
    computed,
    "--border-subtle",
    isLight ? "#d5dae3" : "#36342f",
  );
  const primary = readThemeVar(
    computed,
    "--accent-primary",
    isLight ? "#4f46e5" : "#7ca7dc",
  );
  const primaryFg = readThemeVar(
    computed,
    "--accent-primary-ink",
    isLight ? "#ffffff" : "#111110",
  );
  const accent = readThemeVar(
    computed,
    "--accent-primary-surface",
    isLight ? "rgba(79, 70, 229, 0.09)" : "rgba(124, 167, 220, 0.14)",
  );
  const accentFg = readThemeVar(
    computed,
    "--accent-primary-text",
    isLight ? "#3730a3" : "#dcebff",
  );
  const destructive = readThemeVar(
    computed,
    "--status-stopped",
    isLight ? "#be123c" : "#f43f5e",
  );
  const warning = readThemeVar(
    computed,
    "--status-blocked",
    isLight ? "#b45309" : "#eab308",
  );
  const success = readThemeVar(
    computed,
    "--status-done",
    isLight ? "#15803d" : "#22c55e",
  );
  const info = readThemeVar(
    computed,
    "--status-running",
    isLight ? "#0284c7" : "#38bdf8",
  );
  const codeBg = readThemeVar(
    computed,
    "--bg-inset",
    isLight ? "#ffffff" : "#131211",
  );
  const radius = readThemeVar(computed, "--radius-md", "10px");
  const fontSans = readThemeVar(
    computed,
    "--font-sans",
    'ui-sans-serif, system-ui, -apple-system, "Segoe UI", Roboto, Arial, sans-serif',
  );
  const fontMono = readThemeVar(
    computed,
    "--font-mono",
    "ui-monospace, SFMono-Regular, Menlo, Consolas, monospace",
  );

  return {
    "--background": bg,
    "--foreground": fg,
    "--muted": muted,
    "--muted-foreground": mutedFg,
    "--card": card,
    "--card-foreground": fg,
    "--secondary": secondary,
    "--secondary-foreground": fg,
    "--border": border,
    "--ring": primary,
    "--primary": primary,
    "--primary-foreground": primaryFg,
    "--accent": accent,
    "--accent-foreground": accentFg,
    "--destructive": destructive,
    "--warning": warning,
    "--success": success,
    "--info": info,
    "--code-background": codeBg,
    "--chart-1": primary,
    "--chart-2": success,
    "--chart-3": warning,
    "--chart-4": isLight ? "#7e22ce" : "#c084fc",
    "--chart-5": info,
    "--chart-6": destructive,
    "--radius": radius,
    "--font-sans": fontSans,
    "--font-mono": fontMono,
  };
}

/**
 * The elements that could steer a preview from anywhere in it: `<base>` and `<meta http-equiv>`
 * (`refresh`, CSP, ...), `<link>`, whose `dns-prefetch` the CSP does not stop, `<iframe>`, whose
 * `srcdoc` the CSP lets through as a document without the DNS prefetch opt-out, and `<noscript>`.
 * Scripts are off while this parses and on in the preview, which would read the same
 * `<noscript>` as text, up to the first `</noscript>` even inside an attribute, and the rest as
 * markup nobody has looked at.
 *
 * Security boundary: this covers markup, not what scripts do. Stripping these and parsing the
 * result again blocks declarative `<link>`, `<iframe>`, `<meta http-equiv>`, `<base>`, and
 * `<noscript>` in what an agent wrote, also when they only appear because HTML parses
 * differently the second time (mXSS). But interactive visuals need their inline scripts, so the
 * frame keeps `sandbox="allow-scripts"` and the CSP `script-src 'unsafe-inline'`, and no static
 * stripping can stop such a script from appending `<link rel="dns-prefetch">` or
 * `<iframe srcdoc>` once it runs. Blocking scripted DNS prefetching would take disabling inline
 * scripts by default, or running them only after the user explicitly opts in.
 */
const UNTRUSTED_ELEMENTS = "meta[http-equiv], base, link, noscript, iframe";

/** How often a preview may be parsed anew before it is shown as text. */
const MAX_PARSES = 3;

/** Finds elements in a document and in its templates. */
function findElements(root: ParentNode, selector: string): Element[] {
  return [
    ...root.querySelectorAll(selector),
    // The content of a template is a document of its own, which selectors do not reach. One in
    // SVG or MathML is an ordinary element, without `content`, whose children they do reach.
    ...Array.from(root.querySelectorAll("template")).flatMap((template) =>
      template instanceof HTMLTemplateElement
        ? findElements(template.content, selector)
        : [],
    ),
  ];
}

/**
 * Builds an isolated HTML document for `<iframe sandbox="allow-scripts" srcDoc={...}>`
 * using an inert `DOMParser` (avoiding regex injection bypasses and `$` replacement
 * interpolation bugs). Strips the `UNTRUSTED_ELEMENTS`, prepends strict CSP, the DNS prefetch
 * opt-out, and active Dispatch theme variables as the first children of `<head>`, and appends
 * a height-reporting `ResizeObserver` script to `<body>`.
 *
 * Markup can be written so that it parses differently once it has been parsed and serialized,
 * which turns what was text into elements. So this returns only what it has parsed again
 * without finding anything to strip. MathML makes that possible, by switching between its own
 * rules and those of HTML, so it goes as soon as anything does turn up.
 *
 * A document's own CSP cannot stop its scripts from navigating it (`location = ...`), which
 * would carry data out in the URL. `frame-src 'none'` in `index.html` does: it governs every
 * navigation of the frames in the page, and leaves `srcdoc` alone.
 */
export function buildSandboxedHtmlSrcDoc(
  code: string,
  frameId: string,
  themeVars: Record<string, string>,
): string {
  const safeFrameId = frameId.replace(/[^A-Za-z0-9_-]/g, "");
  const cssVarLines = Object.entries(themeVars)
    .map(([k, v]) => `  ${k}: ${v.replace(/<\/style/gi, "")};`)
    .join("\n");

  const themeCss = `:root {
${cssVarLines}
}
*, *::before, *::after { box-sizing: border-box; }
html {
  margin: 0;
  padding: 0;
  background: var(--background);
}
body {
  margin: 0;
  padding: 12px;
  background: var(--background);
  color: var(--foreground);
  font-family: var(--font-sans);
  font-size: 13.5px;
  line-height: 1.5;
}
svg { max-width: 100%; height: auto; }`;

  const resizeJs = `(function() {
  var frameId = ${JSON.stringify(safeFrameId)};
  var lastHeight = 0;
  function measure() {
    var body = document.body;
    if (!body) return;
    var rectH = body.getBoundingClientRect ? Math.ceil(body.getBoundingClientRect().height) : 0;
    var h = Math.max(body.scrollHeight || 0, body.offsetHeight || 0, rectH);
    if (h > 0 && Math.abs(h - lastHeight) >= 2) {
      lastHeight = h;
      try {
        window.parent.postMessage({ type: "dispatch-sandbox-height", frameId: frameId, height: h }, "*");
      } catch (_) {}
    }
  }
  if (typeof ResizeObserver === "function" && document.body) {
    try {
      var ro = new ResizeObserver(measure);
      ro.observe(document.body);
    } catch (_) {}
  }
  window.addEventListener("load", measure);
  window.addEventListener("resize", measure);
  measure();
  setTimeout(measure, 60);
  setTimeout(measure, 250);
})();`;

  const trimmed = code.trim();

  if (typeof DOMParser === "function") {
    const parse = (html: string) =>
      new DOMParser().parseFromString(html, "text/html");

    /** Adds what every preview has to a document, and serializes it. */
    const assemble = (doc: Document): string => {
      const charsetMeta = doc.createElement("meta");
      charsetMeta.setAttribute("charset", "utf-8");

      const cspMeta = doc.createElement("meta");
      cspMeta.setAttribute("http-equiv", "Content-Security-Policy");
      cspMeta.setAttribute("content", SANDBOX_CSP);

      // Links in the text would otherwise have their host names looked up ahead of a click.
      const dnsPrefetchMeta = doc.createElement("meta");
      dnsPrefetchMeta.setAttribute("http-equiv", "x-dns-prefetch-control");
      dnsPrefetchMeta.setAttribute("content", "off");

      const styleEl = doc.createElement("style");
      styleEl.setAttribute("data-dispatch-theme", "true");
      styleEl.textContent = themeCss;

      // Strictly in this order, before anything the preview brings along.
      doc.head.prepend(charsetMeta, cspMeta, dnsPrefetchMeta, styleEl);

      const scriptEl = doc.createElement("script");
      scriptEl.setAttribute("data-dispatch-resize", "true");
      scriptEl.textContent = resizeJs;
      doc.body.appendChild(scriptEl);

      return `<!DOCTYPE html>\n${doc.documentElement.outerHTML}`;
    };

    /** Whether the preview will find no untrusted elements but the two `<meta>` added here. */
    const isClean = (srcDoc: string): boolean => {
      const doc = parse(srcDoc);
      const added = Array.from(doc.head.children).slice(1, 3);
      return findElements(doc, UNTRUSTED_ELEMENTS).every((el) =>
        added.includes(el),
      );
    };

    let html = trimmed;
    for (let parses = 1; parses <= MAX_PARSES; parses += 1) {
      const doc = parse(html);
      const selector =
        parses === 1 ? UNTRUSTED_ELEMENTS : `${UNTRUSTED_ELEMENTS}, math`;
      for (const el of findElements(doc, selector)) el.remove();
      html = doc.documentElement.outerHTML;
      const srcDoc = assemble(doc);
      if (isClean(srcDoc)) return srcDoc;
    }

    const asText = parse("<pre></pre>");
    asText.querySelector("pre")!.textContent = trimmed;
    return assemble(asText);
  }

  return `<!DOCTYPE html>
<html>
<head>
<meta charset="utf-8" />
<meta http-equiv="Content-Security-Policy" content="${SANDBOX_CSP}" />
<meta http-equiv="x-dns-prefetch-control" content="off" />
<style data-dispatch-theme="true">${themeCss}</style>
</head>
<body>
${trimmed}
<script data-dispatch-resize="true">${resizeJs}</script>
</body>
</html>`;
}

export interface SandboxedHtmlPreviewProps {
  code: string;
  language: string;
  isStreaming?: boolean;
}

export function SandboxedHtmlPreview({
  code,
  language,
  isStreaming: isStreamingProp,
}: SandboxedHtmlPreviewProps) {
  const contextStreaming = useContext(MarkdownStreamingContext);
  const isStreaming = isStreamingProp ?? contextStreaming;

  const reactId = useId();
  const frameId = useMemo(
    () => `sbx_${reactId.replace(/[^A-Za-z0-9_-]/g, "")}`,
    [reactId],
  );
  const containerRef = useRef<HTMLDivElement | null>(null);
  const iframeRef = useRef<HTMLIFrameElement | null>(null);
  const userToggledRef = useRef(false);

  const [mode, setMode] = useState<"preview" | "code">(() =>
    shouldDefaultToHtmlPreview(language, code, isStreaming)
      ? "preview"
      : "code",
  );
  // Lazy-mount off-screen iframes via IntersectionObserver (default mounted when IO unavailable).
  const [isNearViewport, setIsNearViewport] = useState<boolean>(
    () => typeof IntersectionObserver !== "function",
  );
  const [frameHeight, setFrameHeight] = useState<number>(
    DEFAULT_FRAME_HEIGHT_PX,
  );
  const [copyState, setCopyState] = useState<"idle" | "copied" | "failed">(
    "idle",
  );
  const copyTimerRef = useRef<number | null>(null);
  const [themeRevision, setThemeRevision] = useState(0);

  // Flip from Code to Preview once streaming finishes if the user hasn't manually chosen a mode.
  useEffect(() => {
    if (userToggledRef.current) return;
    if (!isStreaming && shouldDefaultToHtmlPreview(language, code, false)) {
      setMode("preview");
    }
  }, [code, isStreaming, language]);

  // Lazy-mount iframe only when scrolled within 300px of viewport.
  useEffect(() => {
    if (isNearViewport || mode !== "preview") {
      return;
    }
    const target = containerRef.current;
    if (!target || typeof IntersectionObserver !== "function") {
      setIsNearViewport(true);
      return;
    }
    const observer = new IntersectionObserver(
      (entries) => {
        if (entries.some((entry) => entry.isIntersecting)) {
          setIsNearViewport(true);
          observer.disconnect();
        }
      },
      { rootMargin: "300px 0px" },
    );
    observer.observe(target);
    return () => observer.disconnect();
  }, [isNearViewport, mode]);

  // Observe document data-theme changes so sandboxed previews stay synced with light/dark theme.
  useEffect(() => {
    if (
      typeof document === "undefined" ||
      typeof MutationObserver !== "function"
    ) {
      return;
    }
    const observer = new MutationObserver(() => {
      setThemeRevision((rev) => rev + 1);
    });
    observer.observe(document.documentElement, {
      attributes: true,
      attributeFilter: ["data-theme"],
    });
    return () => observer.disconnect();
  }, []);

  // Validate postMessage height updates strictly by event.source === iframe.contentWindow AND frameId.
  useEffect(() => {
    function handleMessage(event: MessageEvent) {
      const iframeWindow = iframeRef.current?.contentWindow;
      if (!iframeWindow || event.source !== iframeWindow) {
        return;
      }
      const data = event.data as
        | { type?: unknown; frameId?: unknown; height?: unknown }
        | null
        | undefined;
      if (
        !data ||
        typeof data !== "object" ||
        data.type !== "dispatch-sandbox-height" ||
        data.frameId !== frameId ||
        typeof data.height !== "number" ||
        !Number.isFinite(data.height)
      ) {
        return;
      }
      const clamped = Math.max(
        MIN_FRAME_HEIGHT_PX,
        Math.min(MAX_FRAME_HEIGHT_PX, Math.ceil(data.height)),
      );
      setFrameHeight(clamped);
    }

    window.addEventListener("message", handleMessage);
    return () => window.removeEventListener("message", handleMessage);
  }, [frameId]);

  useEffect(() => {
    return () => {
      if (copyTimerRef.current !== null) {
        window.clearTimeout(copyTimerRef.current);
        copyTimerRef.current = null;
      }
    };
  }, []);

  const srcDoc = useMemo(() => {
    void themeRevision;
    if (mode !== "preview" || !isNearViewport) {
      return "";
    }
    return buildSandboxedHtmlSrcDoc(code, frameId, collectActiveThemeVars());
  }, [code, frameId, isNearViewport, mode, themeRevision]);

  async function handleCopy() {
    if (copyTimerRef.current !== null) {
      window.clearTimeout(copyTimerRef.current);
      copyTimerRef.current = null;
    }
    try {
      await navigator.clipboard.writeText(code);
      setCopyState("copied");
      copyTimerRef.current = window.setTimeout(() => {
        copyTimerRef.current = null;
        setCopyState("idle");
      }, 1800);
    } catch {
      setCopyState("failed");
      copyTimerRef.current = window.setTimeout(() => {
        copyTimerRef.current = null;
        setCopyState("idle");
      }, 2200);
    }
  }

  return (
    <div ref={containerRef} className="md-code-block md-html-preview-block">
      <div className="md-code-head">
        <span className="md-code-lang">{language || "html"}</span>
        <div className="md-code-head-actions">
          <div
            className="md-preview-segmented"
            role="group"
            aria-label="HTML block view mode"
          >
            <button
              type="button"
              className={`md-preview-seg-btn${mode === "preview" ? " is-active" : ""}`}
              aria-pressed={mode === "preview"}
              onClick={() => {
                userToggledRef.current = true;
                setIsNearViewport(true);
                setMode("preview");
              }}
            >
              Preview
            </button>
            <button
              type="button"
              className={`md-preview-seg-btn${mode === "code" ? " is-active" : ""}`}
              aria-pressed={mode === "code"}
              onClick={() => {
                userToggledRef.current = true;
                setMode("code");
              }}
            >
              Code
            </button>
          </div>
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
      </div>

      {mode === "preview" ? (
        <div className="md-html-preview-wrap">
          {isNearViewport ? (
            <iframe
              ref={iframeRef}
              className="md-html-preview-frame"
              sandbox="allow-scripts"
              referrerPolicy="no-referrer"
              title="Sandboxed HTML visualization"
              srcDoc={srcDoc}
              style={{ height: `${frameHeight}px` }}
            />
          ) : (
            <div
              className="md-html-preview-placeholder"
              style={{ height: `${frameHeight}px` }}
            >
              Visual preview loads when scrolled into view…
            </div>
          )}
        </div>
      ) : (
        <pre className="md-code-pre">
          <code>{code}</code>
        </pre>
      )}
    </div>
  );
}
